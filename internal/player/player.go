// Package player provides the RAOP audio player implementation.
package player

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kenyonj/airbridge/internal/discovery"
	"github.com/kenyonj/airbridge/pkg/raop"
)

// VolumePassthrough configures external volume control API.
type VolumePassthrough struct {
	URL      string // URL with {{volume}} placeholder
	Method   string // HTTP method (GET, POST, PUT)
	Body     string // Request body with {{volume}} placeholder
	AuthUser string // Basic auth username
	AuthPass string // Basic auth password
}

// RAOPPlayer streams audio to an AirPlay device via RAOP.
type RAOPPlayer struct {
	mu sync.Mutex

	device     *discovery.Device
	streamer   *raop.Streamer
	ffmpeg     *exec.Cmd
	ffmpegDone chan struct{}
	cancel     context.CancelFunc

	// Current state
	currentURI string
	volume     int

	// Volume passthrough for external API control
	volumePassthrough *VolumePassthrough

	// Volume plugin callback (takes precedence over volumePassthrough)
	volumePluginCallback func(volume int) error
	onPlaybackComplete   func()
	streamVolume         atomic.Int32
	streamBaseVolume     atomic.Int32
}

// NewRAOPPlayer creates a new RAOP player for the given AirPlay device.
func NewRAOPPlayer(device *discovery.Device) *RAOPPlayer {
	return &RAOPPlayer{
		device: device,
		volume: 80,
	}
}

// SetVolumePassthrough configures external volume control API.
func (p *RAOPPlayer) SetVolumePassthrough(vp *VolumePassthrough) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.volumePassthrough = vp
}

// SetVolumePluginCallback sets a callback for plugin-based volume control.
// This takes precedence over the legacy volumePassthrough configuration.
func (p *RAOPPlayer) SetVolumePluginCallback(cb func(volume int) error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.volumePluginCallback = cb
}

// SetOnPlaybackComplete registers a callback for natural end of a RAOP stream.
func (p *RAOPPlayer) SetOnPlaybackComplete(cb func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.onPlaybackComplete = cb
}

// Play starts streaming audio from the given URI to the AirPlay device.
func (p *RAOPPlayer) Play(ctx context.Context, uri string, volume int) error {
	return p.PlayFrom(ctx, uri, volume, 0)
}

// PlayFrom starts a stream at the requested position.
func (p *RAOPPlayer) PlayFrom(ctx context.Context, uri string, volume int, position time.Duration) error {
	return p.PlayTrack(ctx, uri, volume, position, raop.Track{})
}

func (p *RAOPPlayer) PlayTrack(ctx context.Context, uri string, volume int, position time.Duration, track raop.Track) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	// Stop any existing stream
	p.stopInternal()

	p.currentURI = uri
	p.volume = volume
	p.streamVolume.Store(int32(volume))
	baseVolume := volume
	if baseVolume < 1 {
		// RAOP volume zero mutes the receiver session, so retain a minimum
		// session level and implement mute in the PCM stream instead.
		baseVolume = 1
	}
	p.streamBaseVolume.Store(int32(baseVolume))

	log.Printf("RAOP Play: %s -> %s:%d (volume=%d)", uri, p.device.Host, p.device.Port, volume)

	// Create a new context for this playback
	playCtx, cancel := context.WithCancel(ctx)
	p.cancel = cancel

	// Create streamer for the device
	streamer, err := raop.NewStreamer(raop.StreamConfig{
		Host: p.device.Host,
		Port: p.device.Port,
		// Set the amplifier's AirPlay volume when establishing this session.
		// Subsequent RenderingControl changes are applied to PCM live.
		Volume: baseVolume, Track: track, Position: position, MetadataCaps: p.device.TXTRecord["md"],
	})
	if err != nil {
		cancel()
		return fmt.Errorf("failed to create streamer: %w", err)
	}
	p.streamer = streamer

	// Use FFmpeg to decode the audio stream to raw PCM
	// Output format: 16-bit signed little-endian, 44100 Hz, stereo
	// We add 1.5 seconds of silence at the start to compensate for player latency
	// (AirPlay buffers ~1250ms before playback starts)
	ffmpegArgs := []string{
		"-hide_banner",
		"-loglevel", "warning",
		"-f", "lavfi", "-i", "anullsrc=r=44100:cl=stereo:d=1.5", // 1.5s silence
		"-reconnect", "1",
		"-reconnect_streamed", "1",
		"-reconnect_delay_max", "5",
	}
	if position > 0 {
		ffmpegArgs = append(ffmpegArgs, "-ss", fmt.Sprintf("%.3f", position.Seconds()))
	}
	ffmpegArgs = append(ffmpegArgs,
		"-i", uri,
		"-filter_complex", "[0][1]concat=n=2:v=0:a=1", // Concat silence + audio
		"-f", "s16le", // Raw PCM, 16-bit signed little-endian
		"-ar", "44100", // Sample rate: 44.1 kHz
		"-ac", "2", // Channels: stereo
		"-acodec", "pcm_s16le",
		"-", // Output to stdout
	)

	p.ffmpeg = exec.CommandContext(playCtx, "ffmpeg", ffmpegArgs...)
	ffmpegOut, err := p.ffmpeg.StdoutPipe()
	if err != nil {
		cancel()
		return fmt.Errorf("failed to get ffmpeg stdout: %w", err)
	}

	// Capture stderr for logging - must be set up before Start()
	ffmpegStderr, err := p.ffmpeg.StderrPipe()
	if err != nil {
		cancel()
		return fmt.Errorf("failed to get ffmpeg stderr: %w", err)
	}

	if err := p.ffmpeg.Start(); err != nil {
		cancel()
		return fmt.Errorf("failed to start ffmpeg: %w", err)
	}
	p.ffmpegDone = make(chan struct{})
	log.Printf("Started ffmpeg: ffmpeg %v", ffmpegArgs)

	// Log FFmpeg stderr in background
	go func() {
		buf := make([]byte, 256)
		for {
			n, err := ffmpegStderr.Read(buf)
			if n > 0 {
				log.Printf("[ffmpeg] %s", string(buf[:n]))
			}
			if err != nil {
				break
			}
		}
	}()

	// Capture references for the goroutine (these may be replaced by stopInternal)
	ffmpegCmd := p.ffmpeg
	ffmpegDone := p.ffmpegDone
	streamerRef := p.streamer

	// Start streaming in a goroutine
	go func() {
		// Start the RAOP streamer - this starts cliraop and pipes ffmpegOut to it
		if err := streamerRef.Start(playCtx, &pcmVolumeReader{source: ffmpegOut, volume: &p.streamVolume, base: &p.streamBaseVolume}); err != nil {
			cancel()
			if err != context.Canceled && err != io.EOF {
				log.Printf("RAOP streaming error: %v", err)
			}
		}

		// Wait for ffmpeg to finish (it will exit when input ends or context cancelled)
		ffmpegErr := ffmpegCmd.Wait()
		close(ffmpegDone)
		log.Printf("FFmpeg finished, waiting for cliraop to drain buffer...")

		// Wait for all PCM to reach cliraop, then allow the AVR's RAOP latency
		// buffer to drain. Some receivers leave cliraop running after stdin EOF,
		// so bound this wait and terminate the sender once the audio is buffered.
		if !streamerRef.WaitForInputCompletion(3 * time.Second) {
			log.Printf("Timed out waiting for PCM input to finish; stopping cliraop")
			_ = streamerRef.Stop()
		} else if !streamerRef.WaitForCompletionTimeout(3 * time.Second) {
			log.Printf("cliraop did not exit after audio drain; stopping it to advance playback")
			_ = streamerRef.Stop()
		}
		_ = streamerRef.WaitForCompletion()
		log.Printf("Playback complete")

		// Now clean up - only nil out if still pointing to our references
		p.mu.Lock()
		var onComplete func()
		if p.ffmpeg == ffmpegCmd {
			p.cancel = nil
			p.ffmpeg = nil
			p.streamer = nil
			if playCtx.Err() == nil && ffmpegErr == nil {
				onComplete = p.onPlaybackComplete
			}
		}
		p.mu.Unlock()
		if onComplete != nil {
			onComplete()
		}
	}()

	return nil
}

// Pause pauses the current stream.
// Note: RAOP doesn't support true pause, so we just stop.
func (p *RAOPPlayer) Pause(ctx context.Context) error {
	return p.Stop(ctx)
}

// Stop stops the current stream.
func (p *RAOPPlayer) Stop(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	log.Printf("RAOP Stop")
	p.stopInternal()
	return nil
}

// stopInternal stops all resources without locking.
func (p *RAOPPlayer) stopInternal() {
	ffmpegDone := p.ffmpegDone
	if p.cancel != nil {
		p.cancel()
		p.cancel = nil
	}

	if p.ffmpeg != nil && p.ffmpeg.Process != nil {
		_ = p.ffmpeg.Process.Kill()
		p.ffmpeg = nil
		p.ffmpegDone = nil
	}

	if p.streamer != nil {
		_ = p.streamer.Stop()
		p.streamer = nil
	}
	if ffmpegDone != nil {
		<-ffmpegDone
	}
}

// SetVolume adjusts the volume.
// Volume changes are applied to PCM as it is streamed, so playback continues.
// If volume passthrough is configured, it will also call the external API.
func (p *RAOPPlayer) SetVolume(ctx context.Context, volume int) error {
	p.mu.Lock()
	log.Printf("RAOP SetVolume: %d", volume)
	p.volume = volume
	p.streamVolume.Store(int32(volume))
	plugin := p.volumePluginCallback
	passthrough := p.volumePassthrough != nil && p.volumePassthrough.URL != ""
	p.mu.Unlock()

	// Plugin callback takes precedence over legacy passthrough
	if plugin != nil {
		if err := plugin(volume); err != nil {
			log.Printf("Volume plugin error: %v", err)
			// Don't return error - volume control is best-effort
		}
	} else if passthrough {
		// Call volume passthrough API if configured (legacy mode)
		if err := p.callVolumePassthrough(ctx, volume); err != nil {
			log.Printf("Volume passthrough error: %v", err)
			// Don't return error - passthrough is best-effort
		}
	}
	return nil
}

// pcmVolumeReader applies the DLNA volume to 16-bit little-endian PCM in place.
// Volume follows the AirPlay scale: 0 is mute; 1..100 spans -30 dB to 0 dB.
type pcmVolumeReader struct {
	source  io.Reader
	volume  *atomic.Int32
	base    *atomic.Int32
	tail    byte
	hasTail bool
}

func (r *pcmVolumeReader) Read(dst []byte) (int, error) {
	if len(dst) < 2 {
		return 0, fmt.Errorf("PCM read buffer must hold at least one sample")
	}
	if len(dst)%2 != 0 {
		dst = dst[:len(dst)-1]
	}
	n, err := r.source.Read(dst)
	if r.hasTail {
		if n == 0 {
			return 0, err
		}
		copy(dst[1:n+1], dst[:n])
		dst[0] = r.tail
		n++
		r.hasTail = false
	}
	if n%2 != 0 {
		r.tail = dst[n-1]
		r.hasTail = true
		n--
	}
	gain := raopVolumeGain(r.volume.Load()) / raopVolumeGain(r.base.Load())
	for i := 0; i+1 < n; i += 2 {
		sample := int16(binary.LittleEndian.Uint16(dst[i : i+2]))
		scaled := int32(math.Round(float64(sample) * gain))
		if scaled > 32767 {
			scaled = 32767
		} else if scaled < -32768 {
			scaled = -32768
		}
		binary.LittleEndian.PutUint16(dst[i:i+2], uint16(int16(scaled)))
	}
	return n, err
}

func raopVolumeGain(level int32) float64 {
	if level <= 0 {
		return 0
	}
	return math.Pow(10, (-30+30*float64(level)/100)/20)
}

// callVolumePassthrough makes the HTTP request to the external volume API.
func (p *RAOPPlayer) callVolumePassthrough(ctx context.Context, volume int) error {
	vp := p.volumePassthrough
	volumeStr := fmt.Sprintf("%d", volume)

	// Replace {{volume}} placeholder in URL and body
	url := strings.ReplaceAll(vp.URL, "{{volume}}", volumeStr)
	body := strings.ReplaceAll(vp.Body, "{{volume}}", volumeStr)

	method := vp.Method
	if method == "" {
		method = "PUT"
	}

	var bodyReader io.Reader
	if body != "" {
		bodyReader = bytes.NewBufferString(body)
	}

	req, err := http.NewRequestWithContext(ctx, method, url, bodyReader)
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}

	// Set content type for JSON body
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}

	// Set basic auth if configured
	if vp.AuthUser != "" {
		req.SetBasicAuth(vp.AuthUser, vp.AuthPass)
	}

	client := &http.Client{}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		respBody, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("API returned %d: %s", resp.StatusCode, string(respBody))
	}

	log.Printf("Volume passthrough: %s %s -> %d", method, url, resp.StatusCode)
	return nil
}

// NullPlayer is a no-op player for testing.
type NullPlayer struct{}

func (NullPlayer) Play(ctx context.Context, uri string, volume int) error {
	log.Printf("[NullPlayer] Play: %s (volume=%d)", uri, volume)
	// Simulate fetching to verify URI works
	resp, err := http.Get(uri)
	if err != nil {
		return fmt.Errorf("fetch failed: %w", err)
	}
	defer resp.Body.Close()

	n, _ := io.Copy(io.Discard, resp.Body)
	log.Printf("[NullPlayer] Streamed %d bytes", n)
	return nil
}

func (NullPlayer) Pause(ctx context.Context) error {
	log.Printf("[NullPlayer] Pause")
	return nil
}

func (NullPlayer) Stop(ctx context.Context) error {
	log.Printf("[NullPlayer] Stop")
	return nil
}

func (NullPlayer) SetVolume(ctx context.Context, volume int) error {
	log.Printf("[NullPlayer] SetVolume: %d", volume)
	return nil
}
