package upnp

import (
	"context"
	"encoding/xml"
	"fmt"
	"html"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/kenyonj/airbridge/internal/state"
	"github.com/kenyonj/airbridge/pkg/raop"
)

// Player interface for audio playback backends.
type Player interface {
	Play(ctx context.Context, uri string, volume int) error
	Pause(ctx context.Context) error
	Stop(ctx context.Context) error
	SetVolume(ctx context.Context, volume int) error
}

type metadataPlayer interface {
	PlayTrack(context.Context, string, int, time.Duration, raop.Track) error
}

func playTrack(p Player, ctx context.Context, uri, didl string, volume int) error {
	if rp, ok := p.(metadataPlayer); ok {
		return rp.PlayTrack(ctx, uri, volume, 0, trackInfo(didl))
	}
	return p.Play(ctx, uri, volume)
}

func trackInfo(didl string) raop.Track {
	var doc struct {
		Item struct {
			Title   string `xml:"title"`
			Artist  string `xml:"artist"`
			Creator string `xml:"creator"`
			Album   string `xml:"album"`
		} `xml:"item"`
	}
	if err := xml.Unmarshal([]byte(didl), &doc); err != nil {
		return raop.Track{}
	}
	artist := doc.Item.Artist
	if artist == "" {
		artist = doc.Item.Creator
	}
	return raop.Track{Title: doc.Item.Title, Artist: artist, Album: doc.Item.Album, Duration: metadataDuration(didl)}
}

// AVTransportHandler handles AVTransport SOAP requests.
func AVTransportHandler(st *state.PlayerState, player Player, em *EventManager) http.HandlerFunc {
	// RAOP players can report natural end of stream. Consume the queued URI
	// here so DLNA controllers can hand over the next track in advance.
	if notifier, ok := player.(interface{ SetOnPlaybackComplete(func()) }); ok {
		notifier.SetOnPlaybackComplete(func() {
			uri, meta := st.TakeNextURI()
			log.Printf("RAOP track completed; queued next URI=%q", uri)
			if uri == "" {
				st.SetTransportState(state.StateStopped)
				em.NotifyTransportState(string(state.StateStopped))
				return
			}
			st.SetTransportState(state.StateTransition)
			em.NotifyTransportState(string(state.StateTransition))
			st.SetTrackDuration(metadataDuration(meta))
			if err := playTrack(player, st.Context(), uri, meta, st.GetVolume()); err != nil {
				log.Printf("Next track play error: %v", err)
				st.SetTransportState(state.StateStopped)
				em.NotifyTransportState(string(state.StateStopped))
				return
			}
			st.SetTransportState(state.StatePlaying)
			st.MarkPlaybackStarted()
			em.NotifyTransportState(string(state.StatePlaying))
		})
	}
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := st.Context()
		action := ParseSOAPAction(r.Header.Get("SOAPACTION"))
		body, _ := io.ReadAll(r.Body)
		controller := ControllerID(r)

		log.Printf("AVTransport action=%s from=%s", action, controller)

		switch action {
		case "SetAVTransportURI":
			if !st.AcquireOrCheckSession(controller, true) {
				WriteSOAPError(w, 712, "Session in use")
				return
			}
			uri := XMLText(body, "CurrentURI")
			meta := XMLText(body, "CurrentURIMetaData")
			if st.GetTransportState() == state.StatePlaying {
				// Some controllers use SetAVTransportURI as their queue signal
				// instead of SetNextAVTransportURI. Keep the current track intact;
				// a following Play makes this an immediate skip, otherwise it
				// becomes the next track at natural completion.
				st.SetPendingURI(uri, meta)
				log.Printf("SetAVTransportURI queued during playback: %s", uri)
			} else {
				st.SetURI(uri, meta)
				st.SetTrackDuration(metadataDuration(meta))
				log.Printf("SetAVTransportURI selected: %s", uri)
			}
			st.SetTrackDuration(metadataDuration(meta))
			log.Printf("SetAVTransportURI: %s", uri)
			WriteSOAPResponse(w, AVTransportType, "SetAVTransportURIResponse", "")

		case "SetNextAVTransportURI":
			if !st.HasSession(controller) {
				WriteSOAPError(w, 712, "Session in use")
				return
			}
			st.SetNextURI(XMLText(body, "NextURI"), XMLText(body, "NextURIMetaData"))
			log.Printf("SetNextAVTransportURI: %s", XMLText(body, "NextURI"))
			WriteSOAPResponse(w, AVTransportType, "SetNextAVTransportURIResponse", "")

		case "Play":
			if !st.AcquireOrCheckSession(controller, true) {
				WriteSOAPError(w, 712, "Session in use")
				return
			}
			uri, meta := st.TakePendingURI()
			if uri == "" {
				uri, meta = st.GetURI()
			}
			if uri == "" {
				WriteSOAPError(w, 714, "No content selected")
				return
			}

			// Start playback asynchronously
			go func() {
				st.SetTrackDuration(metadataDuration(meta))
				st.SetTransportState(state.StateTransition)
				em.NotifyTransportState(string(state.StateTransition))
				if err := playTrack(player, ctx, uri, meta, st.GetVolume()); err != nil {
					log.Printf("Play error: %v", err)
					st.SetTransportState(state.StateStopped)
					em.NotifyTransportState(string(state.StateStopped))
					return
				}
				st.SetTransportState(state.StatePlaying)
				st.MarkPlaybackStarted()
				em.NotifyTransportState(string(state.StatePlaying))
			}()
			WriteSOAPResponse(w, AVTransportType, "PlayResponse", "")

		case "Seek":
			if !st.HasSession(controller) {
				WriteSOAPError(w, 712, "Session in use")
				return
			}
			if XMLText(body, "Unit") != "REL_TIME" {
				WriteSOAPError(w, 710, "Seek mode not supported")
				return
			}
			position, err := parseUPnPTime(XMLText(body, "Target"))
			if err != nil {
				WriteSOAPError(w, 711, "Illegal seek target")
				return
			}
			uri, meta := st.GetURI()
			if uri == "" {
				WriteSOAPError(w, 714, "No content selected")
				return
			}
			seekPlayer, ok := player.(interface {
				PlayFrom(context.Context, string, int, time.Duration) error
			})
			if !ok {
				WriteSOAPError(w, 710, "Seeking is not supported by this output")
				return
			}
			st.SetTransportState(state.StateTransition)
			em.NotifyTransportState(string(state.StateTransition))
			go func() {
				st.SetTrackDuration(metadataDuration(meta))
				var err error
				if rp, ok := player.(metadataPlayer); ok {
					err = rp.PlayTrack(ctx, uri, st.GetVolume(), position, trackInfo(meta))
				} else {
					err = seekPlayer.PlayFrom(ctx, uri, st.GetVolume(), position)
				}
				if err != nil {
					log.Printf("Seek error: %v", err)
					st.SetTransportState(state.StateStopped)
					em.NotifyTransportState(string(state.StateStopped))
					return
				}
				st.SetTransportState(state.StatePlaying)
				st.MarkPlaybackStartedAt(position)
				em.NotifyTransportState(string(state.StatePlaying))
			}()
			WriteSOAPResponse(w, AVTransportType, "SeekResponse", "")

		case "Pause":
			if !st.HasSession(controller) {
				WriteSOAPError(w, 712, "Session in use")
				return
			}
			// Update state and notify immediately (before async player operation)
			st.SetTransportState(state.StatePaused)
			em.NotifyTransportState(string(state.StatePaused))
			go func() {
				if err := player.Pause(ctx); err != nil {
					log.Printf("Pause error: %v", err)
				}
			}()
			WriteSOAPResponse(w, AVTransportType, "PauseResponse", "")

		case "Stop":
			if !st.HasSession(controller) {
				WriteSOAPError(w, 712, "Session in use")
				return
			}
			// Update state and notify immediately (before async player operation)
			st.SetTransportState(state.StateStopped)
			em.NotifyTransportState(string(state.StateStopped))
			go func() {
				if err := player.Stop(ctx); err != nil {
					log.Printf("Stop error: %v", err)
				}
				st.ReleaseSession()
			}()
			WriteSOAPResponse(w, AVTransportType, "StopResponse", "")

		case "GetTransportInfo":
			ts := st.GetTransportState()
			resp := fmt.Sprintf(
				"<CurrentTransportState>%s</CurrentTransportState>"+
					"<CurrentTransportStatus>OK</CurrentTransportStatus>"+
					"<CurrentSpeed>1</CurrentSpeed>",
				ts)
			WriteSOAPResponse(w, AVTransportType, "GetTransportInfoResponse", resp)

		case "GetPositionInfo":
			uri, meta := st.GetURI()
			duration, elapsed := st.GetTrackPosition()
			resp := fmt.Sprintf(
				"<Track>1</Track>"+
					"<TrackDuration>%s</TrackDuration>"+
					"<TrackMetaData>%s</TrackMetaData>"+
					"<TrackURI>%s</TrackURI>"+
					"<RelTime>%s</RelTime>"+
					"<AbsTime>%s</AbsTime>"+
					"<RelCount>0</RelCount>"+
					"<AbsCount>0</AbsCount>",
				formatUPnPTime(duration), html.EscapeString(meta), html.EscapeString(uri),
				formatUPnPTime(elapsed), formatUPnPTime(elapsed))
			WriteSOAPResponse(w, AVTransportType, "GetPositionInfoResponse", resp)

		case "GetMediaInfo":
			uri, meta := st.GetURI()
			duration, _ := st.GetTrackPosition()
			nextURI, nextMeta := st.GetNextURI()
			tracks := 1
			if nextURI != "" {
				tracks = 2
			}
			resp := fmt.Sprintf(
				"<NrTracks>%d</NrTracks>"+
					"<MediaDuration>%s</MediaDuration>"+
					"<CurrentURI>%s</CurrentURI>"+
					"<CurrentURIMetaData>%s</CurrentURIMetaData>"+
					"<NextURI>%s</NextURI>"+
					"<NextURIMetaData>%s</NextURIMetaData>"+
					"<PlayMedium>NETWORK</PlayMedium>"+
					"<RecordMedium>NOT_IMPLEMENTED</RecordMedium>"+
					"<WriteStatus>NOT_IMPLEMENTED</WriteStatus>",
				tracks, formatUPnPTime(duration), html.EscapeString(uri), html.EscapeString(meta), html.EscapeString(nextURI), html.EscapeString(nextMeta))
			WriteSOAPResponse(w, AVTransportType, "GetMediaInfoResponse", resp)

		case "GetTransportSettings":
			WriteSOAPResponse(w, AVTransportType, "GetTransportSettingsResponse",
				"<PlayMode>NORMAL</PlayMode><RecQualityMode>NOT_IMPLEMENTED</RecQualityMode>")

		case "GetDeviceCapabilities":
			WriteSOAPResponse(w, AVTransportType, "GetDeviceCapabilitiesResponse",
				"<PlayMedia>NETWORK</PlayMedia><RecMedia>NOT_IMPLEMENTED</RecMedia><RecQualityModes>NOT_IMPLEMENTED</RecQualityModes>")

		default:
			WriteSOAPError(w, 401, "Invalid Action")
		}
	}
}

func metadataDuration(metadata string) time.Duration {
	decoder := xml.NewDecoder(strings.NewReader(metadata))
	for {
		token, err := decoder.Token()
		if err != nil {
			return 0
		}
		start, ok := token.(xml.StartElement)
		if !ok || start.Name.Local != "res" {
			continue
		}
		for _, attr := range start.Attr {
			if attr.Name.Local == "duration" {
				parts := strings.Split(attr.Value, ":")
				if len(parts) != 3 {
					return 0
				}
				hours, errH := strconv.ParseFloat(parts[0], 64)
				minutes, errM := strconv.ParseFloat(parts[1], 64)
				seconds, errS := strconv.ParseFloat(parts[2], 64)
				if errH != nil || errM != nil || errS != nil {
					return 0
				}
				return time.Duration((hours*3600 + minutes*60 + seconds) * float64(time.Second))
			}
		}
	}
}

func formatUPnPTime(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	seconds := int64(d / time.Second)
	hours := seconds / 3600
	minutes := (seconds % 3600) / 60
	seconds %= 60
	return fmt.Sprintf("%02d:%02d:%02d", hours, minutes, seconds)
}

func parseUPnPTime(value string) (time.Duration, error) {
	parts := strings.Split(value, ":")
	if len(parts) != 3 {
		return 0, fmt.Errorf("invalid UPnP time %q", value)
	}
	hours, errH := strconv.ParseFloat(parts[0], 64)
	minutes, errM := strconv.ParseFloat(parts[1], 64)
	seconds, errS := strconv.ParseFloat(parts[2], 64)
	if errH != nil || errM != nil || errS != nil || hours < 0 || minutes < 0 || seconds < 0 || minutes >= 60 || seconds >= 60 {
		return 0, fmt.Errorf("invalid UPnP time %q", value)
	}
	return time.Duration((hours*3600 + minutes*60 + seconds) * float64(time.Second)), nil
}

// RenderingControlHandler handles RenderingControl SOAP requests.
func RenderingControlHandler(st *state.PlayerState, player Player) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := st.Context()
		action := ParseSOAPAction(r.Header.Get("SOAPACTION"))
		body, _ := io.ReadAll(r.Body)
		controller := ControllerID(r)

		log.Printf("RenderingControl action=%s from=%s", action, controller)

		switch action {
		case "SetVolume":
			if !st.HasSession(controller) {
				WriteSOAPError(w, 712, "Session in use")
				return
			}
			vStr := XMLText(body, "DesiredVolume")
			v := 80
			_, _ = fmt.Sscanf(vStr, "%d", &v)
			if v < 0 {
				v = 0
			}
			if v > 100 {
				v = 100
			}
			log.Printf("RenderingControl SetVolume: applying %d", v)
			st.SetVolume(v)
			if err := player.SetVolume(ctx, v); err != nil {
				log.Printf("SetVolume error: %v", err)
			}
			WriteSOAPResponse(w, RenderingType, "SetVolumeResponse", "")

		case "GetVolume":
			v := st.GetVolume()
			log.Printf("RenderingControl GetVolume: returning %d", v)
			WriteSOAPResponse(w, RenderingType, "GetVolumeResponse",
				fmt.Sprintf("<CurrentVolume>%d</CurrentVolume>", v))

		case "SetMute":
			if !st.HasSession(controller) {
				WriteSOAPError(w, 712, "Session in use")
				return
			}
			mStr := XMLText(body, "DesiredMute")
			m := mStr == "1" || mStr == "true"
			st.SetMute(m)
			WriteSOAPResponse(w, RenderingType, "SetMuteResponse", "")

		case "GetMute":
			m := st.GetMute()
			val := "0"
			if m {
				val = "1"
			}
			log.Printf("RenderingControl GetMute: returning %s", val)
			WriteSOAPResponse(w, RenderingType, "GetMuteResponse",
				fmt.Sprintf("<CurrentMute>%s</CurrentMute>", val))

		default:
			WriteSOAPError(w, 401, "Invalid Action")
		}
	}
}

// ConnectionManagerHandler handles ConnectionManager SOAP requests.
func ConnectionManagerHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		action := ParseSOAPAction(r.Header.Get("SOAPACTION"))

		log.Printf("ConnectionManager action=%s", action)

		switch action {
		case "GetProtocolInfo":
			// Audio formats we can accept
			sink := "http-get:*:audio/mpeg:*," +
				"http-get:*:audio/mp3:*," +
				"http-get:*:audio/wav:*," +
				"http-get:*:audio/x-wav:*," +
				"http-get:*:audio/flac:*," +
				"http-get:*:audio/x-flac:*," +
				"http-get:*:audio/ogg:*," +
				"http-get:*:audio/aac:*," +
				"http-get:*:audio/mp4:*," +
				"http-get:*:audio/L16:*," +
				"http-get:*:audio/*:*"
			WriteSOAPResponse(w, ConnectionType, "GetProtocolInfoResponse",
				fmt.Sprintf("<Source></Source><Sink>%s</Sink>", sink))

		case "GetCurrentConnectionIDs":
			WriteSOAPResponse(w, ConnectionType, "GetCurrentConnectionIDsResponse",
				"<ConnectionIDs>0</ConnectionIDs>")

		case "GetCurrentConnectionInfo":
			resp := "<RcsID>0</RcsID>" +
				"<AVTransportID>0</AVTransportID>" +
				"<ProtocolInfo></ProtocolInfo>" +
				"<PeerConnectionManager></PeerConnectionManager>" +
				"<PeerConnectionID>-1</PeerConnectionID>" +
				"<Direction>Input</Direction>" +
				"<Status>OK</Status>"
			WriteSOAPResponse(w, ConnectionType, "GetCurrentConnectionInfoResponse", resp)

		default:
			WriteSOAPError(w, 401, "Invalid Action")
		}
	}
}

// EventHandlerFor creates an event handler for a specific service.
func EventHandlerFor(em *EventManager, serviceID string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case "SUBSCRIBE":
			// Check if this is a renewal (has SID header)
			if sid := r.Header.Get("SID"); sid != "" {
				// Renewal - just return OK with same SID
				w.Header().Set("SID", sid)
				w.Header().Set("TIMEOUT", "Second-1800")
				w.WriteHeader(200)
				log.Printf("Event subscription renewed: SID=%s", sid)
				return
			}
			// New subscription
			sid, timeout, err := em.Subscribe(r, serviceID)
			if err != nil {
				w.WriteHeader(400)
				return
			}
			w.Header().Set("SID", sid)
			w.Header().Set("TIMEOUT", fmt.Sprintf("Second-%d", timeout))
			w.WriteHeader(200)

		case "UNSUBSCRIBE":
			sid := r.Header.Get("SID")
			if sid != "" {
				em.Unsubscribe(sid)
			}
			w.WriteHeader(200)

		default:
			w.WriteHeader(405)
		}
	}
}

// EventHandlerWithState creates an event handler that sends initial state on subscribe.
func EventHandlerWithState(em *EventManager, serviceID string, st *state.PlayerState) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case "SUBSCRIBE":
			// Check if this is a renewal (has SID header)
			if sid := r.Header.Get("SID"); sid != "" {
				// Renewal - just return OK with same SID
				w.Header().Set("SID", sid)
				w.Header().Set("TIMEOUT", "Second-1800")
				w.WriteHeader(200)
				log.Printf("Event subscription renewed: SID=%s", sid)
				return
			}
			// New subscription
			sid, timeout, err := em.Subscribe(r, serviceID)
			if err != nil {
				w.WriteHeader(400)
				return
			}
			w.Header().Set("SID", sid)
			w.Header().Set("TIMEOUT", fmt.Sprintf("Second-%d", timeout))
			w.WriteHeader(200)

			// Send initial state event asynchronously
			go func() {
				if serviceID == "avtransport" {
					em.NotifyTransportState(string(st.GetTransportState()))
				} else if serviceID == "renderingcontrol" {
					em.NotifyVolume(st.GetVolume(), st.GetMute())
				}
			}()

		case "UNSUBSCRIBE":
			sid := r.Header.Get("SID")
			if sid != "" {
				em.Unsubscribe(sid)
			}
			w.WriteHeader(200)

		default:
			w.WriteHeader(405)
		}
	}
}
