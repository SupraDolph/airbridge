// Package state manages the playback state for the DLNA renderer.
package state

import (
	"context"
	"sync"
	"time"
)

// TransportState represents the current playback state.
type TransportState string

const (
	StateStopped    TransportState = "STOPPED"
	StatePlaying    TransportState = "PLAYING"
	StatePaused     TransportState = "PAUSED_PLAYBACK"
	StateTransition TransportState = "TRANSITIONING"
	StateNoMedia    TransportState = "NO_MEDIA_PRESENT"
)

// StateChangeCallback is called when transport state changes.
type StateChangeCallback func(state TransportState)

// PlayerState holds the current state of the DLNA renderer.
type PlayerState struct {
	mu sync.RWMutex

	ctx    context.Context
	cancel context.CancelFunc

	// Session management
	sessionOwner string

	// Transport state
	transportState  TransportState
	uri             string
	metadata        string
	nextURI         string
	nextMetadata    string
	pendingURI      string
	pendingMetadata string
	trackDuration   time.Duration
	trackStarted    time.Time
	trackOffset     time.Duration

	// Volume state
	volume int
	muted  bool

	// Callback for state changes
	onStateChange  StateChangeCallback
	onVolumeChange func(int)
}

// New creates a new PlayerState.
func New(ctx context.Context) *PlayerState {
	ctx, cancel := context.WithCancel(ctx)
	return &PlayerState{
		ctx:            ctx,
		cancel:         cancel,
		transportState: StateNoMedia,
		volume:         80,
	}
}

// SetOnStateChange sets the callback for state changes.
func (s *PlayerState) SetOnStateChange(cb StateChangeCallback) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onStateChange = cb
}

// SetOnVolumeChange registers a callback for persistent volume updates.
func (s *PlayerState) SetOnVolumeChange(cb func(int)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onVolumeChange = cb
}

// Context returns the state's context.
func (s *PlayerState) Context() context.Context {
	return s.ctx
}

// Stop cancels the state's context.
func (s *PlayerState) Stop() {
	s.cancel()
}

// AcquireOrCheckSession attempts to acquire or verify session ownership.
func (s *PlayerState) AcquireOrCheckSession(controller string, allowPreempt bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.sessionOwner == "" || s.sessionOwner == controller {
		s.sessionOwner = controller
		return true
	}
	if allowPreempt {
		s.sessionOwner = controller
		return true
	}
	return false
}

// HasSession checks if the controller owns the session.
func (s *PlayerState) HasSession(controller string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.sessionOwner == "" || s.sessionOwner == controller
}

// ReleaseSession clears the session owner.
func (s *PlayerState) ReleaseSession() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sessionOwner = ""
}

// SetURI sets the current playback URI and metadata.
func (s *PlayerState) SetURI(uri, metadata string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.uri = uri
	s.metadata = metadata
	s.nextURI = ""
	s.nextMetadata = ""
	s.pendingURI = ""
	s.pendingMetadata = ""
	s.trackDuration = 0
	s.trackStarted = time.Time{}
	s.trackOffset = 0
	s.transportState = StateStopped
}

// GetURI returns the current URI and metadata.
func (s *PlayerState) GetURI() (string, string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.uri, s.metadata
}

// SetNextURI stores the next track supplied by the DLNA controller.
func (s *PlayerState) SetNextURI(uri, metadata string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextURI, s.nextMetadata = uri, metadata
}

// SetPendingURI stores a new URI selected while another track is playing.
func (s *PlayerState) SetPendingURI(uri, metadata string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pendingURI, s.pendingMetadata = uri, metadata
}

// TakePendingURI consumes a URI selected during the current track.
func (s *PlayerState) TakePendingURI() (string, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	uri, metadata := s.pendingURI, s.pendingMetadata
	s.pendingURI, s.pendingMetadata = "", ""
	if uri != "" {
		s.uri, s.metadata = uri, metadata
		s.trackDuration = 0
		s.trackStarted = time.Time{}
		s.trackOffset = 0
	}
	return uri, metadata
}

// TakeNextURI returns and clears the queued next track.
func (s *PlayerState) TakeNextURI() (string, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	uri, metadata := s.pendingURI, s.pendingMetadata
	if uri != "" {
		s.pendingURI, s.pendingMetadata = "", ""
	} else {
		uri, metadata = s.nextURI, s.nextMetadata
		s.nextURI, s.nextMetadata = "", ""
	}
	if uri != "" {
		s.uri, s.metadata = uri, metadata
		s.trackDuration = 0
		s.trackStarted = time.Time{}
		s.trackOffset = 0
	}
	return uri, metadata
}

// GetNextURI returns the queued next track without consuming it.
func (s *PlayerState) GetNextURI() (string, string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.pendingURI != "" {
		return s.pendingURI, s.pendingMetadata
	}
	return s.nextURI, s.nextMetadata
}

// SetTrackDuration records the duration reported by the DLNA source metadata.
func (s *PlayerState) SetTrackDuration(duration time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.trackDuration = duration
}

// MarkPlaybackStarted starts the position clock for the current track.
func (s *PlayerState) MarkPlaybackStarted() {
	s.MarkPlaybackStartedAt(0)
}

// MarkPlaybackStartedAt starts the position clock at an existing seek offset.
func (s *PlayerState) MarkPlaybackStartedAt(offset time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.trackStarted = time.Now()
	s.trackOffset = offset
}

// GetTrackPosition returns the known duration and elapsed playback time.
func (s *PlayerState) GetTrackPosition() (time.Duration, time.Duration) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	elapsed := s.trackOffset
	if !s.trackStarted.IsZero() && s.transportState == StatePlaying {
		elapsed += time.Since(s.trackStarted)
	}
	if s.trackDuration > 0 && elapsed > s.trackDuration {
		elapsed = s.trackDuration
	}
	return s.trackDuration, elapsed
}

// SetTransportState sets the transport state.
func (s *PlayerState) SetTransportState(state TransportState) {
	s.mu.Lock()
	s.transportState = state
	cb := s.onStateChange
	s.mu.Unlock()

	// Call callback outside of lock to avoid deadlock
	if cb != nil {
		cb(state)
	}
}

// GetTransportState returns the current transport state.
func (s *PlayerState) GetTransportState() TransportState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.transportState
}

// SetVolume sets the volume (0-100).
func (s *PlayerState) SetVolume(v int) {
	s.mu.Lock()
	if v < 0 {
		v = 0
	}
	if v > 100 {
		v = 100
	}
	s.volume = v
	cb := s.onVolumeChange
	s.mu.Unlock()
	if cb != nil {
		cb(v)
	}
}

// GetVolume returns the current volume.
func (s *PlayerState) GetVolume() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.volume
}

// SetMute sets the mute state.
func (s *PlayerState) SetMute(m bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.muted = m
}

// GetMute returns the mute state.
func (s *PlayerState) GetMute() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.muted
}

// Clear resets the playback state.
func (s *PlayerState) Clear() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.uri = ""
	s.metadata = ""
	s.nextURI = ""
	s.nextMetadata = ""
	s.pendingURI = ""
	s.pendingMetadata = ""
	s.transportState = StateNoMedia
	s.sessionOwner = ""
}
