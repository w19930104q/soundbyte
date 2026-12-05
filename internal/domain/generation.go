package domain

import (
	"sync"
	"time"
)

// Generation identifies one continuous audio connection epoch. A broadcaster
// reconnect starts a new Generation; packets belonging to earlier generations
// are stale and must not be played after the boundary.
type Generation uint64

// AudioGeneration is the semantic alias for Generation used by callers that
// prefer the domain language of an audio epoch.
type AudioGeneration = Generation

const (
	// InitialGeneration is the generation of a client's first connection.
	InitialGeneration Generation = 1

	// DefaultSequenceReorderWindow tolerates normal UDP reordering when a
	// sequence regression is used as a reconnect signal. At the fixed 5 ms
	// frame rate, 64 packets is about 320 ms.
	DefaultSequenceReorderWindow uint32 = 64

	// DefaultReconnectIdle is the gap after which no arriving packets are
	// treated as a new connection epoch. Packet arrival is expected every
	// 5 ms on a healthy LAN stream.
	DefaultReconnectIdle = 750 * time.Millisecond
)

// GenerationReason explains why a generation boundary was detected.
type GenerationReason string

const (
	// GenerationReasonInitial marks the first observed stream.
	GenerationReasonInitial GenerationReason = "initial"
	// GenerationReasonExplicit marks an externally requested boundary.
	GenerationReasonExplicit GenerationReason = "explicit-reset"
	// GenerationReasonSourceChanged marks a new UDP sender endpoint.
	GenerationReasonSourceChanged GenerationReason = "source-changed"
	// GenerationReasonSequenceReset marks a sequence-number restart.
	GenerationReasonSequenceReset GenerationReason = "sequence-reset"
	// GenerationReasonIdleReconnect marks a long arrival gap.
	GenerationReasonIdleReconnect GenerationReason = "idle-reconnect"
)

// GenerationDecision describes the generation state after observing a packet.
type GenerationDecision struct {
	// Generation is the current generation after the observation.
	Generation Generation
	// Previous is the generation before a detected boundary.
	Previous Generation
	// Changed reports whether this observation started a new generation.
	Changed bool
	// Reason is the boundary cause when Changed is true.
	Reason GenerationReason
}

// GenerationDetector recognizes reconnect boundaries in the existing
// version-one wire protocol. It keeps only the small amount of ordering and
// arrival state needed to distinguish a reconnect from ordinary reordering.
//
// The detector is safe for concurrent use, although the client receive
// loop normally calls Observe from a single goroutine.
type GenerationDetector struct {
	mu sync.Mutex

	current Generation

	lastSource string

	highSequence uint32
	hasSequence  bool

	lastPacketAt time.Time

	reorderWindow uint32
	idleTimeout   time.Duration
}

// GenerationDetectorOption configures a GenerationDetector.
type GenerationDetectorOption func(*GenerationDetector)

// WithSequenceReorderWindow sets the number of sequence numbers that may be
// reordered behind the high-water mark without declaring a reconnect.
func WithSequenceReorderWindow(window uint32) GenerationDetectorOption {
	return func(d *GenerationDetector) {
		d.reorderWindow = window
	}
}

// WithReconnectIdleTimeout sets the maximum normal inter-packet arrival gap.
// A non-positive duration disables idle-based generation detection.
func WithReconnectIdleTimeout(timeout time.Duration) GenerationDetectorOption {
	return func(d *GenerationDetector) {
		d.idleTimeout = timeout
	}
}

// NewGenerationDetector creates a detector with SoundByte's default reconnect
// heuristics.
func NewGenerationDetector(options ...GenerationDetectorOption) *GenerationDetector {
	d := &GenerationDetector{
		current:       InitialGeneration,
		reorderWindow: DefaultSequenceReorderWindow,
		idleTimeout:   DefaultReconnectIdle,
	}
	for _, option := range options {
		option(d)
	}
	return d
}

// GenerationTracker is the compatibility name for GenerationDetector.
type GenerationTracker = GenerationDetector

// NewGenerationTracker creates a generation detector. It is an alias for
// NewGenerationDetector for callers that use the tracker vocabulary.
func NewGenerationTracker(options ...GenerationDetectorOption) *GenerationDetector {
	return NewGenerationDetector(options...)
}

// Current returns the current audio generation.
func (d *GenerationDetector) Current() Generation {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.current
}

// BeginNext explicitly closes the current generation and starts the next one.
// Use it when the composition root knows a reconnect occurred outside the
// packet stream (for example, a new receive session or transport connection).
func (d *GenerationDetector) BeginNext(reason GenerationReason) GenerationDecision {
	d.mu.Lock()
	defer d.mu.Unlock()

	previous := d.current
	d.current++
	d.resetObservationLocked()

	return GenerationDecision{
		Generation: d.current,
		Previous:   previous,
		Changed:    true,
		Reason:     reason,
	}
}

// Observe updates the detector with one decoded packet and sender address.
// now is the packet arrival time; passing a deterministic time makes the
// idle rule testable.
func (d *GenerationDetector) Observe(packet *Packet, source string, now time.Time) GenerationDecision {
	if packet == nil {
		return GenerationDecision{Generation: d.Current(), Previous: d.Current()}
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	previous := d.current
	reason := GenerationReason("")
	changed := false

	if source != "" && d.lastSource != "" && source != d.lastSource {
		changed = true
		reason = GenerationReasonSourceChanged
	}

	if !changed && d.idleTimeout > 0 && !d.lastPacketAt.IsZero() &&
		now.Sub(d.lastPacketAt) >= d.idleTimeout {
		changed = true
		reason = GenerationReasonIdleReconnect
	}

	if !changed && d.hasSequence &&
		sequenceRestarted(d.highSequence, packet.Sequence, d.reorderWindow) {
		changed = true
		reason = GenerationReasonSequenceReset
	}

	if changed {
		d.current++
		d.resetObservationLocked()
	}

	d.lastSource = source
	d.lastPacketAt = now
	if !d.hasSequence || packet.Sequence > d.highSequence {
		d.highSequence = packet.Sequence
		d.hasSequence = true
	}

	return GenerationDecision{
		Generation: d.current,
		Previous:   previous,
		Changed:    changed,
		Reason:     reason,
	}
}

func (d *GenerationDetector) resetObservationLocked() {
	d.lastSource = ""
	d.highSequence = 0
	d.hasSequence = false
	d.lastPacketAt = time.Time{}
}

// sequenceRestarted reports whether next is far enough behind high to be a
// new session's sequence restart rather than ordinary reordering. Converting
// uint32 values to int64 also handles the 32-bit sequence wrap as a large
// backward jump.
func sequenceRestarted(high, next uint32, reorderWindow uint32) bool {
	if reorderWindow == 0 {
		return next < high
	}
	return int64(next)-int64(high) < -int64(reorderWindow)
}
