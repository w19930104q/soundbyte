package domain

import "sync"

// sequenceForwardWindow is half of the uint32 sequence space. Distances below
// it are treated as forward progress; larger distances are stale, duplicate,
// or a new server epoch after sequence reset.
const sequenceForwardWindow = uint32(1 << 31)

// TimelineEvent describes how one packet relates to the expected sequence
// and timestamp cursor.
type TimelineEvent struct {
	// Sequence is the packet sequence that was observed.
	Sequence uint32
	// ExpectedSequence is the next sequence the timeline was waiting for.
	ExpectedSequence uint32
	// Gap is the number of sequence numbers skipped before Sequence.
	Gap uint32
	// Stale reports that Sequence is behind the playback cursor.
	Stale bool
	// Duplicate reports that the packet repeats an already consumed sequence.
	Duplicate bool
	// Reset reports that a backward sequence appears to start a new stream epoch.
	Reset bool
	// TimestampRegression reports a timestamp below the previous high-water mark.
	TimestampRegression bool
	// PreviousTimestamp is the timestamp high-water mark before this observation.
	PreviousTimestamp uint64
}

// TimelineStats contains cumulative sequence/timestamp continuity counters.
type TimelineStats struct {
	Gaps                 uint64
	MissingFrames        uint64
	StalePackets         uint64
	DuplicatePackets     uint64
	TimestampRegressions uint64
	StreamResets         uint64
}

// Timeline tracks sequence continuity and monotonic timestamp sanity for
// packets handed to the playback path. It is safe for concurrent use.
type Timeline struct {
	mu                   sync.Mutex
	initialized          bool
	nextSequence         uint32
	lastTimestamp        uint64
	gaps                 uint64
	missingFrames        uint64
	stalePackets         uint64
	duplicatePackets     uint64
	timestampRegressions uint64
	streamResets         uint64
}

// NewTimeline creates an empty sequence/timestamp timeline.
func NewTimeline() *Timeline {
	return &Timeline{}
}

// Observe updates the cursor for p and returns its continuity event.
// The first observed packet establishes the cursor, so clients joining an
// existing stream do not invent a gap for earlier server packets.
func (t *Timeline) Observe(p *Packet) TimelineEvent {
	if p == nil {
		return TimelineEvent{}
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	event := TimelineEvent{
		Sequence:          p.Sequence,
		ExpectedSequence:  t.nextSequence,
		PreviousTimestamp: t.lastTimestamp,
	}

	if !t.initialized {
		t.initialized = true
		t.nextSequence = p.Sequence + 1
		t.lastTimestamp = p.Timestamp
		return event
	}

	forward := p.Sequence - t.nextSequence
	switch {
	case forward == 0:
		t.nextSequence = p.Sequence + 1
	case forward < sequenceForwardWindow:
		event.Gap = forward
		t.gaps++
		t.missingFrames += uint64(forward)
		t.nextSequence = p.Sequence + 1
	default:
		if p.Timestamp > t.lastTimestamp {
			// A much older sequence with a newer sender clock is the visible
			// signature of a server restart whose sequence counter reset.
			event.Reset = true
			t.streamResets++
			t.nextSequence = p.Sequence + 1
		} else {
			event.Stale = true
			t.stalePackets++
			if p.Sequence == t.nextSequence-1 {
				event.Duplicate = true
				t.duplicatePackets++
			}
		}
	}

	if p.Timestamp < t.lastTimestamp {
		event.TimestampRegression = true
		t.timestampRegressions++
	}
	if p.Timestamp > t.lastTimestamp {
		t.lastTimestamp = p.Timestamp
	}

	return event
}

// Stats returns a snapshot of continuity counters.
func (t *Timeline) Stats() TimelineStats {
	t.mu.Lock()
	defer t.mu.Unlock()
	return TimelineStats{
		Gaps:                 t.gaps,
		MissingFrames:        t.missingFrames,
		StalePackets:         t.stalePackets,
		DuplicatePackets:     t.duplicatePackets,
		TimestampRegressions: t.timestampRegressions,
		StreamResets:         t.streamResets,
	}
}

// SilenceSamplePairs returns the number of zero-valued stereo sample pairs
// required to replace gap missing fixed-size audio frames.
func SilenceSamplePairs(gap uint32) int {
	return int(gap) * FrameSamplePairs
}
