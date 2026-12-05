package domain

import (
	"math"
	"testing"
)

func TestTimeline_ContiguousPackets(t *testing.T) {
	t.Parallel()

	timeline := NewTimeline()
	for seq := uint32(0); seq < 5; seq++ {
		event := timeline.Observe(&Packet{Sequence: seq, Timestamp: uint64(100 + seq)})
		if event.Gap != 0 || event.Stale || event.TimestampRegression {
			t.Fatalf("seq=%d event=%+v, want contiguous normal event", seq, event)
		}
	}

	stats := timeline.Stats()
	if stats.Gaps != 0 || stats.MissingFrames != 0 || stats.TimestampRegressions != 0 {
		t.Fatalf("stats=%+v, want no continuity problems", stats)
	}
}

func TestTimeline_ReportsSequenceGapAndSilenceLength(t *testing.T) {
	t.Parallel()

	timeline := NewTimeline()
	timeline.Observe(&Packet{Sequence: 10, Timestamp: 1000})
	event := timeline.Observe(&Packet{Sequence: 13, Timestamp: 1015})

	if event.ExpectedSequence != 11 {
		t.Fatalf("expected seq cursor = 11, got %d", event.ExpectedSequence)
	}
	if event.Gap != 2 {
		t.Fatalf("gap = %d, want 2", event.Gap)
	}
	if got := SilenceSamplePairs(event.Gap); got != 2*FrameSamplePairs {
		t.Fatalf("silence pairs = %d, want %d", got, 2*FrameSamplePairs)
	}

	stats := timeline.Stats()
	if stats.Gaps != 1 || stats.MissingFrames != 2 {
		t.Fatalf("stats=%+v, want one gap with two missing frames", stats)
	}
}

func TestTimeline_DuplicateAndStalePacket(t *testing.T) {
	t.Parallel()

	timeline := NewTimeline()
	timeline.Observe(&Packet{Sequence: 7, Timestamp: 100})
	duplicate := timeline.Observe(&Packet{Sequence: 7, Timestamp: 100})
	if !duplicate.Stale || !duplicate.Duplicate {
		t.Fatalf("duplicate event=%+v, want stale duplicate", duplicate)
	}

	late := timeline.Observe(&Packet{Sequence: 6, Timestamp: 90})
	if !late.Stale || late.Duplicate {
		t.Fatalf("late event=%+v, want stale non-duplicate", late)
	}

	stats := timeline.Stats()
	if stats.StalePackets != 2 || stats.DuplicatePackets != 1 {
		t.Fatalf("stats=%+v, want 2 stale and 1 duplicate", stats)
	}
}

func TestTimeline_TimestampRegressionFlaggedButCursorStaysSequence(t *testing.T) {
	t.Parallel()

	timeline := NewTimeline()
	timeline.Observe(&Packet{Sequence: 0, Timestamp: 1000})
	event := timeline.Observe(&Packet{Sequence: 1, Timestamp: 900})

	if !event.TimestampRegression {
		t.Fatalf("event=%+v, want timestamp regression", event)
	}
	if event.Gap != 0 || event.Stale {
		t.Fatalf("event=%+v, want sequence-contiguous packet accepted", event)
	}
	if stats := timeline.Stats(); stats.TimestampRegressions != 1 {
		t.Fatalf("timestamp regressions = %d, want 1", stats.TimestampRegressions)
	}

	next := timeline.Observe(&Packet{Sequence: 2, Timestamp: 1001})
	if next.TimestampRegression || next.Gap != 0 {
		t.Fatalf("next event=%+v, want normal continuation", next)
	}
}

func TestTimeline_SequenceWraparound(t *testing.T) {
	t.Parallel()

	timeline := NewTimeline()
	timeline.Observe(&Packet{Sequence: math.MaxUint32, Timestamp: 1})
	event := timeline.Observe(&Packet{Sequence: 0, Timestamp: 2})
	if event.Gap != 0 || event.Stale || event.Reset {
		t.Fatalf("wraparound event=%+v, want normal sequence continuation", event)
	}
}

func TestTimeline_BackwardSequenceWithNewerTimestampResetsEpoch(t *testing.T) {
	t.Parallel()

	timeline := NewTimeline()
	timeline.Observe(&Packet{Sequence: 1000, Timestamp: 1_000_000})
	event := timeline.Observe(&Packet{Sequence: 0, Timestamp: 2_000_000})

	if !event.Reset || event.Stale || event.Gap != 0 {
		t.Fatalf("reset event=%+v, want epoch reset", event)
	}
	next := timeline.Observe(&Packet{Sequence: 1, Timestamp: 2_000_005})
	if next.Reset || next.Stale || next.Gap != 0 {
		t.Fatalf("post-reset event=%+v, want contiguous new epoch", next)
	}
}
