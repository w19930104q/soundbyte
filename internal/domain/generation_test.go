package domain

import (
	"sync"
	"testing"
	"time"
)

func TestGenerationDetector_InitialStreamDoesNotChangeGeneration(t *testing.T) {
	t.Parallel()

	d := NewGenerationDetector()
	now := time.Unix(1_700_000_000, 0)

	first := d.Observe(&Packet{Sequence: 0}, "192.0.2.10:5000", now)
	if first.Changed {
		t.Fatalf("first packet Changed = true, want false")
	}
	if first.Generation != InitialGeneration {
		t.Fatalf("first Generation = %d, want %d", first.Generation, InitialGeneration)
	}

	next := d.Observe(&Packet{Sequence: 1}, "192.0.2.10:5000", now.Add(5*time.Millisecond))
	if next.Changed || next.Generation != InitialGeneration {
		t.Fatalf("continuous packet decision = %+v, want unchanged generation %d", next, InitialGeneration)
	}
}

func TestGenerationDetector_SequenceResetStartsNewGeneration(t *testing.T) {
	t.Parallel()

	d := NewGenerationDetector()
	now := time.Unix(1_700_000_000, 0)

	for seq := uint32(1000); seq < 1005; seq++ {
		decision := d.Observe(&Packet{Sequence: seq}, "192.0.2.10:5000", now.Add(time.Duration(seq-1000)*5*time.Millisecond))
		if decision.Changed {
			t.Fatalf("seq %d unexpectedly started generation: %+v", seq, decision)
		}
	}

	reconnect := d.Observe(&Packet{Sequence: 0}, "192.0.2.10:5000", now.Add(30*time.Millisecond))
	if !reconnect.Changed {
		t.Fatal("sequence reset after a long session did not start a generation")
	}
	if reconnect.Reason != GenerationReasonSequenceReset {
		t.Fatalf("Reason = %q, want %q", reconnect.Reason, GenerationReasonSequenceReset)
	}
	if reconnect.Generation != InitialGeneration+1 || reconnect.Previous != InitialGeneration {
		t.Fatalf("decision generations = current %d previous %d, want 2/1", reconnect.Generation, reconnect.Previous)
	}

	after := d.Observe(&Packet{Sequence: 1}, "192.0.2.10:5000", now.Add(35*time.Millisecond))
	if after.Changed || after.Generation != InitialGeneration+1 {
		t.Fatalf("packet after reset decision = %+v, want generation 2 unchanged", after)
	}
}

func TestGenerationDetector_ReorderWindowToleratesSmallRegressions(t *testing.T) {
	t.Parallel()

	d := NewGenerationDetector(WithSequenceReorderWindow(8))
	now := time.Unix(1_700_000_000, 0)

	d.Observe(&Packet{Sequence: 100}, "source", now)

	// A regression exactly at the window boundary is still reordering.
	boundary := d.Observe(&Packet{Sequence: 92}, "source", now.Add(time.Millisecond))
	if boundary.Changed {
		t.Fatalf("regression at window boundary started generation: %+v", boundary)
	}

	// One more packet behind the high-water mark is a session reset.
	reset := d.Observe(&Packet{Sequence: 91}, "source", now.Add(2*time.Millisecond))
	if !reset.Changed || reset.Reason != GenerationReasonSequenceReset {
		t.Fatalf("decision for seq 91 = %+v, want sequence reset", reset)
	}
}

func TestGenerationDetector_SourceEndpointChangeStartsGeneration(t *testing.T) {
	t.Parallel()

	d := NewGenerationDetector()
	now := time.Unix(1_700_000_000, 0)

	d.Observe(&Packet{Sequence: 0}, "192.0.2.10:4000", now)
	decision := d.Observe(&Packet{Sequence: 1}, "192.0.2.10:4001", now.Add(5*time.Millisecond))

	if !decision.Changed || decision.Reason != GenerationReasonSourceChanged {
		t.Fatalf("source change decision = %+v, want source-changed", decision)
	}
	if decision.Generation != InitialGeneration+1 {
		t.Fatalf("Generation = %d, want %d", decision.Generation, InitialGeneration+1)
	}
}

func TestGenerationDetector_IdleGapStartsGeneration(t *testing.T) {
	t.Parallel()

	d := NewGenerationDetector(WithReconnectIdleTimeout(100 * time.Millisecond))
	now := time.Unix(1_700_000_000, 0)

	d.Observe(&Packet{Sequence: 0}, "source", now)
	d.Observe(&Packet{Sequence: 1}, "source", now.Add(5*time.Millisecond))

	decision := d.Observe(&Packet{Sequence: 2}, "source", now.Add(105*time.Millisecond))
	if !decision.Changed || decision.Reason != GenerationReasonIdleReconnect {
		t.Fatalf("idle gap decision = %+v, want idle-reconnect", decision)
	}
}

func TestGenerationDetector_DisabledIdleDoesNotResetOnGap(t *testing.T) {
	t.Parallel()

	d := NewGenerationDetector(WithReconnectIdleTimeout(0))
	now := time.Unix(1_700_000_000, 0)

	d.Observe(&Packet{Sequence: 0}, "source", now)
	decision := d.Observe(&Packet{Sequence: 10_000}, "source", now.Add(time.Hour))

	if decision.Changed {
		t.Fatalf("disabled idle detector changed on gap: %+v", decision)
	}
}

func TestGenerationDetector_ExplicitBeginNext(t *testing.T) {
	t.Parallel()

	d := NewGenerationDetector()
	decision := d.BeginNext(GenerationReasonExplicit)

	if !decision.Changed || decision.Generation != InitialGeneration+1 {
		t.Fatalf("BeginNext decision = %+v, want changed generation 2", decision)
	}

	observed := d.Observe(&Packet{Sequence: 0}, "source", time.Now())
	if observed.Changed || observed.Generation != InitialGeneration+1 {
		t.Fatalf("Observe after explicit boundary = %+v, want generation 2 unchanged", observed)
	}
}

func TestBuffer_ResetGenerationDiscardsOldPackets(t *testing.T) {
	t.Parallel()

	b := NewBuffer(1)
	for seq := uint32(10); seq < 15; seq++ {
		b.Push(&Packet{Sequence: seq, Data: make([]byte, FrameSizeBytes)})
	}
	if got := b.Generation(); got != InitialGeneration {
		t.Fatalf("Generation before reset = %d, want %d", got, InitialGeneration)
	}
	if b.Len() != 5 {
		t.Fatalf("Len before reset = %d, want 5", b.Len())
	}

	next := b.ResetGeneration()
	if next != InitialGeneration+1 {
		t.Fatalf("ResetGeneration = %d, want %d", next, InitialGeneration+1)
	}
	if b.Len() != 0 {
		t.Fatalf("Len after reset = %d, want 0", b.Len())
	}
	if p := b.Pop(); p != nil {
		t.Fatalf("Pop after reset = seq %d, want nil", p.Sequence)
	}

	b.Push(&Packet{Sequence: 0, Data: make([]byte, FrameSizeBytes)})
	p := b.Pop()
	if p == nil || p.Sequence != 0 {
		t.Fatalf("Pop after new packet = %+v, want sequence 0", p)
	}
	if got := b.Generation(); got != InitialGeneration+1 {
		t.Fatalf("Generation after reset = %d, want %d", got, InitialGeneration+1)
	}
}

func TestBuffer_GenerationRemainsStableDuringNormalPlayback(t *testing.T) {
	t.Parallel()

	b := NewBuffer(2)
	b.Push(&Packet{Sequence: 1})
	b.Push(&Packet{Sequence: 2})

	if p := b.Pop(); p == nil || p.Sequence != 1 {
		t.Fatalf("first Pop = %+v, want seq 1", p)
	}
	if got := b.Generation(); got != InitialGeneration {
		t.Fatalf("Generation during playback = %d, want %d", got, InitialGeneration)
	}
}

// TestBuffer_ConcurrentGenerationReset exercises reset, push, and pop together
// under -race; the jitter/generation path touches shared buffer state.
func TestBuffer_ConcurrentGenerationReset(t *testing.T) {
	t.Parallel()

	b := NewBuffer(4)
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := uint32(0); i < 1000; i++ {
			b.Push(&Packet{Sequence: i})
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			_ = b.ResetGeneration()
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			_ = b.Pop()
		}
	}()

	wg.Wait()
}
