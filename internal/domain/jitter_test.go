package domain

import (
	"sync"
	"testing"
	"time"
)

type fakeClock struct {
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	return c.now
}

func TestBuffer_PopBeforeMin(t *testing.T) {
	t.Parallel()
	b := NewBuffer(3)
	b.Push(&Packet{Sequence: 1})
	b.Push(&Packet{Sequence: 2})
	if got := b.Pop(); got != nil {
		t.Fatalf("pop before minCount = %+v, want nil", got)
	}
}

func TestBuffer_PushPopOrdered(t *testing.T) {
	t.Parallel()
	b := NewBuffer(2)
	b.Push(&Packet{Sequence: 1})
	b.Push(&Packet{Sequence: 2})
	b.Push(&Packet{Sequence: 3})
	if got := b.Pop(); got == nil || got.Sequence != 1 {
		t.Fatalf("pop[0] = %+v, want seq=1", got)
	}
	if got := b.Pop(); got == nil || got.Sequence != 2 {
		t.Fatalf("pop[1] = %+v, want seq=2", got)
	}
	if got := b.Pop(); got != nil {
		t.Fatalf("pop[2] = %+v, want nil (below minCount)", got)
	}
}

func TestBuffer_PushReorders(t *testing.T) {
	t.Parallel()
	b := NewBuffer(1)
	b.Push(&Packet{Sequence: 5})
	b.Push(&Packet{Sequence: 2})
	b.Push(&Packet{Sequence: 9})
	b.Push(&Packet{Sequence: 1})

	var got []uint32
	for {
		p := b.Pop()
		if p == nil {
			break
		}
		got = append(got, p.Sequence)
	}
	want := []uint32{1, 2, 5, 9}
	if len(got) != len(want) {
		t.Fatalf("len(got) = %d, want %d", len(got), len(want))
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("pop order = %v, want %v", got, want)
		}
	}
}

func TestBuffer_Len(t *testing.T) {
	t.Parallel()
	b := NewBuffer(2)
	if b.Len() != 0 {
		t.Fatalf("Len() = %d, want 0", b.Len())
	}
	b.Push(&Packet{Sequence: 1})
	if b.Len() != 1 {
		t.Fatalf("Len() = %d, want 1", b.Len())
	}
	b.Push(&Packet{Sequence: 2})
	if b.Len() != 2 {
		t.Fatalf("Len() = %d, want 2", b.Len())
	}
	_ = b.Pop()
	if b.Len() != 1 {
		t.Fatalf("Len() after pop = %d, want 1", b.Len())
	}
}

// TestBuffer_ConcurrentPushPop exercises the Buffer mutex under -race;
// AGENTS.md mandates race testing of jitter paths.
func TestBuffer_ConcurrentPushPop(t *testing.T) {
	t.Parallel()
	b := NewBuffer(4)
	var wg sync.WaitGroup

	const writers uint32 = 4
	const perWriter uint32 = 100
	wg.Add(int(writers))
	for w := uint32(0); w < writers; w++ {
		base := w * perWriter
		go func() {
			defer wg.Done()
			for i := uint32(0); i < perWriter; i++ {
				b.Push(&Packet{Sequence: base + i})
			}
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		var popped uint32
		for popped < writers*perWriter-4 {
			if p := b.Pop(); p != nil {
				popped++
			}
		}
	}()

	wg.Wait()
}

func TestBuffer_UnderrunRecoveryDropsStaleBacklog(t *testing.T) {
	t.Parallel()

	clock := &fakeClock{now: time.Unix(100, 0).Add(time.Second)}
	b := NewBufferWithClock(1, clock)

	// Prime the normal jitter buffer.
	b.Push(&Packet{Sequence: 0, Timestamp: uint64(clock.now.Add(FrameDuration()).UnixNano())})
	got := b.Pop()
	if got == nil {
		t.Fatal("Pop() = nil before underrun")
	}

	// The network stalls for much longer than the 10 ms recovery window.
	clock.now = clock.now.Add(200 * time.Millisecond)
	if got := b.Pop(); got != nil {
		t.Fatalf("Pop during underrun = %+v, want nil", got)
	}

	// Both stale and fresh packets arrive when connectivity returns. Once the
	// buffer has filled again, the old frames must not be played back quickly.
	staleTime := clock.now.Add(-100 * time.Millisecond)
	for seq := uint32(1); seq < 4; seq++ {
		b.Push(&Packet{
			Sequence:  seq,
			Timestamp: uint64(staleTime.Add(time.Duration(seq-1) * FrameDuration()).UnixNano()),
		})
	}
	for seq := uint32(4); seq < 7; seq++ {
		b.Push(&Packet{
			Sequence:  seq,
			Timestamp: uint64(clock.now.Add(time.Duration(seq-4) * FrameDuration()).UnixNano()),
		})
	}

	got = b.Pop()
	if got == nil {
		t.Fatal("Pop after recovery = nil, want first live packet")
	}
	if got.Sequence != 4 {
		t.Fatalf("first recovered packet sequence = %d, want 4", got.Sequence)
	}
}

func TestBuffer_UnderrunStaysSilentWhileRefillIsTooStale(t *testing.T) {
	t.Parallel()

	clock := &fakeClock{now: time.Unix(100, 0).Add(time.Second)}
	b := NewBufferWithClock(1, clock)

	b.Push(&Packet{Sequence: 0, Timestamp: uint64(clock.now.Add(FrameDuration()).UnixNano())})
	got := b.Pop()
	if got == nil {
		t.Fatal("Pop() = nil before underrun")
	}

	clock.now = clock.now.Add(time.Second)
	if got := b.Pop(); got != nil {
		t.Fatalf("Pop during empty buffer = %+v, want nil", got)
	}

	// A complete refill consisting only of old audio must be discarded rather
	// than rendered in a burst after a long disconnect.
	staleTime := clock.now.Add(-500 * time.Millisecond)
	for seq := uint32(1); seq < 4; seq++ {
		b.Push(&Packet{
			Sequence:  seq,
			Timestamp: uint64(staleTime.Add(time.Duration(seq-1) * FrameDuration()).UnixNano()),
		})
	}

	if got := b.Pop(); got != nil {
		t.Fatalf("Pop stale refill = %+v, want nil until fresh packets arrive", got)
	}
	if b.Len() != 0 {
		t.Fatalf("Len after stale refill = %d, want 0", b.Len())
	}

	// Fresh packets rebuild the buffer and resume normally from live audio.
	for seq := uint32(4); seq < 7; seq++ {
		b.Push(&Packet{
			Sequence:  seq,
			Timestamp: uint64(clock.now.Add(time.Duration(seq-4) * FrameDuration()).UnixNano()),
		})
	}
	got = b.Pop()
	if got == nil || got.Sequence != 4 {
		t.Fatalf("Pop after fresh refill = %+v, want seq 4", got)
	}
}

func TestBuffer_ContinuousStreamKeepsNormalJitterBuffering(t *testing.T) {
	t.Parallel()

	clock := &fakeClock{now: time.Unix(100, 0).Add(time.Second)}
	b := NewBufferWithClock(3, clock)

	for seq := uint32(0); seq < 6; seq++ {
		clock.now = clock.now.Add(FrameDuration())
		b.Push(&Packet{
			Sequence:  seq,
			Timestamp: uint64(clock.now.UnixNano()),
		})
	}

	for want := uint32(0); want < 4; want++ {
		got := b.Pop()
		if got == nil {
			t.Fatalf("Pop %d = nil, want packet while normal buffer remains filled", want)
		}
		if got.Sequence != want {
			t.Fatalf("Pop %d sequence = %d, want %d", want, got.Sequence, want)
		}
	}

	clock.now = clock.now.Add(FrameDuration())
	if got := b.Pop(); got != nil {
		t.Fatalf("Pop below minCount = %+v, want nil", got)
	}

	for seq := uint32(6); seq < 8; seq++ {
		clock.now = clock.now.Add(FrameDuration())
		b.Push(&Packet{
			Sequence:  seq,
			Timestamp: uint64(clock.now.UnixNano()),
		})
	}

	got := b.Pop()
	if got == nil || got.Sequence != 4 {
		t.Fatalf("Pop after brief refill = %+v, want buffered seq 4", got)
	}
}

func TestBuffer_UnderrunRecoveryAdjustsSenderClockSkew(t *testing.T) {
	t.Parallel()

	clock := &fakeClock{now: time.Unix(100, 0).Add(time.Second)}
	b := NewBufferWithClock(1, clock)
	senderSkew := 500 * time.Millisecond

	b.Push(&Packet{
		Sequence:  0,
		Timestamp: uint64(clock.now.Add(senderSkew + FrameDuration()).UnixNano()),
	})
	if got := b.Pop(); got == nil {
		t.Fatal("Pop() = nil before underrun")
	}

	clock.now = clock.now.Add(time.Second)
	if got := b.Pop(); got != nil {
		t.Fatalf("Pop during empty buffer = %+v, want nil", got)
	}

	// This packet is 5 ms old after the 500 ms sender/client clock offset is
	// removed, so it remains inside the 10 ms recovery window.
	b.Push(&Packet{
		Sequence:  1,
		Timestamp: uint64(clock.now.Add(senderSkew - 5*time.Millisecond).UnixNano()),
	})

	got := b.Pop()
	if got == nil {
		t.Fatal("Pop() = nil, want recent packet retained despite clock skew")
	}
	if got.Sequence != 1 {
		t.Fatalf("Pop sequence = %d, want 1", got.Sequence)
	}
}

func TestBuffer_UnderrunRecoveryKeepsZeroTimestampPackets(t *testing.T) {
	t.Parallel()

	clock := &fakeClock{now: time.Unix(100, 0)}
	b := NewBufferWithClock(1, clock)
	b.Push(&Packet{Sequence: 0})
	if got := b.Pop(); got == nil {
		t.Fatal("Pop() = nil before underrun")
	}

	clock.now = clock.now.Add(time.Hour)
	if got := b.Pop(); got != nil {
		t.Fatalf("Pop during underrun = %+v, want nil", got)
	}

	b.Push(&Packet{Sequence: 1})
	got := b.Pop()
	if got == nil || got.Sequence != 1 {
		t.Fatalf("Pop zero-timestamp packet = %+v, want seq 1", got)
	}
}
