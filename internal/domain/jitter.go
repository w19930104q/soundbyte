package domain

import (
	"math"
	"sort"
	"sync"
	"time"
)

// Clock returns the current time. It is a small interface so the playback
// clock can be tested deterministically without sleeping.
type Clock interface {
	Now() time.Time
}

type systemClock struct{}

func (systemClock) Now() time.Time {
	return time.Now()
}

const recoveryWindowMultiplier = 2

// Buffer is a thread-safe packet reordering buffer that holds packets until
// minCount is reached, then releases them in sequence order.
type Buffer struct {
	mu             sync.Mutex
	packets        []*Packet
	minCount       int
	clock          Clock
	recoveryWindow time.Duration
	underrun       bool
	clockOffset    time.Duration
	clockSet       bool
}

// NewBuffer creates a new jitter Buffer.
// minCount is the number of packets to accumulate before popping.
func NewBuffer(minCount int) *Buffer {
	return NewBufferWithClock(minCount, systemClock{})
}

// NewBufferWithClock creates a jitter Buffer that uses clock for live
// underrun recovery. Production code normally uses NewBuffer; tests can inject
// a controllable clock.
func NewBufferWithClock(minCount int, clock Clock) *Buffer {
	if minCount < 1 {
		minCount = 1
	}
	if clock == nil {
		clock = systemClock{}
	}
	return &Buffer{
		minCount:       minCount,
		packets:        make([]*Packet, 0, minCount*2),
		clock:          clock,
		recoveryWindow: time.Duration(minCount) * FrameDuration() * recoveryWindowMultiplier,
	}
}

// Push adds a packet to the buffer and keeps packets sorted by sequence number.
func (b *Buffer) Push(p *Packet) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if p != nil && p.Timestamp != 0 {
		offset := time.Unix(0, timestampToUnixNano(p.Timestamp)).Sub(b.clock.Now())
		// Only estimate from packets that arrive while playback is waiting for
		// a refill. A full buffer can contain intentionally delayed packets,
		// and those must not move the reference clock backwards.
		if (!b.clockSet || offset < b.clockOffset) && !b.underrun && len(b.packets) < b.minCount {
			b.clockOffset = offset
			b.clockSet = true
		}
	}
	b.packets = append(b.packets, p)
	sort.Slice(b.packets, func(i, j int) bool {
		return b.packets[i].Sequence < b.packets[j].Sequence
	})
}

// Pop returns the next packet if the buffer has at least minCount packets.
// Returns nil when the buffer is not full enough.
func (b *Buffer) Pop() *Packet {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.underrun {
		b.recoverLivePosition()
	}
	if len(b.packets) < b.minCount {
		if len(b.packets) == 0 {
			b.underrun = true
		}
		return nil
	}

	p := b.packets[0]
	b.packets = b.packets[1:]
	if len(b.packets) == 0 {
		b.underrun = true
	}
	return p
}

func timestampToUnixNano(timestamp uint64) int64 {
	if timestamp > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(timestamp)
}

func (b *Buffer) recoverLivePosition() {
	if len(b.packets) < b.minCount {
		return
	}

	cutoffTime := b.clock.Now().Add(b.clockOffset - b.recoveryWindow)
	if cutoffTime.UnixNano() < 0 {
		return
	}
	cutoff := uint64(cutoffTime.UnixNano())
	firstLive := 0
	for firstLive < len(b.packets) && b.packets[firstLive].Timestamp != 0 && b.packets[firstLive].Timestamp < cutoff {
		firstLive++
	}
	if firstLive > 0 {
		b.packets = append(b.packets[:0], b.packets[firstLive:]...)
	}

	// Keep waiting until the buffer has rebuilt after stale packets were
	// dropped. A complete live refill clears the underrun state here.
	if len(b.packets) < b.minCount {
		return
	}
	b.underrun = false
}

// FrameDuration returns the wall-clock duration represented by one packet.
func FrameDuration() time.Duration {
	return time.Duration(FrameSizeMs) * time.Millisecond
}

// Len returns the current number of packets in the buffer.
func (b *Buffer) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.packets)
}
