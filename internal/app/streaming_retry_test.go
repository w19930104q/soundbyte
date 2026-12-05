package app

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"soundbyte/internal/domain"
	"soundbyte/internal/testdoubles"
)

type timeoutSendError struct{}

func (*timeoutSendError) Error() string   { return "simulated send timeout" }
func (*timeoutSendError) Timeout() bool   { return true }
func (*timeoutSendError) Temporary() bool { return true }

type structuralTimeoutError struct{}

func (*structuralTimeoutError) Error() string { return "timeout without net.Error" }
func (*structuralTimeoutError) Timeout() bool { return true }

func TestIsRetryableSendError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "plain error", err: errors.New("network down"), want: false},
		{name: "context deadline", err: context.DeadlineExceeded, want: true},
		{name: "os deadline", err: os.ErrDeadlineExceeded, want: true},
		{name: "net style timeout", err: &timeoutSendError{}, want: true},
		{name: "structural timeout", err: &structuralTimeoutError{}, want: true},
		{name: "wrapped timeout", err: fmt.Errorf("send: %w", &structuralTimeoutError{}), want: true},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := isRetryableSendError(tt.err); got != tt.want {
				t.Fatalf("isRetryableSendError(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

func decodeSentPackets(t *testing.T, sent [][]byte) []*domain.Packet {
	t.Helper()
	packets := make([]*domain.Packet, 0, len(sent))
	for i, data := range sent {
		pkt, err := domain.Decode(data)
		if err != nil {
			t.Fatalf("decode sent packet %d: %v", i, err)
		}
		packets = append(packets, pkt)
	}
	return packets
}

func TestStream_TimeoutRetriesSamePacket(t *testing.T) {
	t.Parallel()

	deps := testdoubles.NewServerDeps()
	var reads int32
	deps.Source.ReadFrameFn = func(buf []byte) error {
		if atomic.AddInt32(&reads, 1) == 1 {
			for i := range buf {
				buf[i] = byte(i % 256)
			}
			return nil
		}
		return io.EOF
	}

	var sentMu sync.Mutex
	var sent [][]byte
	var sendCalls int32
	deps.Sender.SendFn = func(data []byte) (int, error) {
		call := atomic.AddInt32(&sendCalls, 1)
		sentMu.Lock()
		sent = append(sent, append([]byte(nil), data...))
		sentMu.Unlock()
		if call == 1 {
			return 0, &timeoutSendError{}
		}
		return len(data), nil
	}

	svc := NewStreamingService(deps.Source, deps.Sender, WithSendRetryPolicy(2, 0))
	if err := svc.Stream(context.Background()); err != nil {
		t.Fatalf("Stream() error = %v, want nil", err)
	}
	if got := atomic.LoadInt32(&sendCalls); got != 2 {
		t.Fatalf("send calls = %d, want 2", got)
	}

	sentMu.Lock()
	defer sentMu.Unlock()
	if len(sent) != 2 || !bytes.Equal(sent[0], sent[1]) {
		t.Fatalf("retry changed encoded packet: calls=%d", len(sent))
	}
	packets := decodeSentPackets(t, sent)
	if packets[0].Sequence != 0 || packets[1].Sequence != 0 {
		t.Fatalf("retry sequences = %d,%d; want both 0", packets[0].Sequence, packets[1].Sequence)
	}
	if packets[0].Timestamp != packets[1].Timestamp {
		t.Fatalf("retry timestamps = %d,%d; want same packet timestamp",
			packets[0].Timestamp, packets[1].Timestamp)
	}
}

func TestStream_ExhaustedTimeoutSkipsFrameAndContinues(t *testing.T) {
	t.Parallel()

	deps := testdoubles.NewServerDeps()
	var reads int32
	deps.Source.ReadFrameFn = func(_ []byte) error {
		if atomic.AddInt32(&reads, 1) <= 3 {
			return nil
		}
		return io.EOF
	}

	var sentMu sync.Mutex
	var sent [][]byte
	var sendCalls int32
	deps.Sender.SendFn = func(data []byte) (int, error) {
		atomic.AddInt32(&sendCalls, 1)
		sentMu.Lock()
		sent = append(sent, append([]byte(nil), data...))
		sentMu.Unlock()
		return 0, &timeoutSendError{}
	}

	svc := NewStreamingService(deps.Source, deps.Sender, WithSendRetryPolicy(3, 0))
	if err := svc.Stream(context.Background()); err != nil {
		t.Fatalf("Stream() error = %v, want nil after explicit skips", err)
	}
	if got := atomic.LoadInt32(&sendCalls); got != 9 {
		t.Fatalf("send calls = %d, want 9 (3 frames x 3 attempts)", got)
	}

	sentMu.Lock()
	defer sentMu.Unlock()
	packets := decodeSentPackets(t, sent)
	wantSequences := []uint32{0, 0, 0, 1, 1, 1, 2, 2, 2}
	if len(packets) != len(wantSequences) {
		t.Fatalf("decoded packets = %d, want %d", len(packets), len(wantSequences))
	}
	for i, want := range wantSequences {
		if packets[i].Sequence != want {
			t.Fatalf("packet %d sequence = %d, want %d", i, packets[i].Sequence, want)
		}
	}
	for seq := uint32(0); seq < 3; seq++ {
		first := int(seq * 3)
		if !bytes.Equal(sent[first], sent[first+1]) || !bytes.Equal(sent[first], sent[first+2]) {
			t.Fatalf("frame seq=%d retried different encoded bytes", seq)
		}
	}
}

func TestStream_RetryWaitStopsOnContextCancel(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	deps := testdoubles.NewServerDeps()
	deps.Source.ReadFrameFn = func(_ []byte) error { return nil }

	var sendCalls int32
	deps.Sender.SendFn = func(_ []byte) (int, error) {
		if atomic.AddInt32(&sendCalls, 1) == 1 {
			cancel()
			return 0, &timeoutSendError{}
		}
		return 0, nil
	}

	svc := NewStreamingService(deps.Source, deps.Sender, WithSendRetryPolicy(10, time.Second))
	start := time.Now()
	err := svc.Stream(ctx)
	elapsed := time.Since(start)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Stream() err = %v, want context.Canceled", err)
	}
	if got := atomic.LoadInt32(&sendCalls); got != 1 {
		t.Fatalf("send calls = %d, want one before cancellation", got)
	}
	if elapsed > 250*time.Millisecond {
		t.Fatalf("Stream took %s after cancel, retry wait was not interrupted", elapsed)
	}
}

func TestStream_NonTimeoutSendErrorIsNotRetried(t *testing.T) {
	t.Parallel()

	deps := testdoubles.NewServerDeps()
	var reads int32
	deps.Source.ReadFrameFn = func(_ []byte) error {
		if atomic.AddInt32(&reads, 1) == 1 {
			return nil
		}
		return io.EOF
	}

	var sendCalls int32
	deps.Sender.SendFn = func(_ []byte) (int, error) {
		atomic.AddInt32(&sendCalls, 1)
		return 0, errors.New("permission denied")
	}

	svc := NewStreamingService(deps.Source, deps.Sender, WithSendRetryPolicy(5, 0))
	if err := svc.Stream(context.Background()); err != nil {
		t.Fatalf("Stream() error = %v, want nil", err)
	}
	if got := atomic.LoadInt32(&sendCalls); got != 1 {
		t.Fatalf("send calls = %d, want 1 for non-timeout error", got)
	}
}

func TestStream_TimestampsRemainMonotonicAcrossFrames(t *testing.T) {
	t.Parallel()

	clockTime := time.Unix(1_700_000_000, 0)
	clock := func() time.Time {
		clockTime = clockTime.Add(time.Millisecond)
		return clockTime
	}

	deps := testdoubles.NewServerDeps()
	var reads int32
	deps.Source.ReadFrameFn = func(_ []byte) error {
		if atomic.AddInt32(&reads, 1) <= 3 {
			return nil
		}
		return io.EOF
	}

	var sentMu sync.Mutex
	var sent [][]byte
	deps.Sender.SendFn = func(data []byte) (int, error) {
		sentMu.Lock()
		sent = append(sent, append([]byte(nil), data...))
		sentMu.Unlock()
		return len(data), nil
	}

	svc := NewStreamingService(deps.Source, deps.Sender, WithClock(clock))
	if err := svc.Stream(context.Background()); err != nil {
		t.Fatalf("Stream() error = %v, want nil", err)
	}

	sentMu.Lock()
	defer sentMu.Unlock()
	packets := decodeSentPackets(t, sent)
	wantDelta := uint64(time.Millisecond)
	var previous uint64
	for i, pkt := range packets {
		if i > 0 {
			if pkt.Timestamp <= previous {
				t.Fatalf("timestamp %d <= previous %d", pkt.Timestamp, previous)
			}
			if pkt.Timestamp-previous != wantDelta {
				t.Fatalf("timestamp delta = %d, want %d", pkt.Timestamp-previous, wantDelta)
			}
		}
		previous = pkt.Timestamp
	}
}
