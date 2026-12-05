package main

import (
	"bytes"
	"io"
	"log/slog"
	"strconv"
	"testing"
	"time"

	"soundbyte/internal/domain"
)

func testStreamerWithPackets(t *testing.T, logger *slog.Logger, packets ...*domain.Packet) (*PCMStreamer, *domain.Buffer) {
	t.Helper()
	jb := domain.NewBuffer(1)
	for _, pkt := range packets {
		jb.Push(pkt)
	}
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return NewPCMStreamer(jb, logger), jb
}

func TestPCMStreamer_InsertsSilenceForMissingSequence(t *testing.T) {
	t.Parallel()

	streamer, _ := testStreamerWithPackets(t, nil,
		&domain.Packet{Sequence: 0, Timestamp: 1, Data: []byte{1, 0, 2, 0}},
		&domain.Packet{Sequence: 2, Timestamp: 20, Data: []byte{3, 0, 4, 0}},
	)

	samples := make([][2]float64, 300)
	n, ok := streamer.Stream(samples)
	if !ok {
		t.Fatal("Stream returned ok=false")
	}
	if n != 242 {
		t.Fatalf("filled samples = %d, want 242 (1 + 240 silence + 1)", n)
	}

	if got := samples[0]; got[0] != 1.0/32768.0 || got[1] != 2.0/32768.0 {
		t.Fatalf("first sample = %v, want PCM bytes 1,2", got)
	}
	for i := 1; i <= 240; i++ {
		if samples[i] != [2]float64{} {
			t.Fatalf("gap silence at index %d = %v, want zero", i, samples[i])
		}
	}
	if got := samples[241]; got[0] != 3.0/32768.0 || got[1] != 4.0/32768.0 {
		t.Fatalf("post-gap sample = %v, want PCM bytes 3,4", got)
	}

	stats := streamer.timeline.Stats()
	if stats.Gaps != 1 || stats.MissingFrames != 1 {
		t.Fatalf("timeline stats = %+v, want one missing frame", stats)
	}
}

func TestPCMStreamer_LogsTimestampRegressionAndStillPlays(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	streamer, _ := testStreamerWithPackets(t, logger,
		&domain.Packet{Sequence: 0, Timestamp: 1000, Data: []byte{1, 0, 0, 0}},
		&domain.Packet{Sequence: 1, Timestamp: 900, Data: []byte{2, 0, 0, 0}},
	)

	samples := make([][2]float64, 16)
	n, ok := streamer.Stream(samples)
	if !ok || n != 2 {
		t.Fatalf("Stream() n=%d ok=%v, want 2 samples", n, ok)
	}
	if !bytes.Contains(logs.Bytes(), []byte("audio timestamp moved backwards")) {
		t.Fatalf("logs do not contain timestamp regression warning:\n%s", logs.String())
	}
	if samples[1][0] != 2.0/32768.0 {
		t.Fatalf("second sample = %v, want seq 1 payload", samples[1])
	}
}

func TestPCMStreamer_DiscardsDuplicateSequence(t *testing.T) {
	t.Parallel()

	streamer, _ := testStreamerWithPackets(t, nil,
		&domain.Packet{Sequence: 7, Timestamp: 100, Data: []byte{1, 0, 0, 0}},
		&domain.Packet{Sequence: 7, Timestamp: 100, Data: []byte{2, 0, 0, 0}},
	)

	samples := make([][2]float64, 16)
	n, ok := streamer.Stream(samples)
	if !ok || n != 1 {
		t.Fatalf("Stream() n=%d ok=%v, want only first duplicate played", n, ok)
	}
	if samples[0][0] != 1.0/32768.0 {
		t.Fatalf("played sample = %v, want first packet", samples[0])
	}
	stats := streamer.timeline.Stats()
	if stats.StalePackets != 1 || stats.DuplicatePackets != 1 {
		t.Fatalf("stats = %+v, want one stale duplicate", stats)
	}
}

func TestPCMStreamer_MisalignedPayloadMakesProgress(t *testing.T) {
	t.Parallel()

	for _, payloadLen := range []int{1, 2, 3, 4, 5} {
		payloadLen := payloadLen
		t.Run(strconv.Itoa(payloadLen), func(t *testing.T) {
			t.Parallel()

			streamer, _ := testStreamerWithPackets(t, nil,
				&domain.Packet{Sequence: 0, Data: make([]byte, payloadLen)},
			)
			samples := make([][2]float64, 16)

			done := make(chan struct{})
			var n int
			go func() {
				n, _ = streamer.Stream(samples)
				close(done)
			}()

			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatalf("Stream hung on %d-byte payload", payloadLen)
			}

			switch payloadLen {
			case 1, 2, 3:
				if n != 0 {
					t.Fatalf("n=%d for %d-byte aligned-invalid payload, want 0", n, payloadLen)
				}
			case 4, 5:
				if n != 1 {
					t.Fatalf("n=%d for %d-byte payload, want one complete stereo sample", n, payloadLen)
				}
			}
		})
	}
}

func TestPCMStreamer_DirectStructConstructionRemainsSafe(t *testing.T) {
	t.Parallel()

	jb := domain.NewBuffer(1)
	jb.Push(&domain.Packet{Sequence: 0, Data: []byte{1, 0, 0, 0}})
	streamer := &PCMStreamer{jb: jb}

	samples := make([][2]float64, 8)
	n, ok := streamer.Stream(samples)
	if !ok || n != 1 {
		t.Fatalf("Stream() n=%d ok=%v, want one sample", n, ok)
	}
}
