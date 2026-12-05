package main

import (
	"testing"
	"time"

	"soundbyte/internal/domain"
)

type testClock struct {
	now time.Time
}

func (c *testClock) Now() time.Time {
	return c.now
}

func TestPCMStreamer_UnderrunWritesSilence(t *testing.T) {
	t.Parallel()

	clock := &testClock{now: time.Unix(100, 0)}
	jb := domain.NewBufferWithClock(1, clock)
	streamer := NewPCMStreamer(jb)
	samples := make([][2]float64, domain.FrameSizeBytes/4)

	n, ok := streamer.Stream(samples)
	if !ok {
		t.Fatal("Stream() ok = false, want true")
	}
	if n != len(samples) {
		t.Fatalf("Stream() n = %d, want %d", n, len(samples))
	}
	for i, sample := range samples {
		if sample != [2]float64{} {
			t.Fatalf("sample %d = %v, want silence during underrun", i, sample)
		}
	}
}
