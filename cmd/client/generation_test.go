package main

import (
	"context"
	"encoding/binary"
	"io"
	"log/slog"
	"math"
	"net"
	"sync"
	"testing"
	"time"

	adaptudp "soundbyte/internal/adapters/udp"
	"soundbyte/internal/domain"

	"github.com/gopxl/beep/v2"
)

func generationTestPacket(seq uint32, sample uint16) *domain.Packet {
	data := make([]byte, domain.FrameSizeBytes)
	for i := 0; i < len(data); i += 4 {
		binary.LittleEndian.PutUint16(data[i:i+2], sample)
		binary.LittleEndian.PutUint16(data[i+2:i+4], sample)
	}
	return &domain.Packet{
		Sequence:  seq,
		Timestamp: uint64(time.Now().UnixNano()),
		Data:      data,
	}
}

func assertConstantSamples(t *testing.T, samples [][2]float64, want uint16) {
	t.Helper()
	//nolint:gosec // test bit patterns are positive S16 values (1000 and 20000)
	expected := float64(int16(want)) / 32768.0
	for i, sample := range samples {
		if math.Abs(sample[0]-expected) > 1e-12 || math.Abs(sample[1]-expected) > 1e-12 {
			t.Fatalf("sample %d = (%v, %v), want constant %v", i, sample[0], sample[1], expected)
		}
	}
}

func TestPCMStreamer_ResetGenerationDiscardsPartialOldPacket(t *testing.T) {
	t.Parallel()

	jb := domain.NewBuffer(1)
	jb.Push(generationTestPacket(1000, 1000))
	streamer := NewPCMStreamer(jb)

	first := make([][2]float64, 10)
	n, ok := streamer.Stream(first)
	if !ok || n != len(first) {
		t.Fatalf("first Stream = n=%d ok=%v, want n=%d ok=true", n, ok, len(first))
	}
	assertConstantSamples(t, first, 1000)
	if streamer.rawPos != 40 {
		t.Fatalf("rawPos after partial packet = %d, want 40", streamer.rawPos)
	}

	nextGeneration := jb.ResetGeneration()
	streamer.ResetGeneration(nextGeneration)
	jb.Push(generationTestPacket(0, 20_000))

	second := make([][2]float64, domain.FrameSizeBytes/4) // one 5 ms stereo frame packet
	n, ok = streamer.Stream(second)
	if !ok || n != len(second) {
		t.Fatalf("second Stream = n=%d ok=%v, want n=%d ok=true", n, ok, len(second))
	}
	assertConstantSamples(t, second, 20_000)
}

func TestPCMStreamer_DetectsBufferGenerationChange(t *testing.T) {
	t.Parallel()

	jb := domain.NewBuffer(1)
	jb.Push(generationTestPacket(1000, 1000))
	streamer := NewPCMStreamer(jb)

	partial := make([][2]float64, 10)
	if n, _ := streamer.Stream(partial); n != len(partial) {
		t.Fatalf("partial Stream n = %d, want %d", n, len(partial))
	}

	// The receive loop owns the buffer boundary; the streamer must notice it
	// on its next pull even if ResetGeneration was not called directly.
	jb.ResetGeneration()
	jb.Push(generationTestPacket(0, 20_000))

	out := make([][2]float64, 10)
	if n, ok := streamer.Stream(out); !ok || n != len(out) {
		t.Fatalf("generation-switch Stream = n=%d ok=%v", n, ok)
	}
	assertConstantSamples(t, out, 20_000)
}

func TestPCMStreamer_EmptyBufferReturnsSilenceAndStaysInMixer(t *testing.T) {
	t.Parallel()

	jb := domain.NewBuffer(20)
	streamer := NewPCMStreamer(jb)

	samples := make([][2]float64, 512)
	n, ok := streamer.Stream(samples)
	if !ok || n != len(samples) {
		t.Fatalf("empty Stream = n=%d ok=%v, want full silent request", n, ok)
	}
	for i, sample := range samples {
		if sample != [2]float64{} {
			t.Fatalf("sample %d = %v, want silence", i, sample)
		}
	}

	mixer := beep.Mixer{}
	mixer.Add(streamer)
	mixed := make([][2]float64, 512)
	if n, ok := mixer.Stream(mixed); !ok || n != len(mixed) {
		t.Fatalf("mixer Stream = n=%d ok=%v", n, ok)
	}
	if mixer.Len() != 1 {
		t.Fatalf("mixer Len after underrun = %d, want streamer retained", mixer.Len())
	}
}

func waitForClientCondition(t *testing.T, timeout time.Duration, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("timed out waiting for condition")
}

func TestReceiveLoop_SequenceResetSwitchesAudioGeneration(t *testing.T) {
	t.Parallel()

	clientConn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("listen client UDP: %v", err)
	}
	senderConn, err := net.DialUDP("udp", nil, clientConn.LocalAddr().(*net.UDPAddr))
	if err != nil {
		_ = clientConn.Close()
		t.Fatalf("dial sender UDP: %v", err)
	}
	t.Cleanup(func() {
		_ = clientConn.Close()
		_ = senderConn.Close()
	})

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	jb := domain.NewBuffer(1)
	streamer := NewPCMStreamer(jb)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(1)
	go receiveLoop(ctx, &wg, logger, adaptudp.NewReceiver(clientConn, nil), jb, clientConn)

	sendPacket := func(seq uint32) {
		t.Helper()
		pkt := generationTestPacket(seq, 1)
		encoded, err := pkt.Encode()
		if err != nil {
			t.Fatalf("encode packet seq %d: %v", seq, err)
		}
		if _, err := senderConn.Write(encoded); err != nil {
			t.Fatalf("write packet seq %d: %v", seq, err)
		}
	}

	for seq := uint32(1000); seq < 1005; seq++ {
		sendPacket(seq)
		time.Sleep(5 * time.Millisecond)
	}
	waitForClientCondition(t, 2*time.Second, func() bool { return jb.Len() >= 5 })

	for seq := uint32(0); seq < 3; seq++ {
		sendPacket(seq)
		time.Sleep(5 * time.Millisecond)
	}
	waitForClientCondition(t, 2*time.Second, func() bool {
		return jb.Generation() == domain.InitialGeneration+1
	})
	waitForClientCondition(t, 2*time.Second, func() bool { return jb.Len() >= 3 })

	// The playback pull must observe the new generation and render the first
	// new packet, not one of the discarded high-sequence old packets.
	played := make([][2]float64, domain.FrameSizeBytes/4)
	if n, ok := streamer.Stream(played); !ok || n != len(played) {
		t.Fatalf("integrated Stream = n=%d ok=%v, want %d samples", n, ok, len(played))
	}
	assertConstantSamples(t, played, 1)
	if streamer.generation != domain.InitialGeneration+1 {
		t.Fatalf("streamer generation = %d, want %d", streamer.generation, domain.InitialGeneration+1)
	}

	cancel()
	_ = clientConn.Close()

	stopped := make(chan struct{})
	go func() {
		wg.Wait()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("receiveLoop did not stop after context cancellation and conn close")
	}

	var sequences []uint32
	for {
		pkt := jb.Pop()
		if pkt == nil {
			break
		}
		sequences = append(sequences, pkt.Sequence)
	}
	// Sequence 0 was consumed by the streamer above; sequences 1 and 2 remain.
	want := []uint32{1, 2}
	if len(sequences) != len(want) {
		t.Fatalf("played/buffered sequences = %v, want %v", sequences, want)
	}
	for i := range want {
		if sequences[i] != want[i] {
			t.Fatalf("sequences = %v, want %v (old generation packets survived reset)", sequences, want)
		}
	}
}
