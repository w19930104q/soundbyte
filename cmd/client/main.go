// Package main implements the audio client which receives UDP audio and plays it.
package main

import (
	"context"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	adaptudp "soundbyte/internal/adapters/udp"
	"soundbyte/internal/domain"
	"soundbyte/pkg/middleware"

	"github.com/gopxl/beep/v2"
	"github.com/gopxl/beep/v2/speaker"
)

// PCMStreamer implements beep.Streamer for raw PCM pulled from the jitter buffer.
type PCMStreamer struct {
	jb *domain.Buffer

	rawBytes []byte
	rawPos   int

	timeline     *domain.Timeline
	silencePairs int
	logger       *slog.Logger
}

// NewPCMStreamer returns a PCMStreamer backed by jb.
func NewPCMStreamer(jb *domain.Buffer, loggers ...*slog.Logger) *PCMStreamer {
	logger := slog.Default()
	for _, candidate := range loggers {
		if candidate != nil {
			logger = candidate
			break
		}
	}
	return &PCMStreamer{
		jb:       jb,
		timeline: domain.NewTimeline(),
		logger:   logger,
	}
}

// Stream fills samples with S16LE stereo audio from the jitter buffer.
func (s *PCMStreamer) Stream(samples [][2]float64) (n int, ok bool) {
	filled := 0
	for filled < len(samples) {
		if s.silencePairs > 0 {
			remaining := s.silencePairs
			if available := len(samples) - filled; remaining > available {
				remaining = available
			}
			for i := 0; i < remaining; i++ {
				samples[filled+i] = [2]float64{}
			}
			filled += remaining
			s.silencePairs -= remaining
			continue
		}

		if s.rawBytes == nil || s.rawPos >= len(s.rawBytes) {
			if !s.loadNextPacket() {
				break
			}
			continue
		}

		if len(s.rawBytes)-s.rawPos < 4 {
			s.log().Warn("discarding incomplete PCM sample bytes",
				"remaining_bytes", len(s.rawBytes)-s.rawPos,
			)
			s.rawBytes = nil
			s.rawPos = 0
			continue
		}

		//nolint:gosec // PCM sample bit-pattern reinterpretation, value range bounded by S16LE audio format
		left := int16(binary.LittleEndian.Uint16(s.rawBytes[s.rawPos : s.rawPos+2]))
		//nolint:gosec // PCM sample bit-pattern reinterpretation, value range bounded by S16LE audio format
		right := int16(binary.LittleEndian.Uint16(s.rawBytes[s.rawPos+2 : s.rawPos+4]))
		samples[filled][0] = float64(left) / 32768.0
		samples[filled][1] = float64(right) / 32768.0
		s.rawPos += 4
		filled++
		if s.rawPos >= len(s.rawBytes) {
			s.rawBytes = nil
			s.rawPos = 0
		}
	}
	return filled, true
}

// loadNextPacket pops and validates the next packet. It returns false only
// when the jitter buffer has no packet available. Stale and malformed packets
// are discarded and the caller keeps pulling.
func (s *PCMStreamer) loadNextPacket() bool {
	pkt := s.jb.Pop()
	if pkt == nil {
		return false
	}

	if s.timeline == nil {
		s.timeline = domain.NewTimeline()
	}
	logger := s.logger
	if logger == nil {
		logger = slog.Default()
	}

	event := s.timeline.Observe(pkt)
	if event.Stale {
		logger.Warn("dropping stale or duplicate audio packet",
			"seq", pkt.Sequence,
			"expected_seq", event.ExpectedSequence,
			"duplicate", event.Duplicate,
			"timestamp_ns", pkt.Timestamp,
		)
		return true
	}
	if event.Reset {
		logger.Info("audio sequence timeline reset",
			"seq", pkt.Sequence,
			"timestamp_ns", pkt.Timestamp,
		)
	}
	if event.TimestampRegression {
		logger.Warn("audio timestamp moved backwards",
			"seq", pkt.Sequence,
			"previous_timestamp_ns", event.PreviousTimestamp,
			"timestamp_ns", pkt.Timestamp,
			"backward_delta_ns", event.PreviousTimestamp-pkt.Timestamp,
		)
	}
	if event.Gap > 0 {
		s.silencePairs += domain.SilenceSamplePairs(event.Gap)
		logger.Warn("audio sequence gap; inserting fixed-frame silence",
			"expected_seq", event.ExpectedSequence,
			"received_seq", pkt.Sequence,
			"missing_frames", event.Gap,
			"missing_ms", event.Gap*domain.FrameSizeMs,
			"timestamp_ns", pkt.Timestamp,
		)
	}
	s.rawBytes = pkt.Data
	s.rawPos = 0
	return true
}

func (s *PCMStreamer) log() *slog.Logger {
	if s.logger != nil {
		return s.logger
	}
	return slog.Default()
}

// Err returns the streamer's terminal error, if any.
func (s *PCMStreamer) Err() error { return nil }

func main() {
	port := flag.Int("port", 5004, "UDP port to listen on")
	bufferPackets := flag.Int("buf", 20, "Jitter buffer size (packets). 20 * 5ms = 100ms")
	token := flag.String("token", "", "Shared secret for HMAC-SHA256 packet authentication (optional)")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	var authKey []byte
	if *token != "" {
		authKey = []byte(*token)
		logger.Info("packet authentication enabled")
	}

	// Cancel the receive loop on SIGINT/SIGTERM.
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	// 1. Setup UDP
	addr, err := net.ResolveUDPAddr("udp", fmt.Sprintf(":%d", *port))
	if err != nil {
		logger.Error("resolve udp addr", "err", err)
		os.Exit(1)
	}
	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		logger.Error("listen udp", "err", err)
		os.Exit(1)
	}
	defer func() { _ = conn.Close() }()

	if err := conn.SetReadBuffer(1024 * 1024); err != nil {
		logger.Error("set read buffer", "err", err)
		os.Exit(1)
	}

	logger.Info("listening", "addr", addr.String())

	// 2. Setup Jitter Buffer
	jb := domain.NewBuffer(*bufferPackets)
	receiver := adaptudp.NewReceiver(conn, authKey)

	// 3. Receive Loop (Background) — exits when ctx is cancelled.
	var wg sync.WaitGroup
	wg.Add(1)
	go receiveLoop(ctx, &wg, logger, receiver, jb, conn)

	// 4. Setup Audio
	sr := beep.SampleRate(domain.SampleRate)
	if err := speaker.Init(sr, sr.N(time.Second/10)); err != nil {
		logger.Error("speaker init", "err", err)
		cancel()
		_ = conn.Close()
		wg.Wait()
		os.Exit(1)
	}

	streamer := NewPCMStreamer(jb, logger)
	speaker.Play(streamer)

	logger.Info("client started, playing raw PCM")

	// Block until ctx is cancelled (signal received), then drain receive loop.
	<-ctx.Done()
	logger.Info("shutting down")
	// Closing the conn unblocks any in-flight ReadFromUDP.
	_ = conn.Close()
	wg.Wait()
}

// receiveLoop reads packets, decodes them, and pushes onto the jitter buffer
// until ctx is cancelled or the connection is closed.
func receiveLoop(
	ctx context.Context,
	wg *sync.WaitGroup,
	logger *slog.Logger,
	receiver *adaptudp.Receiver,
	jb *domain.Buffer,
	conn *net.UDPConn,
) {
	defer wg.Done()
	mw := middleware.New("RX")
	for {
		if err := ctx.Err(); err != nil {
			return
		}
		// Honour ctx between blocking reads.
		_ = conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		data, raddr, err := receiver.Receive()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			var nerr net.Error
			if errors.As(err, &nerr) && nerr.Timeout() {
				continue
			}
			// Drop unauthenticated or malformed packets silently.
			continue
		}
		mw.Log(len(data), raddr)

		pkt, err := domain.Decode(data)
		if err != nil {
			logger.Warn("packet decode error", "err", err)
			continue
		}
		if len(pkt.Data)%domain.BytesPerStereoSample != 0 {
			logger.Warn("dropping misaligned PCM packet",
				"seq", pkt.Sequence,
				"payload_bytes", len(pkt.Data),
			)
			continue
		}
		jb.Push(pkt)
	}
}
