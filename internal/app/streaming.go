// Package app holds the application services for soundbyte.
package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"time"

	"soundbyte/internal/domain"
	"soundbyte/internal/ports/inbound"
	"soundbyte/internal/ports/outbound"
)

const (
	// defaultMaxSendAttempts includes the initial send and one timeout retry.
	defaultMaxSendAttempts = 2
	// defaultSendRetryDelay separates the two attempts without consuming a frame budget.
	defaultSendRetryDelay = 2 * time.Millisecond
)

// Option configures a streamingService.
type Option func(*streamingService)

// streamingService implements inbound.StreamingService.
type streamingService struct {
	source outbound.PCMSource
	sender outbound.PacketSender

	logger          *slog.Logger
	maxSendAttempts int
	sendRetryDelay  time.Duration
	now             func() time.Time
	lastTimestamp   uint64
}

var _ inbound.StreamingService = (*streamingService)(nil)

// WithLogger sets the logger used for send failures and retry events.
func WithLogger(logger *slog.Logger) Option {
	return func(s *streamingService) {
		if logger != nil {
			s.logger = logger
		}
	}
}

// WithSendRetryPolicy sets the maximum number of send attempts and the delay
// between retryable attempts. A zero delay retries immediately.
func WithSendRetryPolicy(maxAttempts int, delay time.Duration) Option {
	return func(s *streamingService) {
		if maxAttempts > 0 {
			s.maxSendAttempts = maxAttempts
		}
		if delay >= 0 {
			s.sendRetryDelay = delay
		}
	}
}

// WithClock replaces the wall clock used for packet timestamps.
func WithClock(now func() time.Time) Option {
	return func(s *streamingService) {
		if now != nil {
			s.now = now
		}
	}
}

// NewStreamingService creates a StreamingService that reads PCM from source
// and sends encoded packets via sender.
func NewStreamingService(source outbound.PCMSource, sender outbound.PacketSender, opts ...Option) inbound.StreamingService {
	service := &streamingService{
		source:          source,
		sender:          sender,
		logger:          slog.Default(),
		maxSendAttempts: defaultMaxSendAttempts,
		sendRetryDelay:  defaultSendRetryDelay,
		now:             time.Now,
	}
	for _, opt := range opts {
		opt(service)
	}
	if service.logger == nil {
		service.logger = slog.Default()
	}
	if service.maxSendAttempts < 1 {
		service.maxSendAttempts = 1
	}
	if service.now == nil {
		service.now = time.Now
	}
	return service
}

// Stream reads PCM frames and sends encoded packets until EOF or ctx is done.
func (s *streamingService) Stream(ctx context.Context) error {
	pcm := make([]byte, domain.FrameSizeBytes)
	seq := uint32(0)

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		if err := s.source.ReadFrame(pcm); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("reading PCM: %w", err)
		}

		payload := make([]byte, len(pcm))
		copy(payload, pcm)

		pkt := &domain.Packet{
			Sequence:  seq,
			Timestamp: s.nextTimestamp(),
			Data:      payload,
		}
		seq++

		encoded, err := pkt.Encode()
		if err != nil {
			return fmt.Errorf("encoding packet seq=%d: %w", pkt.Sequence, err)
		}

		attempts, sendErr := s.sendPacket(ctx, pkt.Sequence, encoded)
		if sendErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			s.logger.Warn("packet send failed; explicitly skipping frame",
				"seq", pkt.Sequence,
				"timestamp_ns", pkt.Timestamp,
				"attempts", attempts,
				"max_attempts", s.maxSendAttempts,
				"err", sendErr,
			)
			continue
		}
		if attempts > 1 {
			s.logger.Info("packet send retry succeeded",
				"seq", pkt.Sequence,
				"attempts", attempts,
			)
		}
	}
}

// sendPacket sends one immutable encoded packet, retrying only timeout-class
// failures. The same bytes are retried so sequence and timestamp stay bound
// to one frame. Cancellation interrupts the retry wait immediately.
func (s *streamingService) sendPacket(ctx context.Context, seq uint32, encoded []byte) (int, error) {
	var err error
	for attempt := 1; attempt <= s.maxSendAttempts; attempt++ {
		if err = ctx.Err(); err != nil {
			return attempt - 1, err
		}

		if _, err = s.sender.Send(encoded); err == nil {
			return attempt, nil
		}

		if !isRetryableSendError(err) || attempt == s.maxSendAttempts {
			return attempt, err
		}

		s.logger.Warn("packet send attempt failed; retrying",
			"seq", seq,
			"attempt", attempt,
			"max_attempts", s.maxSendAttempts,
			"retry_delay", s.sendRetryDelay,
			"err", err,
		)

		if s.sendRetryDelay <= 0 {
			continue
		}

		timer := time.NewTimer(s.sendRetryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return attempt, ctx.Err()
		case <-timer.C:
		}
	}
	return s.maxSendAttempts, err
}

func (s *streamingService) nextTimestamp() uint64 {
	timestamp := uint64(s.now().UnixNano())
	if timestamp <= s.lastTimestamp {
		// Keep the header timestamp strictly aligned with monotonic sequence
		// order even if the wall clock steps backwards.
		timestamp = s.lastTimestamp + 1
	}
	s.lastTimestamp = timestamp
	return timestamp
}

func isRetryableSendError(err error) bool {
	if errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var timeoutError interface{ Timeout() bool }
	return errors.As(err, &timeoutError) && timeoutError.Timeout()
}
