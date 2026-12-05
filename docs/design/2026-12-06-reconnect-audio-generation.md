---
title: Client reconnect audio generations
status: Implemented
created: 2026-12-06
updated: 2026-12-06
updated_by: codex
tags: [design, client, reconnect, jitter-buffer, protocol-compatibility]
---

# Client reconnect audio generations

## Problem

When the broadcaster briefly disconnects and reconnects, the client can still
hold packets from the previous connection in its jitter buffer. A sequence
restart is especially ambiguous because the new server begins at `Sequence=0`
while the old stream may be at a much larger sequence. The old backlog and the
partial packet inside `PCMStreamer` can therefore be rendered before the new
audio, producing a replay of the previous connection's tail.

The required behavior is a strict epoch boundary:

- a reconnect must not consume packets left over from the old connection;
- packets from the new connection continue forward immediately;
- first startup and uninterrupted single-connection playback keep their
  existing ordering and buffering behavior;
- the existing 12-byte wire format remains compatible.

## Decision

Introduce a client-local `domain.Generation` epoch and a
`domain.GenerationDetector` in the core domain. The detector observes each
decoded packet together with its UDP source address and arrival time. It starts
a new generation on any of these strong boundary signals:

1. the sender `IP:port` endpoint changes (typical for a restarted UDP sender);
2. the sequence number regresses by more than the 64-packet reorder window,
   which covers a server restart and the uint32 sequence wrap;
3. no packet arrives for at least `DefaultReconnectIdle` (750 ms), covering a
   stalled upstream/network session whose sequence counter continues.

When a boundary is detected, `receiveLoop` calls `Buffer.ResetGeneration`, which
clears the ordered packet queue and advances the buffer generation. The
generation-aware `PCMStreamer` checks `Buffer.Generation` at the start of each
pull and after popping a packet; when the generation changed, it discards its
partially decoded old packet and adopts the new generation. It also exposes
`ResetGeneration` for explicit playback-lifecycle control and tests. The
triggering packet is then inserted into the new generation.

During a buffer underrun or the initial accumulation period, `PCMStreamer` now
fills the requested samples with silence and returns the full request count.
This keeps beep's mixer attached to the streamer instead of treating a short
read as stream end and removing the only player. The missing audio is silence;
the jitter buffer's existing `minCount` start threshold is unchanged.

## Alternatives considered

- **Add a session/generation field to the wire header.** This gives an explicit
  boundary and is the direction in the draft HMAC replay-protection plan, but it
  changes the stable 12-byte header and requires coordinated sender/receiver
  migration. It is unnecessary for this playback-only fix.
- **Only clear the buffer on sequence reset.** This misses reconnects where the
  sender process or sequence counter survives an upstream/network gap and does
  not clear the streamer's partial packet.
- **Recreate the beep player for every boundary.** That would require broader
  playback lifecycle changes and still cannot recall samples already handed to
  the OS audio queue. Clearing the jitter queue and streamer state removes the
  seconds-scale stale backlog at the source; the small driver/player queues are
  bounded by the existing ~100 ms audio buffers.

## Verification

- Domain tests cover first stream, sequence reset, reorder-window tolerance,
  source change, idle gap, disabled idle detection, explicit boundaries, and
  concurrent reset/push/pop under `-race`.
- Client tests cover discarding a partial old packet, detecting a buffer
  generation change, silent full reads while retaining the streamer in a beep
  mixer, and a real loopback UDP `receiveLoop` transition from high old
  sequences to reset sequences `0..2`.
- `go test -race ./...` and `make build` pass.

The generation rule is intentionally conservative for continuous traffic: small
reordering within the sequence window does not reset a generation, and packets
arriving every 5 ms do not approach the idle threshold.
