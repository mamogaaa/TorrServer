# Playback backlog

## Open · Account for cancelled HTTP reads and late peer data

A player may open a byte range, consume only its prefix and cancel it on
seek or after extracting a frame. An advertised response length says
nothing about how many bytes the player actually needed.

- [ ] Distinguish cancellation by the client, cancellation by a proxy,
  superseded generations, deadlines and normal completion. Record unknown
  causes explicitly. Correlate anonymized request, group and generation
  IDs across Jellyfin and TorrServer without logging URLs or access tokens.
- [ ] Compare requested bytes, bytes actually written to the client and
  bytes fetched from peers. Do not feed abandoned offsets or speculative
  bytes into the rate estimate for the current viewer.
- [ ] Measure time from disconnect to dropping demand and sending peer
  cancellations. Withdraw the old window within one scheduler cycle.
  Keep a block if another reader still needs it. Keep reusable verified
  pieces and the bitmap of partial data under the existing cache limits.
- [ ] Expose in-flight blocks at cancellation, bytes arriving afterwards,
  duplicate bytes and later cache reuse separately in telemetry and the
  full piece map. Late arrivals can still be useful.
- [ ] Replay TomoTV bounded 2 MiB reads, open-ended frame scans, a rapid
  seek during a blocked read, a disconnect during transfer and two readers
  sharing one block. Compare time to the next frame, stalls and wasted
  traffic with a cold cache and with a repeated seek into cached data.

## Implemented in hybrid.33 with Jellyfin plugin 1.3.10.0

- [x] Release demand on context cancellation while waiting for a read or
  write. Send CANCEL when the last demand disappears. Keep shared demand.
- [x] Separate HTTP completion, cancellation, timeout, read and write errors,
  writer bytes and discarded bytes from peer cancellation and late arrivals.
- [x] Exercise disconnect before data and after a prefix, a surviving reader
  and a return to the cached range with a controlled BitTorrent peer.
- [x] Classify adjacent direct ranges and detect Lavf scans.
  Drop queued previews when their Jellyfin request is aborted.

The open items above include end-device attribution beyond a proxy and
proving subsequent reuse per cancelled block. Neither the HTTP writer nor
the peer protocol supplies that attribution directly.

## hybrid.35 and Jellyfin 1.3.12.0

- [x] Replace heuristic scan rejection with provisional single-piece
  priority. Promote sustained reads on delivered bytes. Preserve explicit
  seek hints and the priority of independent clients.
- [x] Stop MKV metadata warmup on abort. Read piece runs and plan state
  under the same lock when exposing cancellation state.
