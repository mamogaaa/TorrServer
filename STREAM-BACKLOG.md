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
