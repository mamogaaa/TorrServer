# Hybrid storage (MatriX.152)

Opt in with TS_HYBRID=1, TS_HOT and TS_COLD pointing at distinct, dedicated
directories. Place a file named .ts-volume containing ts-hybrid-v1 inside
the mounted cold directory. Without it the background writer pauses.
Enforce filesystem quotas independently. TS_HOT_MIB defaults to 7168 and
TS_COLD_MIB to 1003520. Leave headroom for metadata, in-flight pieces
and filesystem allocation. Keep the index on local storage.

Use the torrent details panel to change policy. Auto is the default for unconfigured entries. Stream only requests
what readers demand. Prefetch expands the playback reader window.
Auto also schedules the rest after playback. Pin starts immediately and
prevents automatic eviction. The two toggles are independent when unpinned.
Policies follow the info hash, independently of the media category.
A video whose torrent exceeds the 80% low watermark is stream-only.
Do not enable the separate legacy disk cache on the same paths.

GET /hybrid returns aggregate metrics and Items keyed by hash. POST /hybrid
accepts a complete policy for a saved torrent, for example
`{"Action":"set","Hash":"<40 lowercase hex digits>","Background":true,"Prefetch":true,"Pin":false}`.
The evict action drops cached content for an inactive, unpinned entry
without removing the catalog record. Both endpoints use the existing
authenticated API group. Protect the server at the network boundary.

Use &intent=probe on /stream technical reads. They share the piece store,
but do not update watch state, start completion, or count as viewers.
The bundled engine schedules managed readers directly. Background admission is limited
in whole pieces, so instantaneous throughput can exceed the long-term
target. Shared upload limits also respect the configured upload ceiling.
Reading cold data checks its torrent digest. A missing piece needs peers.

Build the bundled web assets with yarn and go run gen_web.go before
compiling server/cmd if changing the UI. The release includes generated
assets. Run go test -race ./hybrid from server and test the platform build.
To disable, unset TS_HYBRID and restart. Keep the hot index with the
corresponding cold directory across restarts.


## Streaming

Use `intent=playback&sid=<opaque-session>&bitrate_bps=<bits-per-second>`.
Reuse the session across requests. On a deliberate seek, use `intent=seek`
and increment `generation` if the player owns a monotonic sequence. Omit
generation for clients with independent concurrent ranges. Do not send
credentials in sid. Audio can share the viewer id. Probe, subtitle, preview
and background requests do not start Auto. An urgent keyframe lookup uses
`intent=lookup` and only asks for its current piece.

A confirmed reader gets a near window based on estimated consumption. Extra
lookahead needs spare delivery capacity and at least two seconds buffered.
Priorities 5 and 4 cover immediate demand and imminent deadlines, 3 is near
read-ahead, 2 is surplus read-ahead and 1 is background. The scheduler shares
urgent work across sessions at each peer. Different swarms still depend on
their own available peers. Verified blocks are shared. Unverified partial
pieces may move to unlinked SSD scratch with their bitmap kept in memory.
They do not survive restart. The cold reader verifies and queues up to two
asynchronous reads, including at most one for seeding. A stalled NFS write
can cause Online to go false if the drain heartbeat is older than 10 seconds.

Open `/#/torrent/<40-hex-infohash>` for Details, then open the full cache
map. Inspect reader intent, deadline slack, pending requests and recent
arrivals separately. Idle partial pieces do not indicate active requests.
POST `/cache` with `{"action":"peek","hash":"<infohash>"}` is passive.
Use `TS_STREAM_PLAN=shadow` for telemetry with the original reader or
`TS_STREAM_PLAN=legacy` to disable the new scheduling path at startup.

From server, run
`go test -tags=nosqlite -race -ldflags=-checklinkname=0 ./hybrid ./torr/... ./web/api github.com/anacrolix/torrent`.
For a rollback, stop new sessions, wait for readers to exit and replace the
binary with the previous hybrid image using the same index and volumes.
Check /echo, /hybrid and a known cached Range before reopening traffic.

## Testing a slow peer and large files

For managed responsive readers the client can ask a second peer for the
single block holding up a priority 5 read after 250 ms. This includes
time already spent in the peer queue. Overdue blocks get a 5 ms grace
period when the reader reaches them. The peer must have a
free request slot and the original request must still be outstanding. The
first valid response cancels the other request. The passive cache snapshot
reports these extra requests as `BlockRetries`. Other work keeps its normal
timeout. On timeout, recheck free slots even if the request queue is still
above the usual refill threshold.

The following integration checks use a disposable hybrid server on HTTP
port 80 with a fixed TCP peer port. Enable responsive mode and disable DHT,
PEX and extra trackers on the test server. Neither check requires an
external swarm. Run with Python 3.9+ with assertions enabled.

- `python3 tools/stream_stall.py QA_HOST 18871` simulates two peers with
  delayed blocks. Use `--baseline` on older versions to record the original
  retry delay. The new check also delays a probe and verifies the retry count.
  Add `--adjacent` to delay all four 16 KiB blocks in each read using four
  peers. The last block must recover before the normal one-second timeout.
- `python3 tools/stream_large.py TEMP_DIR --qa QA_HOST --port 18871` hashes a
  fully populated virtual file larger than 100 GiB, then serves ranges over
  BitTorrent. A one-second 4K video pattern and audio repeat under distinct
  timestamps. The test checks decoded frame counts and audio/video digests
  at the beginning, near the end, in the middle and at the beginning again.
  It needs FFmpeg with libx264 and curl. Use a fresh cache for each run.
  In a separate cold run, add `--fair` to replace decoding with two
  simultaneous reads at 21 and 78 GiB. This checks every delivered byte,
  caps the shared source at 3 MiB/s and verifies a 40–60% share over 30 s.

## Cold discovery with a full dial queue

In deadline mode, a stalled transport dial rechecks the torrent at the
configured minimum timeout (3 s by default), then once a second. It yields
its slot only when a stream lane exists, all per-torrent slots are occupied
and another peer is waiting. With four or more connections, an active reader
must also be blocked without a buffer for 750 ms below its target rate, or
for at least 2 s even if its previous rate was high. This catches choked
connections without shortening the timeout for a healthy stream. The client
still applies its ordinary connection limit and dial rate. Established
connections and handshakes keep their normal deadlines. A sparse swarm
without alternatives keeps the full transport timeout. The passive cache
snapshot includes `DialAttempts`, `DialQueue` and `DialRotations`.
`DialStarvedRotations` counts the subset triggered with at least four
connected peers and a blocked playback lane.

A dropped public swarm may leave up to six process-local endpoint fingerprints
ranked by useful bytes. A candidate must have sent at least 256 KiB, contributed
to a verified piece, had no failed piece and sent data within two minutes.
The next active stream may rank those same candidates earlier only after
normal rediscovery, within its own fair turn and first 64 attempts. No new
addresses are injected. The hints expire after 15 minutes and are bounded
to 64 swarms. Private and unknown metadata do not participate. `DialPreferred`
counts selected hints, including those already first in line. A new process
starts without history.

### Optional host free-space guard

For a thin-provisioned VM, set TS_HOST_GUARD=1 to require positive permission
from its storage host for background downloads. While the pool has headroom,
atomically renew an empty regular file named .ts-bg-ready in the cold volume
every 15 seconds. Keep clocks synchronized. If the lease expires after 45 seconds,
is absent, or the cold worker goes offline, queued background jobs stop. Playback,
verified writes to cold storage and saved policies remain available.
GET /hybrid exposes HostGuard and HostPaused. This does not impose disk limits
on foreground streams, temporary files written by players, or other services.
The default without the environment variable is unchanged.

While the guard pauses background work, verified playback pieces can bypass
the SSD payload files. The first 16 MiB of the torrent, its final piece, and
pieces over 32 MiB retain the normal SSD path. The cold writer groups up to
32 MiB per file sync. Pending data stays readable from the block until the
write commits. It is not crash-durable before sync and index persistence.
The existing cold-only location format is retained for downgrade compatibility.

At most 128 pieces and 128 MiB may be queued, including in-flight writes.
An unavailable volume, full queue, unsuccessful write, or queue delay over
three seconds sends new spills through the normal SSD path. An in-flight
batch keeps its buffers until I/O returns. No concurrent retry writes to the
same cold file. The 64 MiB verified read cache also serves recent direct writes.
GET /hybrid reports PressurePending (current bytes), PressureBytes (committed
bytes), PressureBatches (successful syncs) and PressureFallback (bytes routed
back to the SSD path). Cumulative counters reset when the process restarts.

### Request pipeline and bounded responses

A connection serving a stream estimates throughput only while it has
requests outstanding. Recent useful replies raise its allowed queue depth,
subject to the peer's advertised limit. A solitary peer can start with
up to 32 blocks, falling to eight for 2–3 peers, four for 4–8 peers and
two for larger swarms. During sparse playback the writer refills earlier
to hide a round trip. These are blocks within the existing piece plan.

A single explicit byte range caps speculative playback at its final piece.
The first and last pieces can extend past the requested bytes so they can be
verified. HTTP handling retains control over the actual response. Conditional
ranges, multipart requests, and reads outside a range hint use the normal
file boundary. A completed HTTP interval does not change Auto policy.

Use the isolated 100 GiB setup described above, with a cold cache before
each invocation. Run from the repository root with Python assertions on.

- `python3 tools/stream_pipeline.py TEMP_DIR --qa QA_HOST --latency 120 --rate 18`
  reads four aligned 24 MiB ranges at 0, 72, 17 and 93 GiB. It compares all
  bytes and reports response milestones and seed payload volume. It models
  request latency and link serialization separately. It does not model loss.
- `python3 tools/stream_large.py TEMP_DIR --qa QA_HOST --seconds 12 --latency 120 --rate 18`
  exercises the decoder on that same paced source. Use without latency to
  repeat the original LAN measurement.

## Cold requests and playback confirmation

The first byte has immediate scheduling priority. Auto and the viewed
marker require successful delivery of 512 KiB to the HTTP writer, or the
whole file for a shorter file. This is a consumption heuristic. A client
that inspects a large amount of media should send `intent=probe`, even
if it uses the same URL for ordinary playback.

A sequence of smaller single ranges can meet that threshold if each
starts exactly after the previous range and uses the same file, nonempty
`sid` and generation. At most 64 candidate spans are retained per torrent.
They expire after eight seconds without a matching range. Repeated reads
of the same header do not advance the count. Anonymous requests confirm
independently. A rejected request, multipart response or aborted write
before the threshold cannot register a view. Pin remains unconditional.
Changing policy during a tentative read does not by itself start Auto.

The global dial queue can retain 12 extra attempts after idle time. It
spends them only for a video awaiting its first data with fewer than four
connected peers, after selecting a swarm by the ordinary fair scheduler.
This credit is shared across all torrents. A new range does not reset
it. Continuous operation retains the existing ten attempts per second
and per-torrent connection limits. The cache snapshot field
`DialIdleCredits` counts credits spent since the torrent was opened.

On a fresh, isolated QA instance with background completion paused by
the host guard, run `python3 tools/stream_delivery.py --qa QA_HOST`.
It uses a private fixture, verifies a probe and a read through a short
last piece, disconnects the only source, and checks reuse, viewed status
and Auto through the HTTP API. The peer port defaults to 18871.

### Cold first requests and late sources (hybrid.31)

A managed responsive reader can start waiting before any peer has
unchoked us. If its first attempt to rescue a missing block finds no
outstanding request, it checks again after 250 ms. A new request gets
its own 250 ms grace period. For an overdue request with no eligible
alternate source the reader checks again after 100 ms. These checks do
not send data. Only an unchoked peer with the piece and a free request
slot can get the duplicate. Send interest first when the piece became
available after all its other blocks were assigned.

Only the exact priority-5 block holding up the read is eligible. A
second outstanding copy, demotion, received data, cancellation or
completion stops the rescue. The ordinary duplicate timeout still
applies to probes and distant pieces. BlockRetries counts actual
accelerated requests.

To reproduce, use the generated private fixture on an isolated QA
instance with discovery disabled, a paused background queue and an empty
fixture cache. Run the following in the repository root:

    python3 tools/stream_late_peer.py movie20 --qa QA_HOST

Add --baseline for hybrid.30. The harness delays piece availability on
both peers independently. The first source withholds a single 16 KiB
block. The second advertises the same piece after a controlled delay.
Each of four seeks must recover the exact byte range with one accelerated
request. The final probe must wait for the ordinary duplicate timeout.
Evict the private fixture between runs.

## Short HTTP ranges and disconnects (hybrid.33)

Use `contiguous=1` on a single bounded playback GET with a SID only after
observing adjacent requests. The scheduler may read ahead across that
range by up to three seconds, capped at 32 MiB and the reader's share.
The HTTP response still stops at the requested byte. Completion or
disconnect drops the window. Conditional, multipart and preview requests
cannot enable this hint. The Jellyfin 1.3.10.0 plugin distinguishes a
TomoTV sequence from a burst of open-ended Lavf image reads.

A cancelled request drops its own demand even while its writer is blocked.
Peer CANCELs are queued only for obsolete blocks or duplicate requests.
The full map shows read events and cumulative HTTP and peer counters.
HTTPSentBytes measures data accepted by the HTTP writer. A proxy may have
buffered it. PeerCancels.Bytes is the size of requests cancelled on the
wire, not bandwidth saved. UsefulLateBytes counts missing blocks accepted
for storage before final piece verification. Late attribution covers at
most 2048 cancellations per peer for 30 seconds. When the same block is
requested again from the same peer, the first reply satisfies live demand.

Run `python3 tools/stream_cancel.py --help` for the isolated peer fixture.
Test on a dedicated QA instance without any production viewers.

### Avoid duplicate transfers between adjacent responses (hybrid.34)

After a complete, confirmed contiguous HTTP response, drop scheduling
priority immediately. For up to 120 ms the engine may retain requests
already issued for that response's window. No new request is sent on
its behalf. A new urgent head reconciles the queues immediately.
Unfinished, failed and cancelled responses do not get this interval.

Compare builds on the same freshly evicted private fixture with
`python3 tools/stream_pipeline.py DIR --qa QA_HOST --adjacent`.
The paced seed sends even replies that cross a CANCEL. It models a
worst case for duplicate traffic. See STREAM-BACKLOG.md for limits.

### MatriX.152-hybrid.35

For an unambiguous jump send `intent=seek`. On an open-ended playback
GET, Jellyfin can add `focus=lookup` or `focus=preview` when the reader
could be sampling a frame. These are provisional priorities. A sustained
response becomes playback after 4 MiB of confirmed HTTP writes. Explicit
preview and probe requests do not promote. Inspect `promoted` in the
cache event list. A client disconnect removes its demand. A second reader
of the same block keeps its request.

The first sustained MKV read examines up to 64 KiB of the existing prefix.
When prefetch is enabled, direct SeekHead pointers can warm a Cues piece
and a Tags piece, in that order. One low-priority piece is active at a
time for at most eight seconds total. The planner skips duplicates, drops
the job on cancellation, and leaves original Range offsets unchanged.
Look for `mkv-index`, `mkv ready`, `mkv timeout` or `mkv cancelled`.
