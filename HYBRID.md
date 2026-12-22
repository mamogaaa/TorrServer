# Hybrid storage (MatriX.152)

Opt in with TS_HYBRID=1, TS_HOT and TS_COLD pointing at distinct, dedicated
directories. Place a file named .ts-volume containing ts-hybrid-v1 inside
the mounted cold directory. Without it the background writer pauses.
Enforce filesystem quotas independently. TS_HOT_MIB defaults to 7168 and
TS_COLD_MIB to 1003520. Leave headroom for metadata, in-flight pieces
and filesystem allocation. Keep the index on local storage.

Use the torrent details panel to change policy. Stream is the safe default
for unconfigured entries. Prefetch expands the playback reader window.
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
The native engine handles reader priority. Background admission is limited
in whole pieces, so instantaneous throughput can exceed the long-term
target. Shared upload limits also respect the configured upload ceiling.
Reading cold data checks its torrent digest. A missing piece needs peers.

Build the bundled web assets with yarn and go run gen_web.go before
compiling server/cmd if changing the UI. The release includes generated
assets. Run go test -race ./hybrid from server and test the platform build.
To disable, unset TS_HYBRID and restart. Keep the hot index with the
corresponding cold directory across restarts.
