"""Sample the hybrid deadline scheduler without opening or promoting a stream.

python3 tools/stream_trace.py http://localhost:8090 INFOHASH --seconds 60 > trace.csv

Indices are zero based. A pending block outside the current plan may be a
late response after a seek. Parked data alone does not imply network traffic.
No addresses, filenames, hashes or stream session identifiers are exported.
"""
import argparse
import csv
import json
import re
import sys
import time
import urllib.request


def ranges(indices):
    spans = []
    for i in sorted(set(indices)):
        if spans and i == spans[-1][1] + 1:
            spans[-1][1] = i
        else:
            spans.append([i, i])
    return ' '.join(str(a) if a == b else f'{a}-{b}' for a, b in spans)


def sample(state):
    readers = state.get('Readers') or []
    active = [r for r in readers if r['Mode'] == 'active']
    plan = {int(i) for i, d in (state.get('Plan') or {}).items() if d['Priority']}
    pending = {int(i): n for i, n in (state.get('Pending') or {}).items() if n > 0}
    pieces = state.get('Pieces') or {}
    parked = sum(bool(p.get('Parked')) for p in pieces.values())
    outside = pending.keys() - plan
    windows = [(r['Start'], r['End']) for r in active]
    cancels = state.get('PeerCancels') or {}
    status = state.get('Torrent') or {}
    return {
        'epoch_ms': time.time_ns() // 1_000_000,
        'active': len(active),
        'heads': ranges(r['Reader'] for r in active),
        'other_heads': ranges(r['Reader'] for r in readers if r['Mode'] != 'active'),
        'max_wait_ms': max((r['WaitMS'] for r in active), default=0),
        'min_buffer_ms': min((r['BufferMS'] for r in active), default=''),
        'planned': ranges(plan),
        'pending': ranges(pending),
        'pending_blocks': sum(pending.values()),
        'unplanned_blocks': sum(pending[i] for i in outside),
        'unplanned': ranges(outside),
        'outside_active_windows': ranges(i for i in pending
                                         if not any(a <= i < b for a, b in windows)),
        'parked_pieces': parked,
        'partial_ssd_bytes': state.get('PartialSSD', 0),
        'connected': status.get('active_peers', 0),
        'useful_bytes': status.get('bytes_read_useful_data', 0),
        'retries': state.get('BlockRetries', 0),
        'http_cancelled': state.get('HTTPCancelled', 0),
        'http_sent_bytes': state.get('HTTPSentBytes', 0),
        'http_discarded_bytes': state.get('HTTPDiscardedBytes', 0),
        'peer_cancels': cancels.get('Requests', 0),
        'peer_duplicate_cancels': cancels.get('DuplicateRequests', 0),
        'late_blocks': cancels.get('LateBlocks', 0),
        'late_bytes': cancels.get('LateBytes', 0),
        'useful_late_bytes': cancels.get('UsefulLateBytes', 0),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('server')
    parser.add_argument('infohash')
    parser.add_argument('--seconds', type=int, default=30)
    args = parser.parse_args()
    if args.seconds <= 0 or not re.fullmatch('[a-fA-F0-9]{40}', args.infohash):
        parser.error('expected a 40-digit hex infohash and a positive duration')
    body = json.dumps({'action': 'peek', 'hash': args.infohash.lower()}).encode()
    req = urllib.request.Request(args.server.rstrip('/') + '/cache', body,
                                 {'Content-Type': 'application/json'})
    writer = csv.DictWriter(sys.stdout, fieldnames=sample({}).keys())
    writer.writeheader()
    end = time.monotonic() + args.seconds
    while time.monotonic() < end:
        with urllib.request.urlopen(req, timeout=5) as response:
            state = json.load(response)
        if state.get('Strategy') != 'deadline':
            raise SystemExit('No active deadline scheduler found')
        writer.writerow(sample(state))
        sys.stdout.flush()
        time.sleep(0.5)


if __name__ == '__main__':
    main()
