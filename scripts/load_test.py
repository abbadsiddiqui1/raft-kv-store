#!/usr/bin/env python3
"""
Load test for raft-kv-store: measures throughput and latency percentiles
for writes (through the leader, going through full Raft consensus) and
reads (served locally by whichever node you hit, no consensus involved).

No external dependencies — uses only the Python standard library so this
runs anywhere with python3, no pip install needed.

Usage:
    python3 scripts/load_test.py --leader localhost:8091 --follower localhost:8090
"""
import argparse
import json
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed


def timed_request(method, url, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                  headers={"Content-Type": "application/json"} if body else {})
    start = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            resp.read()
            ok = 200 <= resp.status < 300
    except urllib.error.HTTPError as e:
        e.read()
        ok = False
    except Exception:
        ok = False
    elapsed_ms = (time.perf_counter() - start) * 1000
    return elapsed_ms, ok


def percentile(sorted_values, p):
    if not sorted_values:
        return float("nan")
    k = (len(sorted_values) - 1) * (p / 100)
    f, c = int(k), min(int(k) + 1, len(sorted_values) - 1)
    if f == c:
        return sorted_values[f]
    return sorted_values[f] + (sorted_values[c] - sorted_values[f]) * (k - f)


def run(name, concurrency, total, make_request):
    latencies = []
    failures = 0
    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        futures = [pool.submit(make_request, i) for i in range(total)]
        for f in as_completed(futures):
            ms, ok = f.result()
            latencies.append(ms)
            if not ok:
                failures += 1
    wall_seconds = time.perf_counter() - start
    latencies.sort()

    print(f"\n=== {name} ===")
    print(f"  requests:        {total} ({concurrency} concurrent workers)")
    print(f"  failures:        {failures}")
    print(f"  wall time:       {wall_seconds:.2f}s")
    print(f"  throughput:      {total / wall_seconds:.1f} ops/sec")
    print(f"  latency p50:     {percentile(latencies, 50):.2f} ms")
    print(f"  latency p95:     {percentile(latencies, 95):.2f} ms")
    print(f"  latency p99:     {percentile(latencies, 99):.2f} ms")
    print(f"  latency max:     {latencies[-1]:.2f} ms")
    return {
        "name": name, "requests": total, "concurrency": concurrency, "failures": failures,
        "wall_seconds": wall_seconds, "throughput_ops_sec": total / wall_seconds,
        "p50_ms": percentile(latencies, 50), "p95_ms": percentile(latencies, 95),
        "p99_ms": percentile(latencies, 99), "max_ms": latencies[-1],
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--leader", required=True, help="host:port of the current Raft leader")
    parser.add_argument("--follower", help="host:port of a follower, for read comparison")
    parser.add_argument("--writes", type=int, default=200)
    parser.add_argument("--reads", type=int, default=1000)
    parser.add_argument("--concurrency", type=int, default=10)
    args = parser.parse_args()

    results = []

    # Writes: every one goes through full Raft consensus (append to leader's
    # log, replicate to followers, wait for majority commit) before this
    # script's request even returns.
    results.append(run(
        "WRITE (through leader, full Raft consensus)",
        args.concurrency, args.writes,
        lambda i: timed_request("PUT", f"http://{args.leader}/kv/loadtest-{i}", {"value": f"v{i}"}),
    ))

    # Reads: served directly from the leader's local in-memory map, no
    # consensus round-trip at all — expect these to be dramatically faster
    # and higher-throughput than writes, which is the whole point of
    # measuring both rather than just one.
    results.append(run(
        "READ (from leader, local map lookup)",
        args.concurrency, args.reads,
        lambda i: timed_request("GET", f"http://{args.leader}/kv/loadtest-{i % args.writes}"),
    ))

    if args.follower:
        results.append(run(
            "READ (from a follower, local map lookup)",
            args.concurrency, args.reads,
            lambda i: timed_request("GET", f"http://{args.follower}/kv/loadtest-{i % args.writes}"),
        ))

    print("\n=== Summary (also see LOAD_TEST.md) ===")
    for r in results:
        print(f"  {r['name']}: {r['throughput_ops_sec']:.1f} ops/sec, p50={r['p50_ms']:.2f}ms, p99={r['p99_ms']:.2f}ms")


if __name__ == "__main__":
    main()
