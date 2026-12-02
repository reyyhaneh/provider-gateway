#!/usr/bin/env python3
"""Bounded, closed-loop gateway benchmark; no retries or background load."""
import argparse
import asyncio
import json
import math
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import httpx


def latency_stats(values):
    ordered = sorted(values)
    if not ordered:
        return {'count': 0, 'average_ms': None, 'p95_ms': None, 'p99_ms': None}
    def percentile(p):
        return round(ordered[max(0, math.ceil(len(ordered) * p) - 1)], 3)
    return {'count': len(ordered), 'average_ms': round(sum(ordered)/len(ordered), 3),
            'p95_ms': percentile(.95), 'p99_ms': percentile(.99)}


def response_group(response):
    if 200 <= response.status_code < 300:
        return 'success'
    # The gateway adds X-Provider when forwarding an upstream response.
    if response.headers.get('X-Provider'):
        return 'upstream_errors'
    if response.status_code in (429, 503):
        return 'gateway_rejections'
    return 'gateway_other_errors'


async def benchmark(args, *, transport=None):
    started_at = datetime.now(timezone.utc).isoformat()
    started = time.perf_counter()
    deadline = started + args.duration
    next_start = started
    statuses = Counter()
    providers = Counter()
    errors = Counter()
    groups = {name: [] for name in (
        'success', 'gateway_rejections', 'upstream_errors', 'gateway_other_errors', 'client_errors')}
    all_latencies = []
    provider_latencies = {}
    launched = 0

    async def pace():
        nonlocal next_start
        # No await while reserving a launch time; at most concurrency workers
        # exist. Missed schedule slots are skipped rather than caught up in bursts.
        now = time.perf_counter()
        launch_at = max(now, next_start)
        if launch_at >= deadline:
            return False
        if args.rate:
            next_start = launch_at + 1 / args.rate
        if launch_at > now:
            await asyncio.sleep(launch_at - now)
        return time.perf_counter() < deadline

    async with httpx.AsyncClient(
        timeout=args.timeout,
        limits=httpx.Limits(max_connections=args.concurrency,
                           max_keepalive_connections=args.concurrency),
        trust_env=False,
        transport=transport,
    ) as client:
        async def worker():
            nonlocal launched
            while launched < args.max_requests and await pace():
                if launched >= args.max_requests:
                    return
                launched += 1
                request_started = time.perf_counter()
                try:
                    response = await client.post(args.url, json=args.payload)
                except httpx.RequestError as exc:
                    elapsed = (time.perf_counter() - request_started) * 1000
                    errors[type(exc).__name__] += 1
                    groups['client_errors'].append(elapsed)
                else:
                    elapsed = (time.perf_counter() - request_started) * 1000
                    statuses[str(response.status_code)] += 1
                    group = response_group(response)
                    groups[group].append(elapsed)
                    provider = response.headers.get('X-Provider', '').upper()
                    if provider not in ('A', 'B', 'C'):
                        try:
                            body = response.json()
                            provider = str(body.get('provider', '')).upper() if isinstance(body, dict) else ''
                        except ValueError:
                            provider = ''
                    provider = provider if provider in ('A', 'B', 'C') else 'unknown'
                    providers[provider] += 1
                    provider_latencies.setdefault(provider, []).append(elapsed)
                all_latencies.append(elapsed)

        await asyncio.gather(*(worker() for _ in range(args.concurrency)))

    wall = time.perf_counter() - started
    successes = len(groups['success'])
    return {
        'started_at_utc': started_at,
        'configuration': {'url': args.url, 'concurrency': args.concurrency,
                          'duration_seconds': args.duration, 'rate_cap_rps': args.rate or None,
                          'timeout_seconds': args.timeout, 'max_requests': args.max_requests},
        'elapsed_seconds_including_drain': round(wall, 3),
        'stop_reason': 'max_requests' if launched >= args.max_requests else 'duration',
        'requests_started': launched, 'requests_completed': len(all_latencies),
        'throughput_rps': round(len(all_latencies)/wall, 3),
        'successful_rps': round(successes/wall, 3),
        'non_success_rate': round((len(all_latencies)-successes)/len(all_latencies), 4) if all_latencies else None,
        'http_status_counts': dict(statuses), 'provider_counts': dict(providers),
        'client_error_counts': dict(errors),
        'latency_all': latency_stats(all_latencies),
        'latency_by_outcome': {name: latency_stats(values) for name, values in groups.items()},
        'latency_by_provider': {name: latency_stats(values) for name, values in provider_latencies.items()},
        'notes': ['Nearest-rank percentiles; small samples give unstable P95/P99.',
                  'Requests stop launching at duration; in-flight requests finish before results are written.',
                  'Closed-loop concurrency and a launch-rate cap; no retries. Not an open-loop capacity test.',
                  'Provider classification uses gateway X-Provider; missing provider information is unknown.',
                  'Latency by provider/all includes failures; use outcome success for successful-request latency.'],
    }


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--url', default='http://127.0.0.1:8000/api/v1/process/')
    parser.add_argument('--concurrency', type=int, default=1)
    parser.add_argument('--duration', type=float, default=60)
    parser.add_argument('--rate', type=float, default=5, help='Total launch-rate cap in RPS; 0 disables pacing (default: 5)')
    parser.add_argument('--timeout', type=float, default=20)
    parser.add_argument('--max-requests', type=int, default=10000)
    parser.add_argument('--payload', default='{"message":"benchmark"}', help='JSON object; not saved in report')
    parser.add_argument('--output', type=Path, help='JSON report path; default: timestamped file in benchmark-results/')
    args = parser.parse_args(argv)
    if args.concurrency < 1 or args.duration <= 0 or args.timeout <= 0 or args.max_requests < 1:
        parser.error('concurrency, duration, timeout and max-requests must be positive')
    if not all(math.isfinite(n) for n in (args.duration, args.timeout, args.rate)) or args.rate < 0:
        parser.error('duration, timeout and rate must be finite; rate must be non-negative')
    try:
        args.payload = json.loads(args.payload)
    except ValueError:
        parser.error('payload must be valid JSON')
    if not isinstance(args.payload, dict):
        parser.error('payload must be a JSON object')
    if args.output is None:
        stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
        args.output = Path('benchmark-results') / f'{stamp}-c{args.concurrency}.json'
    return args


def main():
    args = parse_args()
    try:
        result = asyncio.run(benchmark(args))
    except KeyboardInterrupt:
        raise SystemExit('Interrupted; no partial report written.')
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2) + '\n')
    print(json.dumps(result, indent=2))
    print(f'\nSaved: {args.output}')


if __name__ == '__main__':
    main()
