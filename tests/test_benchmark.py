import asyncio
import importlib.util
from pathlib import Path

import httpx
import pytest

spec = importlib.util.spec_from_file_location('gateway_benchmark', Path(__file__).parents[1] / 'scripts' / 'benchmark.py')
benchmark = importlib.util.module_from_spec(spec)
spec.loader.exec_module(benchmark)


def test_latency_stats_nearest_rank_and_empty():
    assert benchmark.latency_stats([])['p99_ms'] is None
    stats = benchmark.latency_stats(list(range(1,101)))
    assert stats == {'count':100,'average_ms':50.5,'p95_ms':95,'p99_ms':99}


def test_bounded_workers_and_separate_outcomes():
    async def run():
        active = 0
        peak = 0
        seen = 0
        async def handler(request):
            nonlocal active, peak, seen
            index = seen
            seen += 1
            active += 1
            peak = max(peak, active)
            await asyncio.sleep(.01)
            active -= 1
            if index == 0: return httpx.Response(200,headers={'X-Provider':'A'})
            if index == 1: return httpx.Response(429,json={'provider':'B'})
            if index == 2: return httpx.Response(503,headers={'X-Provider':'C'})
            if index == 3: raise httpx.ReadTimeout('slow',request=request)
            if index == 4: return httpx.Response(400,json={'error':'bad'})
            return httpx.Response(200,headers={'X-Provider':'B'})
        args = benchmark.parse_args(['--duration','2','--concurrency','2','--max-requests','6','--rate','0'])
        report = await benchmark.benchmark(args,transport=httpx.MockTransport(handler))
        assert peak == 2
        assert seen == report['requests_completed'] == 6
        assert report['stop_reason'] == 'max_requests'
        assert report['http_status_counts'] == {'200':2,'429':1,'503':1,'400':1}
        assert report['client_error_counts'] == {'ReadTimeout':1}
        assert report['latency_by_outcome']['success']['count'] == 2
        for group in ('gateway_rejections','upstream_errors','gateway_other_errors','client_errors'):
            assert report['latency_by_outcome'][group]['count'] == 1
        assert report['non_success_rate'] == .6667
    asyncio.run(run())


def test_requests_drain_after_duration():
    async def handler(request):
        await asyncio.sleep(.05)
        return httpx.Response(200,headers={'X-Provider':'A'})
    async def run():
        args=benchmark.parse_args(['--duration','.01','--concurrency','1','--rate','0'])
        result=await benchmark.benchmark(args,transport=httpx.MockTransport(handler))
        assert result['requests_started'] == result['requests_completed'] == 1
        assert result['elapsed_seconds_including_drain'] >= .05
        assert result['stop_reason']=='duration'
    asyncio.run(run())


def test_launch_rate_cap():
    async def run():
        launches=[]
        async def handler(request):
            import time
            launches.append(time.perf_counter())
            return httpx.Response(200)
        args=benchmark.parse_args(['--duration','2','--concurrency','3','--rate','20','--max-requests','4'])
        await benchmark.benchmark(args,transport=httpx.MockTransport(handler))
        assert len(launches)==4
        assert launches[-1]-launches[0] >= .13
    asyncio.run(run())


@pytest.mark.parametrize('arguments', [ ['--concurrency','0'],['--duration','nan'],
    ['--rate','-1'],['--payload','[]'],['--payload','{'],['--timeout','0'] ])
def test_invalid_arguments_rejected(arguments):
    with pytest.raises(SystemExit): benchmark.parse_args(arguments)
