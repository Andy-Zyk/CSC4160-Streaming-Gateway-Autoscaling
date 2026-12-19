"""HTTP/SSE gateway and configurable upstream for controlled experiments."""

import argparse
import asyncio
import json
import math
import signal
import sys
from collections import deque
from statistics import median
import time
from pathlib import Path

from aiohttp import ClientError, ClientSession, ClientTimeout, TCPConnector, web

if __package__:
    from .chat_stream import ChatStream
    from .synthetic import SyntheticStream
else:
    from chat_stream import ChatStream
    from synthetic import SyntheticStream

if sys.platform == 'win32':
    import psutil

    def peak_rss_kib():
        return psutil.Process().memory_info().peak_wset // 1024
else:
    import resource

    def peak_rss_kib():
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return peak // 1024 if sys.platform == 'darwin' else peak


def emit(records, path, row, handle=None):
    if records is not None:
        records.append(row)
    if handle is not None or path:
        line = json.dumps(row) + '\n'
        if handle is not None:
            handle.write(line)
            handle.flush()
        else:
            with Path(path).open('a', encoding='utf-8') as output:
                output.write(line)


def attach_log(app, path):
    """Open a JSONL log once per server lifecycle instead of per request."""
    holder = [None]
    if path:
        async def log_ctx(app):
            with Path(path).open('a', encoding='utf-8') as handle:
                holder[0] = handle
                try:
                    yield
                finally:
                    holder[0] = None

        app.cleanup_ctx.append(log_ctx)
    return holder


def make_upstream(capacity=64, first_delay=.04, gap=.04, records=None, log=None):
    available = asyncio.Condition()
    profiles = {'healthy': (64, .04, .04), 'limited': (4, .24, .05),
                'decode': (64, .04, .18), 'throttle': (4, .04, .04)}
    profiles.update({f'slots-{n}': (n, .04, .04) for n in (2, 4, 8, 16, 64)})
    profiles.update({'partial': (64, .18, .04), 'capped': (4, .18, .04),
                     'unavailable': (4, .04, .04)})
    profile = 'initial'

    async def configure(request):
        nonlocal first_delay, gap, profile
        name = request.match_info['name']
        if name not in profiles:
            raise web.HTTPBadRequest(text='Unknown workload profile')
        async with available:
            profile = name
            state['capacity'], first_delay, gap = profiles[name]
            available.notify_all()
        return web.json_response(state)
    state = {'active': 0, 'outstanding': 0, 'capacity': capacity}
    app = web.Application()
    log_handle = attach_log(app, log)

    async def stream(request):
        arrival = time.perf_counter()
        row = {'rid': request.query.get('rid', ''), 'outcome': 'cancelled'}
        state['outstanding'] += 1
        acquired = False
        try:
            async with available:
                if profile == 'unavailable':
                    row['outcome'] = 'unavailable'
                    return web.Response(status=503)
                if profile == 'throttle' and state['active'] >= state['capacity']:
                    row['outcome'] = 'throttled'
                    return web.Response(status=429)
                await available.wait_for(lambda: state['active'] < state['capacity'])
                state['active'] += 1
                acquired = True
                delay, interval = first_delay, gap
            dispatch = time.perf_counter()
            row['queue_s'] = dispatch - arrival
            await asyncio.sleep(delay)
            response = web.StreamResponse(headers={'Content-Type': 'text/event-stream'})
            await response.prepare(request)
            for index in range(5):
                if index:
                    await asyncio.sleep(interval)
                await response.write(('data: ' + json.dumps({'index': index}) + '\n\n').encode())
            await response.write(b'event: done\ndata: {}\n\n')
            await response.write_eof()
            row['outcome'] = 'success'
            return response
        finally:
            if acquired:
                async with available:
                    state['active'] -= 1
                    available.notify(1)
            state['outstanding'] -= 1
            row['total_s'] = time.perf_counter() - arrival
            emit(records, log, row, log_handle[0])

    async def metrics(request):
        return web.json_response(state)

    app.router.add_post('/profile/{name}', configure)
    app.router.add_get('/stream', stream)
    app.router.add_get('/metrics', metrics)
    return app


def make_gateway(upstream, active_limit=4, queue_limit=64, records=None, log=None, *, model=None):
    slots = asyncio.Semaphore(active_limit)
    state = {'active': 0, 'outstanding': 0, 'active_limit': active_limit,
             'queue_limit': queue_limit}
    app = web.Application()
    session = None
    recent = deque(maxlen=2048)
    # Record first content immediately, including streams still in progress.
    first_chunks = deque(maxlen=3)
    waiting_since = {}
    state['completed'] = 0
    state['rejected'] = 0

    async def lifecycle(app):
        nonlocal session
        async with ClientSession(connector=TCPConnector(limit=0),
                                 timeout=ClientTimeout(total=20)) as session:
            yield

    app.cleanup_ctx.append(lifecycle)
    gw_log = attach_log(app, log)

    async def stream(request):
        arrival = time.perf_counter()
        payload = None
        if model:
            try:
                payload = await request.json()
            except (ValueError, UnicodeError):
                raise web.HTTPBadRequest(text='Invalid JSON')
            if (not isinstance(payload, dict) or payload.get('model') != model
                    or payload.get('stream') is not True or payload.get('n', 1) != 1
                    or not isinstance(payload.get('messages'), list) or not payload['messages']
                    or any(not isinstance(m, dict) or not isinstance(m.get('content'), str)
                           for m in payload['messages'])):
                raise web.HTTPBadRequest(text='Expected a single streamed response from the configured model')
        row = {'rid': request.query.get('rid', ''), 'outcome': 'cancelled',
               'queue_s': None, 'upstream_first_s': None, 'service_s': None}
        if state['outstanding'] >= active_limit + queue_limit:
            state['rejected'] += 1
            row['outcome'] = 'rejected'
            row['total_s'] = time.perf_counter() - arrival
            emit(records, log, row, gw_log[0])
            return web.Response(status=503, text='Gateway admission limit reached')
        state['outstanding'] += 1
        acquired = False
        dispatch = None
        response = None
        pending = object()
        waiting_since[pending] = arrival
        try:
            await slots.acquire()
            waiting_since.pop(pending)
            acquired = True
            state['active'] += 1
            dispatch = time.perf_counter()
            row['queue_s'] = dispatch - arrival
            base = upstream.rstrip('/')
            call = (session.post(base + '/v1/chat/completions', json=payload, allow_redirects=False)
                    if model else session.get(base + '/stream', params={'rid': row['rid']}))
            async with call as upstream_response:
                if upstream_response.status != 200:
                    row['outcome'] = 'throttled' if upstream_response.status == 429 else 'upstream_error'
                    return web.Response(status=502, headers={
                        'X-Upstream-Status': str(upstream_response.status),
                        'X-Gateway-Queue-S': str(row['queue_s'])})
                if upstream_response.content_type != 'text/event-stream':
                    row['outcome'] = 'invalid_content_type'
                    return web.Response(status=502)
                response = web.StreamResponse(headers={
                    'Content-Type': 'text/event-stream',
                    'X-Gateway-Queue-S': str(row['queue_s'])})
                await response.prepare(request)
                previous = None
                parser = ChatStream() if model else SyntheticStream()
                async for chunk in upstream_response.content:
                    if parser.feed(chunk):
                        now = time.perf_counter()
                        if previous is None:
                            row['upstream_first_s'] = now - dispatch
                            first_chunks.append((now, row['upstream_first_s']))
                        else:
                            row['gap_s'] = max(row.get('gap_s', 0), now - previous)
                        previous = now
                    await response.write(chunk)
                await response.write_eof()
                if model:
                    row.update(parser.summary())
                else:
                    row['outcome'] = parser.outcome
                return response
        except asyncio.CancelledError:
            raise
        except (ClientError, ConnectionError, asyncio.TimeoutError, ValueError) as error:
            row['outcome'] = type(error).__name__
            if response is not None and response.prepared:
                request.transport.close() if request.transport else None
                return response
            return web.Response(status=502)
        finally:
            end = time.perf_counter()
            waiting_since.pop(pending, None)
            if acquired:
                state['active'] -= 1
                slots.release()
            state['outstanding'] -= 1
            row['total_s'] = end - arrival
            row['service_s'] = None if dispatch is None else end - dispatch
            recent.append((end, row))
            state['completed'] += int(row['outcome'] == 'success')
            emit(records, log, row, gw_log[0])

    def snapshot():
        now = time.perf_counter()
        cutoff = now - 4
        while recent and recent[0][0] < cutoff:
            recent.popleft()
        fresh = [delay for stamp, delay in first_chunks if now - stamp <= 1]
        values = dict(state, cpu_seconds=time.process_time(),
                      oldest_wait_s=now-min(waiting_since.values(), default=now),
                      fresh_count=len(fresh), fresh_max=max(fresh, default=0),
                      peak_rss_kib=peak_rss_kib(),
                      throttled=sum(r['outcome'] == 'throttled' for _, r in recent),
                      incomplete_4s=sum(r['outcome'] in ('truncated', 'incomplete') for _, r in recent))
        for key, field in [('queue', 'queue_s'), ('upstream', 'upstream_first_s'),
                           ('gap', 'gap_s')]:
            samples = [r[field] for _, r in recent if r.get(field) is not None]
            values[key] = median(samples) if samples else 0
        return values

    async def metrics(request):
        return web.json_response(snapshot())

    async def prometheus(request):
        lines = (
            f'gateway_{k} {v}\n'
            for k, v in snapshot().items()
            if isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)
        )
        return web.Response(text=''.join(lines))

    app.router.add_get('/prometheus', prometheus)
    if model:
        app.router.add_post('/v1/chat/completions', stream)
    else:
        app.router.add_get('/stream', stream)
    app.router.add_get('/metrics', metrics)
    return app


async def serve(args):
    if args.role == 'upstream':
        app = make_upstream(args.capacity, args.first_delay, args.gap, log=args.log)
    else:
        app = make_gateway(args.upstream, queue_limit=args.queue_limit, log=args.log, model=args.model)
    runner = web.AppRunner(app, handler_cancellation=True, access_log=None)
    await runner.setup()
    site = web.TCPSite(runner, args.host, args.port)
    await site.start()
    port = runner.addresses[0][1]
    print(json.dumps({'port': port}), flush=True)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    if sys.platform != 'win32':
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, stop.set)
    try:
        await stop.wait()
    finally:
        await runner.cleanup()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('role', choices=['upstream', 'gateway'])
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=0)
    parser.add_argument('--upstream', default='')
    parser.add_argument('--model', help='Use the streaming chat route instead of synthetic SSE')
    parser.add_argument('--capacity', type=int, default=64)
    parser.add_argument('--first-delay', type=float, default=.04)
    parser.add_argument('--gap', type=float, default=.04)
    parser.add_argument('--queue-limit', type=int, default=64)
    parser.add_argument('--log')
    asyncio.run(serve(parser.parse_args()))
