#!/usr/bin/env python3
"""Sustained aggregate-bandwidth probe: N concurrent full-object GETs for D seconds.

LOCAL DIRECT EDITION v2: connects straight to --host (no CONNECT proxy, no artex
CA); TLS for port 443 uses the system trust store (or --insecure).

Each request fetches the whole COS object (885,948 B) with a per-request varying
full-body Range so consecutive responses differ.  Measures per-second completed
bytes, peak 1-second aggregate throughput, steady-state average, latency and QPS.

Terminal output:
  * banner, one self-updating live line every 0.5 s
    (elapsed, concurrency, completed, MB, 5 s-window Mbit/s, errors)
  * multi-line summary at the end; full JSON goes to --out (add --print-json
    to also dump the raw JSON line to stdout); --quiet hides live output

Fixes vs the earlier local build:
  * pre-connect barrier waits for every worker's ready event (was: error count)
  * status_dist holds real HTTP status codes only (no -1/-2/-3 pseudo codes)
  * QPS reported as requests_sent (completed + request errors) vs completed_qps;
    connect failures are reported separately (connect_failures)
  * per-second buckets are aggregated incrementally (no unbounded records list)
  * steady window: --steady-skip (default 1 s); falls back to [0, elapsed) when
    the requested window is empty
  * Range offset spread clipped to the object size
"""
import argparse
import asyncio
import itertools
import json
import ssl
import sys
import time
from collections import Counter

SSL_CTX = None


def get_ssl_ctx():
    global SSL_CTX
    if SSL_CTX is None:
        ctx = ssl.create_default_context()
        ctx.check_hostname = True
        ctx.verify_mode = ssl.CERT_REQUIRED
        SSL_CTX = ctx
    return SSL_CTX


async def open_tunnel(target_host, target_port, timeout, tls=True):
    if tls and target_port == 443:
        return await asyncio.wait_for(
            asyncio.open_connection(target_host, target_port,
                                    ssl=get_ssl_ctx(), server_hostname=target_host),
            timeout)
    return await asyncio.wait_for(
        asyncio.open_connection(target_host, target_port), timeout)


class Console:
    """Minimal terminal helper: self-updating live line + event lines."""

    def __init__(self, enabled=True):
        self.stream = sys.stdout
        self.enabled = bool(enabled)
        try:
            self.tty = bool(self.stream.isatty())
        except Exception:
            self.tty = False
        self._width = 0
        self._last_live = 0.0

    def _write(self, s):
        try:
            self.stream.write(s)
            self.stream.flush()
        except Exception:
            pass

    def banner(self, lines):
        if not self.enabled:
            return
        for ln in lines:
            self._write(ln + '\n')

    def event(self, text):
        if not self.enabled:
            return
        if self.tty and self._width:
            self._write('\r' + ' ' * self._width + '\r')
            self._width = 0
        self._write(text + '\n')

    def live(self, text, min_interval=0.5):
        if not self.enabled:
            return
        now = time.monotonic()
        eff = min_interval if self.tty else max(min_interval, 2.0)
        if now - self._last_live < eff:
            return
        self._last_live = now
        if self.tty:
            pad = max(0, self._width - len(text))
            self._write('\r' + text + ' ' * pad)
            self._width = max(self._width, len(text))
        else:
            self._write(text + '\n')

    def finish_live(self):
        if self.enabled and self.tty and self._width:
            self._write('\n')
            self._width = 0


async def close_conn(conn):
    if conn is None:
        return
    try:
        conn.w.close()
    except Exception:
        pass
    try:
        await asyncio.wait_for(conn.w.wait_closed(), 1.5)
    except Exception:
        pass


class Conn:
    def __init__(self, reader, writer, host, port):
        self.r = reader
        self.w = writer
        self.host = host
        self.port = port
        self.last_req_bytes = 0

    async def request(self, method, path, timeout, extra_headers=()):
        lines = [f"{method} {path} HTTP/1.1",
                 f"Host: {self.host}",
                 "User-Agent: qpsprobe/4.2-local",
                 "Accept: */*",
                 "Connection: keep-alive"]
        lines.extend(extra_headers)
        raw = ("\r\n".join(lines) + "\r\n\r\n").encode()
        self.last_req_bytes = len(raw)
        t0 = time.monotonic()
        self.w.write(raw)
        await self.w.drain()
        head = await asyncio.wait_for(self.r.readuntil(b"\r\n\r\n"), timeout)
        hdr_lines = head.split(b"\r\n")
        status_line = hdr_lines[0].decode('latin1')
        parts = status_line.split(' ', 2)
        status = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 0
        hdrs = {}
        for ln in hdr_lines[1:]:
            if b":" in ln:
                k, v = ln.split(b":", 1)
                hdrs[k.strip().lower().decode('latin1')] = v.strip().decode('latin1')
        clen = hdrs.get('content-length')
        te = hdrs.get('transfer-encoding', '').lower()
        nbytes = 0
        if method != 'HEAD' and status not in (204, 304):
            if 'chunked' in te:
                while True:
                    sz_line = await asyncio.wait_for(self.r.readuntil(b"\r\n"), timeout)
                    sz = int(sz_line.strip().split(b';')[0], 16)
                    if sz == 0:
                        while True:
                            t = await asyncio.wait_for(self.r.readuntil(b"\r\n"), timeout)
                            if t == b"\r\n":
                                break
                        break
                    rem = sz
                    while rem > 0:
                        chunk = await asyncio.wait_for(self.r.read(min(rem, 65536)), timeout)
                        if not chunk:
                            raise asyncio.IncompleteReadError(b'', rem)
                        rem -= len(chunk)
                    await asyncio.wait_for(self.r.readexactly(2), timeout)
                    nbytes += sz
            elif clen is not None:
                n = int(clen)
                rem = n
                while rem > 0:
                    chunk = await asyncio.wait_for(self.r.read(min(rem, 65536)), timeout)
                    if not chunk:
                        raise asyncio.IncompleteReadError(b'', rem)
                    rem -= len(chunk)
                nbytes = n
        dt = time.monotonic() - t0
        close = hdrs.get('connection', '').lower() == 'close'
        return status, hdrs, nbytes, dt, close, status_line.strip()


class T0Ref:
    def __init__(self):
        self.v = 0.0


def full_vary_range(seq, obj_size, spread=8192, step=17):
    max_off = max(1, obj_size - 1)
    spread = min(spread, max_off)
    off = (seq * step) % spread
    return f"bytes={off}-{obj_size - 1}"


async def worker(wid, host, port, path, obj_size, timeout, counter, stats,
                 start_event, ready_event, t0ref, deadline_ref):
    conn = None
    for attempt in range(3):
        try:
            r, w = await open_tunnel(host, port, timeout)
            conn = Conn(r, w, host, port)
            stats['conn_opens'] += 1
            break
        except Exception as e:
            stats['conn_errors'] += 1
            stats['error_kinds']['connect:' + type(e).__name__] += 1
            await asyncio.sleep(0.05 * (attempt + 1))
    ready_event.set()
    await start_event.wait()
    while True:
        if time.monotonic() >= deadline_ref.v:
            break
        if conn is None:
            try:
                r, w = await open_tunnel(host, port, timeout)
                conn = Conn(r, w, host, port)
                stats['conn_opens'] += 1
            except Exception as e:
                stats['conn_errors'] += 1
                stats['error_kinds']['connect:' + type(e).__name__] += 1
                await asyncio.sleep(0.25)
                continue
        seq = next(counter)
        try:
            status, rh, nbytes, dt, close, sline = await conn.request(
                'GET', path, timeout, ["Range: " + full_vary_range(seq, obj_size)])
            tdone = time.monotonic() - t0ref.v
            sec = int(tdone)
            stats['status'][status] += 1
            stats['bytes'] += nbytes
            stats['lat'].append(dt)
            stats['sec_bytes'][sec] += nbytes
            stats['sec_count'][sec] += 1
            if len(stats['samples']) < 4096:
                stats['samples'].append((round(tdone, 4), nbytes, round(dt, 4),
                                         status, conn.last_req_bytes))
            stats['req'] += 1
            if status not in (200, 206, 204, 304) and len(stats['anomaly_samples']) < 8:
                stats['anomaly_samples'].append({
                    't_rel': round(tdone, 2),
                    'status': status, 'status_line': sline,
                    'headers': {k: v for k, v in rh.items()
                                if k in ('content-type', 'retry-after', 'server',
                                         'x-cos-request-id', 'date', 'connection')}})
            if close:
                await close_conn(conn)
                conn = None
        except asyncio.TimeoutError:
            stats['errors'] += 1
            stats['error_kinds']['timeout'] += 1
            await close_conn(conn)
            conn = None
        except (asyncio.IncompleteReadError, ConnectionError, OSError, ssl.SSLError) as e:
            stats['errors'] += 1
            stats['error_kinds'][type(e).__name__] += 1
            await close_conn(conn)
            conn = None
        except Exception as e:
            stats['errors'] += 1
            stats['error_kinds']['other:' + type(e).__name__] += 1
            await close_conn(conn)
            conn = None
    if conn is not None:
        await close_conn(conn)


def pct(lats, p):
    if not lats:
        return None
    i = min(len(lats) - 1, max(0, int(round(p * (len(lats) - 1)))))
    return round(lats[i], 4)


def summarize(stats, concurrency, elapsed, duration, steady_skip=1.0):
    lats = sorted(stats['lat'])
    sec_bytes = stats['sec_bytes']
    sec_count = stats['sec_count']
    steady_lo = float(steady_skip)
    steady_hi = float(max(1, int(duration)))
    if steady_hi <= steady_lo:
        steady_lo = 0.0
        steady_hi = float(max(1, int(round(elapsed))))
    steady_bytes = sum(v for k, v in sec_bytes.items() if steady_lo <= k < steady_hi)
    steady_secs = max(1.0, steady_hi - steady_lo)
    peak_b = max(sec_bytes.values()) if sec_bytes else 0
    sent = stats['req'] + stats['errors']
    return {
        'concurrency': concurrency, 'duration_s': round(elapsed, 2),
        'planned_duration_s': duration,
        'requests_completed': stats['req'], 'requests_sent': sent,
        'completed_qps': round(stats['req'] / elapsed, 2) if elapsed else None,
        'achieved_qps': round(sent / elapsed, 2) if elapsed else None,
        'bytes_downloaded': stats['bytes'],
        'avg_MBps': round(stats['bytes'] / elapsed / 1e6, 3) if elapsed else None,
        'avg_Mbitps': round(stats['bytes'] * 8 / elapsed / 1e6, 2) if elapsed else None,
        'steady_window_s': [steady_lo, steady_hi],
        'steady_MBps': round(steady_bytes / steady_secs / 1e6, 3),
        'steady_Mbitps': round(steady_bytes * 8 / steady_secs / 1e6, 2),
        'peak_1s_MBps': round(peak_b / 1e6, 3),
        'peak_1s_Mbitps': round(peak_b * 8 / 1e6, 2),
        'per_second_completed_MB': {str(k): round(v / 1e6, 3) for k, v in sorted(sec_bytes.items())},
        'per_second_completed_requests': {str(k): v for k, v in sorted(sec_count.items())},
        'status_dist': {str(k): v for k, v in sorted(stats['status'].items())},
        'errors': stats['errors'], 'error_kinds': dict(stats['error_kinds']),
        'connect_failures': stats['conn_errors'],
        'conn_opens': stats['conn_opens'], 'conn_errors': stats['conn_errors'],
        'latency_s': {'min': pct(lats, 0), 'p50': pct(lats, 0.5), 'p90': pct(lats, 0.9),
                      'p99': pct(lats, 0.99), 'max': (round(lats[-1], 4) if lats else None)},
        'request_bytes_sample': [r[4] for r in stats['samples'][:3]],
        'avg_response_bytes': round(stats['bytes'] / stats['req'], 1) if stats['req'] else None,
        'anomaly_samples': stats['anomaly_samples'],
    }


def live_line(stats, concurrency, t0, duration):
    el = time.monotonic() - t0
    sec = int(el)
    recent = sum(stats['sec_bytes'].get(k, 0) for k in range(max(0, sec - 4), sec + 1))
    span = min(5.0, max(0.5, el))
    win = recent * 8 / span / 1e6 if el >= 0.5 else 0.0
    return (f"[{el:4.1f}s/{duration:.1f}s] conc={concurrency:>2} "
            f"done={stats['req']:>4} {stats['bytes'] / 1e6:7.1f}MB "
            f"win5s={win:6.1f}Mbps err={stats['errors']:<2} "
            f"cfail={stats['conn_errors']:<2}")


def print_summary(res, args):
    lat = res['latency_s']
    st = ', '.join(f"{k}:{v}" for k, v in res['status_dist'].items()) or '{}'
    kinds = ', '.join(f"{k}={v}" for k, v in res['error_kinds'].items()) or '{}'
    print('=' * 64)
    print('qpsprobe4_local summary')
    print(f"target       : {args.host}:{args.port} {args.path} ({args.obj_size} B)")
    print(f"run          : {args.concurrency} concurrent x {args.duration:.1f} s "
          f"(elapsed {res['duration_s']} s)")
    print(f"completed    : {res['requests_completed']} req | status {{{st}}} | "
          f"{res['bytes_downloaded'] / 1e6:.2f} MB")
    print(f"qps          : completed {res['completed_qps']}/s | "
          f"sent {res['achieved_qps']}/s")
    print(f"throughput   : avg {res['avg_Mbitps']} Mbit/s ({res['avg_MBps']} MB/s) | "
          f"steady[{res['steady_window_s'][0]:.0f},{res['steady_window_s'][1]:.0f}s] "
          f"{res['steady_Mbitps']} Mbit/s")
    print(f"peak 1s      : {res['peak_1s_Mbitps']} Mbit/s ({res['peak_1s_MBps']} MB/s)")
    print(f"latency      : min {lat['min']} p50 {lat['p50']} p90 {lat['p90']} "
          f"p99 {lat['p99']} max {lat['max']} s")
    print(f"transport    : request errors {res['errors']} {kinds} | "
          f"conn opens {res['conn_opens']} connect failures {res['connect_failures']}")
    print(f"anomalies    : {len(res['anomaly_samples'])} sample(s)"
          + (f" (first: status {res['anomaly_samples'][0].get('status')})"
             if res['anomaly_samples'] else ''))
    print(f"json written : {args.out}")
    print('=' * 64)


async def run_level(args, console):
    stats = {'req': 0, 'bytes': 0, 'status': Counter(), 'errors': 0,
             'conn_opens': 0, 'conn_errors': 0, 'error_kinds': Counter(),
             'lat': [], 'anomaly_samples': [], 'samples': [],
             'sec_bytes': Counter(), 'sec_count': Counter()}
    start_event = asyncio.Event()
    ready_events = [asyncio.Event() for _ in range(args.concurrency)]
    t0ref = T0Ref()
    deadline_ref = T0Ref()
    counter = itertools.count(1)
    tasks = [asyncio.create_task(worker(i, args.host, args.port, args.path,
                                        args.obj_size, args.timeout, counter,
                                        stats, start_event, ready_events[i],
                                        t0ref, deadline_ref))
             for i in range(args.concurrency)]
    await asyncio.sleep(0)
    await asyncio.gather(*(ev.wait() for ev in ready_events))
    t0 = time.monotonic()
    t0ref.v = t0
    deadline_ref.v = t0 + args.duration
    start_event.set()
    stop = {'stop': False}

    async def sampler():
        while not stop['stop']:
            await asyncio.sleep(0.5)
            try:
                with open(args.out + '.progress', 'w') as f:
                    json.dump(summarize(stats, args.concurrency,
                                        time.monotonic() - t0, args.duration,
                                        args.steady_skip), f)
            except Exception:
                pass
            console.live(live_line(stats, args.concurrency, t0, args.duration), 0.5)

    samp = asyncio.create_task(sampler())
    await asyncio.gather(*tasks, return_exceptions=True)
    stop['stop'] = True
    await asyncio.gather(samp, return_exceptions=True)
    elapsed = time.monotonic() - t0
    res = summarize(stats, args.concurrency, elapsed, args.duration, args.steady_skip)
    with open(args.out, 'w') as f:
        json.dump(res, f, ensure_ascii=False, indent=2)
    console.finish_live()
    print_summary(res, args)
    if args.print_json:
        print(json.dumps(res, ensure_ascii=False))


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--host', default='www.a2oentertainment.world')
    ap.add_argument('--port', type=int, default=443)
    ap.add_argument('--path', default='/assets/ui-CUuYWyrn.js')
    ap.add_argument('--obj-size', type=int, default=885948)
    ap.add_argument('--duration', type=float, default=4.0)
    ap.add_argument('--concurrency', type=int, required=True)
    ap.add_argument('--timeout', type=float, default=25.0)
    ap.add_argument('--steady-skip', type=float, default=1.0)
    ap.add_argument('--insecure', action='store_true',
                    help='skip TLS certificate verification (diagnostics only)')
    ap.add_argument('--quiet', action='store_true',
                    help='no live line, only the final summary')
    ap.add_argument('--print-json', action='store_true',
                    help='also print the raw compact JSON line at the end')
    ap.add_argument('--out', default='full_sustained.json')
    args = ap.parse_args()
    if args.concurrency < 1:
        ap.error('--concurrency must be >= 1')
    if args.obj_size <= 1:
        ap.error('--obj-size must be > 1')
    if args.duration <= 0 or args.timeout <= 0:
        ap.error('--duration and --timeout must be > 0')
    if args.insecure:
        global SSL_CTX
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        SSL_CTX = ctx

    console = Console(enabled=not args.quiet)
    console.banner([
        f"[qpsprobe4_local] target {args.host}:{args.port}{args.path} "
        f"({args.obj_size} B)",
        f"[qpsprobe4_local] plan: {args.concurrency} concurrent x {args.duration:.1f} s, "
        f"timeout {args.timeout:.0f}s, out {args.out}",
    ])
    await run_level(args, console)


if __name__ == '__main__':
    asyncio.run(main())
