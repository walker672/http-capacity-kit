#!/usr/bin/env python3
"""Sustained full-object GET aggregate-bandwidth test against a COS object.

LOCAL DIRECT EDITION v3: no CONNECT proxy, no artex CA; connects straight to
--host with the system trust store (or --insecure).  Adds live terminal output
(one self-updating status line + probe/decision/downshift events + a readable
final summary), plus graceful Ctrl+C that still writes the report.

Behaviour:
  * 16 connections initially, health probes at t=60/300/480 s, decision at
    t=300 s (-> 32 connections only if probe is healthy (200/206) and there
    has been zero target 429/5xx so far).
  * Target 429/5xx at >=32 connections => immediately drop back to 16
    (evicted workers cancel in-flight requests and close their tunnels).
  * Target 429/5xx sustained (>=3 in last 10 s) => STOP.
  * Transport errors (non-target): jittered 0.5-5 s backoff, reconnect,
    continue. Stop if no 2xx/3xx response for >120 s.
  * Byte cap (default 9.5 GB) => STOP.
  * Varying Range offset per request (bytes={off}-{obj_size-1}).
  * Progress JSON every 60 s; post-stop recovery probe.

Terminal output:
  * live line refreshed every second (concurrency, completed requests, MB,
    average and 5 s-window Mbit/s, transport errors, 429/5xx count, last probe)
  * one event line per probe / step decision / downshift / stop
  * multi-line summary at the end; full JSON goes to --out (add --print-json
    to also dump the raw JSON line to stdout)
  * --quiet disables live line / events, only the final summary
"""
import argparse
import asyncio
import itertools
import json
import random
import signal
import ssl
import sys
import time
from collections import Counter

OK_STATUSES = (200, 206, 204, 304)

# Set by main() when --insecure is passed; otherwise built lazily from system CA.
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
    use_tls = tls and target_port == 443
    if use_tls:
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

    def live(self, text, min_interval=1.0):
        if not self.enabled:
            return
        now = time.monotonic()
        eff = min_interval if self.tty else max(min_interval, 5.0)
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
        await asyncio.wait_for(conn.w.wait_closed(), 2.0)
    except Exception:
        pass


async def interruptible_sleep(delay, stop_ev):
    if delay <= 0:
        return
    if stop_ev is None:
        await asyncio.sleep(delay)
        return
    try:
        await asyncio.wait_for(stop_ev.wait(), delay)
    except asyncio.TimeoutError:
        pass


async def sleep_backoff(backoff, stop_ev):
    delay = random.uniform(0.5, min(5.0, max(0.5, backoff)))
    await interruptible_sleep(delay, stop_ev)
    return min(5.0, backoff * 1.5)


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
                 "User-Agent: bandwidth-probe/3.0",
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
                        chunk = await asyncio.wait_for(
                            self.r.read(min(rem, 65536)), timeout)
                        if not chunk:
                            raise asyncio.IncompleteReadError(b'', rem)
                        rem -= len(chunk)
                    await asyncio.wait_for(self.r.readexactly(2), timeout)
                    nbytes += sz
            elif clen is not None:
                n = int(clen)
                rem = n
                while rem > 0:
                    chunk = await asyncio.wait_for(
                        self.r.read(min(rem, 65536)), timeout)
                    if not chunk:
                        raise asyncio.IncompleteReadError(b'', rem)
                    rem -= len(chunk)
                nbytes = n
        dt = time.monotonic() - t0
        close = hdrs.get('connection', '').lower() == 'close'
        return status, hdrs, nbytes, dt, close, status_line.strip()


class Ref:
    def __init__(self):
        self.v = 0.0


def vary_range(seq, obj_size, spread=8192, step=17):
    """Return (offset, Range header). Offset stays strictly inside the object."""
    max_off = max(1, obj_size - 1)
    spread = min(spread, max_off)
    off = (seq * step) % spread
    return off, f"bytes={off}-{obj_size - 1}"


def emit_event(S, text):
    c = S.get('console')
    if c is not None:
        c.event(text)


def trigger_downshift(S, t_rel, status):
    old = S['active_conc']
    if old < 32:
        return
    S['active_conc'] = 16
    t_rel = round(t_rel, 2)
    S['downshift_events'].append({
        't_rel': t_rel, 'status': status,
        'why': 'target_429_5xx_at_32_conns'})
    S['conc_changes'].append({
        't_rel': t_rel, 'conc': 16,
        'reason': 'downshift_after_429_5xx'})
    for idx in range(16, old):
        if idx < len(S['evict_events']):
            S['evict_events'][idx].set()
    emit_event(S, f"[downshift] t={t_rel:.2f}s target {status} at 32 conns "
                  f"-> back to 16 (evicting workers 16..{old - 1})")


async def worker(i, args, S, t0ref, counter, stop_ev):
    evict = S['evict_events'][i]
    conn = None
    backoff = 1.0
    await S['start_ev'].wait()
    while not stop_ev.is_set() and time.monotonic() < S['deadline']:
        if i >= S['active_conc']:
            if conn is not None:
                await close_conn(conn)
                conn = None
            evict.clear()
            await interruptible_sleep(0.15, stop_ev)
            continue

        if conn is None:
            try:
                r, w = await open_tunnel(args.host, args.port, args.timeout)
                conn = Conn(r, w, args.host, args.port)
                S['conn_opens'] += 1
            except Exception as e:
                now = time.monotonic()
                S['errors'] += 1
                S['conn_errors'] += 1
                S['err_kinds']['connect:' + type(e).__name__] += 1
                S['err_times'].append(round(now - t0ref.v, 2))
                backoff = await sleep_backoff(backoff, stop_ev)
                continue

        seq = next(counter)
        off, range_hdr = vary_range(seq, args.obj_size)
        evict.clear()
        req_task = asyncio.ensure_future(
            conn.request('GET', args.path, args.timeout, ["Range: " + range_hdr]))
        ev_task = asyncio.ensure_future(evict.wait())
        st_task = asyncio.ensure_future(stop_ev.wait())
        done, _pending = await asyncio.wait(
            {req_task, ev_task, st_task}, timeout=args.timeout,
            return_when=asyncio.FIRST_COMPLETED)
        for t in (ev_task, st_task):
            if not t.done():
                t.cancel()
        await asyncio.gather(ev_task, st_task, return_exceptions=True)

        if req_task in done and not req_task.cancelled():
            try:
                status, rh, nbytes, dt, close, sline = req_task.result()
            except Exception as e:
                now = time.monotonic()
                S['errors'] += 1
                if isinstance(e, asyncio.TimeoutError):
                    S['err_kinds']['timeout'] += 1
                elif isinstance(e, (asyncio.IncompleteReadError, ConnectionError,
                                    OSError, ssl.SSLError)):
                    S['err_kinds'][type(e).__name__] += 1
                else:
                    S['err_kinds']['other:' + type(e).__name__] += 1
                S['err_times'].append(round(now - t0ref.v, 2))
                await close_conn(conn)
                conn = None
                backoff = await sleep_backoff(backoff, stop_ev)
                continue

            now = time.monotonic()
            tdone = now - t0ref.v
            S['req'] += 1
            S['bytes'] += nbytes
            S['sec_bytes'][int(tdone)] += nbytes
            S['status'][status] += 1
            S['last_http'] = now
            S['lat'].append(dt)
            S['samples'].append((round(tdone, 3), nbytes, round(dt, 4), status,
                                 conn.last_req_bytes))
            backoff = 1.0
            if status in OK_STATUSES:
                S['last_ok'] = now
            if status in (200, 206):
                expected = (args.obj_size - off) if status == 206 else args.obj_size
                if nbytes != expected:
                    S['integrity_mismatch'] += 1
                    if len(S['integrity_samples']) < 8:
                        S['integrity_samples'].append({
                            't_rel': round(tdone, 2), 'status': status,
                            'range': range_hdr, 'bytes': nbytes,
                            'expected': expected})
            if status == 429 or status >= 500:
                S['rl_times'].append(tdone)
                S['rl_status'][status] += 1
                if len(S['rl_samples']) < 12:
                    S['rl_samples'].append({
                        't_rel': round(tdone, 2), 'status': status,
                        'status_line': sline,
                        'headers': {k: v for k, v in rh.items()
                                    if k in ('content-type', 'retry-after', 'server',
                                             'x-cos-request-id', 'date', 'connection',
                                             'content-length')}})
                trigger_downshift(S, tdone, status)
            elif status not in OK_STATUSES:
                S['other_status'][status] += 1
                if len(S['other_samples']) < 8:
                    S['other_samples'].append({
                        't_rel': round(tdone, 2), 'status': status,
                        'status_line': sline})
            if close:
                await close_conn(conn)
                conn = None
            continue

        # Request did not complete: timed out, evicted by downshift, or stopping.
        if not req_task.done():
            req_task.cancel()
            try:
                await req_task
            except BaseException:
                pass
        else:
            try:
                if not req_task.cancelled():
                    req_task.exception()
            except BaseException:
                pass
        await close_conn(conn)
        conn = None
        if stop_ev.is_set():
            break
        if evict.is_set():
            S['aborted_on_downshift'] += 1
            continue
        now = time.monotonic()
        S['errors'] += 1
        S['err_kinds']['timeout'] += 1
        S['err_times'].append(round(now - t0ref.v, 2))
        backoff = await sleep_backoff(backoff, stop_ev)

    if conn is not None:
        await close_conn(conn)


async def probe(args, kind, t0ref, S, budget=15.0):
    t_start = time.monotonic()
    t_rel = round(t_start - t0ref.v, 2)
    deadline = t_start + budget
    last = None
    attempts = 0
    for attempt in range(3):
        remaining = deadline - time.monotonic()
        if remaining <= 0.5:
            break
        attempts = attempt + 1
        pt = min(args.timeout, 10.0, remaining)
        a_start = time.monotonic()
        w = None
        try:
            r, w = await open_tunnel(args.host, args.port, pt)
            c = Conn(r, w, args.host, args.port)
            status, rh, nbytes, dt, close, sline = await asyncio.wait_for(
                c.request('GET', args.path, pt, ["Range: bytes=0-1023"]), pt)
            entry = {
                'kind': kind, 't_rel': t_rel,
                't_attempt_rel': round(a_start - t0ref.v, 2),
                't_done_rel': round(time.monotonic() - t0ref.v, 2),
                'attempts': attempts, 'success': True, 'status': status,
                'bytes': nbytes, 'latency_s': round(dt, 4),
                'server': rh.get('server'),
                'content_range': rh.get('content-range'),
                'content_length': rh.get('content-length'),
                'cache_control': rh.get('cache-control'),
                'x_cos_request_id': rh.get('x-cos-request-id'),
                'date': rh.get('date'),
            }
            await close_conn(c)
            S['probes'].append(entry)
            now = time.monotonic()
            S['last_http'] = now
            if status in (200, 206):
                S['last_ok'] = now
            return entry
        except Exception as e:
            last = e
            if w is not None:
                try:
                    w.close()
                except Exception:
                    pass
            left = deadline - time.monotonic()
            if left > 0.6:
                await asyncio.sleep(min(0.5, left))
    entry = {'kind': kind, 't_rel': t_rel,
             't_done_rel': round(time.monotonic() - t0ref.v, 2),
             'attempts': attempts, 'success': False,
             'error': type(last).__name__ if last is not None else 'budget_exhausted',
             'err': str(last)[:160] if last is not None else ''}
    S['probes'].append(entry)
    return entry


def describe_probe(pr):
    if pr.get('success'):
        return (f"HTTP {pr.get('status')} in {pr.get('latency_s')}s "
                f"(attempts={pr.get('attempts')})")
    return f"FAILED {pr.get('error')} attempts={pr.get('attempts')}"


async def scheduled_probe(args, st, t0ref, S, stop_ev):
    pr = await probe(args, f'scheduled_t{int(st)}', t0ref, S)
    emit_event(S, f"[probe] t={pr.get('t_rel')}s scheduled_t{int(st)} -> "
                  f"{describe_probe(pr)}")
    if stop_ev.is_set():
        return
    el = round(time.monotonic() - S['t0'], 2)
    healthy = bool(pr.get('success')) and pr.get('status') in (200, 206)
    if st == args.step_at and healthy and not S['rl_times'] \
            and args.conc_max > S['active_conc']:
        S['active_conc'] = args.conc_max
        S['conc_changes'].append({
            't_rel': el, 'conc': args.conc_max,
            'reason': f'step_up_after_healthy_probe_{int(args.step_at)}s'})
        S['decisions'].append({
            't_rel': el, 'action': f'step_up_to_{args.conc_max}',
            'probe_status': pr.get('status'),
            'probe_latency_s': pr.get('latency_s')})
        emit_event(S, f"[decision] t={el:.2f}s healthy probe -> step up to "
                      f"{args.conc_max} connections")
    else:
        why = 'probe unhealthy' if not healthy else (
            'target 429/5xx seen' if S['rl_times'] else 'outside step-up window')
        S['decisions'].append({
            't_rel': el, 'action': f'stay_{S["active_conc"]}',
            'probe_healthy': healthy,
            'probe_status': pr.get('status')})
        emit_event(S, f"[decision] t={el:.2f}s stay at {S['active_conc']} ({why})")


def pct(lats, p):
    if not lats:
        return None
    i = min(len(lats) - 1, max(0, int(round(p * (len(lats) - 1)))))
    return round(lats[i], 4)


def summarize(S, elapsed, duration):
    recs = S['samples']
    lats = sorted(S['lat'])
    sec_bytes = Counter()
    sec_count = Counter()
    min_bytes = Counter()
    min_count = Counter()
    for tdone, nbytes, dt, status, reqb in recs:
        b = int(tdone)
        sec_bytes[b] += nbytes
        sec_count[b] += 1
        min_bytes[b // 60] += nbytes
        min_count[b // 60] += 1
    peak_b = max(sec_bytes.values()) if sec_bytes else 0
    steady_lo = float(S.get('steady_skip', 2.0))
    steady_hi = max(steady_lo + 1.0, float(int(elapsed)))
    steady_bytes = sum(v for k, v in sec_bytes.items() if steady_lo <= k < steady_hi)
    steady_secs = max(1.0, steady_hi - steady_lo)

    cc = S['conc_changes']
    phases = []
    for idx, ev in enumerate(cc):
        t_a = ev['t_rel']
        t_b = cc[idx + 1]['t_rel'] if idx + 1 < len(cc) else elapsed
        if t_b <= t_a:
            continue
        pb = sum(n for (td, n, d, st, rb) in recs if t_a <= td < t_b)
        pr = sum(1 for (td, n, d, st, rb) in recs if t_a <= td < t_b)
        dur = max(0.001, t_b - t_a)
        phases.append({
            'from_s': round(t_a, 2), 'to_s': round(t_b, 2),
            'conc': ev['conc'], 'requests': pr, 'bytes': pb,
            'MBps': round(pb / dur / 1e6, 3) if pr else None,
            'Mbitps': round(pb * 8 / dur / 1e6, 2) if pr else None,
        })

    five_min_MB = Counter()
    for (td, n, d, st, rb) in recs:
        five_min_MB[int(td) // 300] += n

    return {
        'planned_duration_s': duration,
        'elapsed_s': round(elapsed, 2),
        'requests_completed': S['req'],
        'bytes_downloaded': S['bytes'],
        'avg_MBps': round(S['bytes'] / elapsed / 1e6, 3) if elapsed > 0 else None,
        'avg_Mbitps': round(S['bytes'] * 8 / elapsed / 1e6, 2) if elapsed > 0 else None,
        'steady_window_s': [steady_lo, steady_hi],
        'steady_MBps': round(steady_bytes / steady_secs / 1e6, 3),
        'steady_Mbitps': round(steady_bytes * 8 / steady_secs / 1e6, 2),
        'peak_1s_MBps': round(peak_b / 1e6, 3),
        'peak_1s_Mbitps': round(peak_b * 8 / 1e6, 2),
        'status_dist': {str(k): v for k, v in sorted(S['status'].items())},
        'target_429_5xx_count': len(S['rl_times']),
        'target_429_5xx_by_status': {str(k): v for k, v in sorted(S['rl_status'].items())},
        'target_429_5xx_samples': S['rl_samples'],
        'other_non2xx_by_status': {str(k): v for k, v in sorted(S['other_status'].items())},
        'transport_errors': S['errors'],
        'error_kinds': dict(S['err_kinds']),
        'conn_opens': S['conn_opens'],
        'conn_connect_errors': S['conn_errors'],
        'latency_s': {'min': pct(lats, 0), 'p50': pct(lats, 0.5), 'p90': pct(lats, 0.9),
                      'p99': pct(lats, 0.99), 'max': (round(lats[-1], 4) if lats else None)},
        'request_bytes_sample': [r[4] for r in recs[:3]],
        'avg_response_bytes': round(S['bytes'] / S['req'], 1) if S['req'] else None,
        'integrity_mismatch': S['integrity_mismatch'],
        'integrity_samples': S['integrity_samples'],
        'conc_changes': cc,
        'phases': phases,
        'downshift_events': S['downshift_events'],
        'aborted_on_downshift': S['aborted_on_downshift'],
        'decisions': S['decisions'],
        'probes': S['probes'],
        'stop_reason': S['stop_reason'],
        'per_minute_MB': {str(k): round(v / 1e6, 3) for k, v in sorted(min_bytes.items())},
        'per_minute_requests': {str(k): v for k, v in sorted(min_count.items())},
        'per_5min_MB': {str(k): round(v / 1e6, 3) for k, v in sorted(five_min_MB.items())},
        'per_second_MB': {str(k): round(v / 1e6, 3) for k, v in sorted(sec_bytes.items())},
        'per_second_requests': {str(k): v for k, v in sorted(sec_count.items())},
        'last_ok_age_s': round(time.monotonic() - S['last_ok'], 2),
        'last_http_age_s': round(time.monotonic() - S['last_http'], 2),
    }


def live_line(S, args, el):
    recent = sum(v for k, v in S['sec_bytes'].items() if k >= int(el - 5))
    span = el if el < 5.0 else 5.0
    win = (recent * 8 / span / 1e6) if span >= 0.5 else 0.0
    avg = (S['bytes'] * 8 / el / 1e6) if el >= 0.5 else 0.0
    probes = S['probes']
    if probes and probes[-1].get('success'):
        pstat = str(probes[-1].get('status'))
    elif probes:
        pstat = 'ERR'
    else:
        pstat = '-'
    return (f"[{int(el):4d}s/{int(args.duration)}s] conc={S['active_conc']:>2} "
            f"req={S['req']:>5} {S['bytes'] / 1e6:8.1f}MB avg={avg:6.1f}Mbps "
            f"win5s={win:6.1f}Mbps err={S['errors']:<3} "
            f"rl={len(S['rl_times']):<2} probe={pstat}")


def print_summary(res, args, out_path):
    lat = res['latency_s']
    st = ', '.join(f"{k}:{v}" for k, v in res['status_dist'].items()) or '{}'
    kinds = ', '.join(f"{k}={v}" for k, v in res['error_kinds'].items()) or '{}'
    print('=' * 64)
    print('sustained_local summary')
    print(f"target       : {args.host}:{args.port} {args.path} ({args.obj_size} B)")
    print(f"elapsed      : {res['elapsed_s']} s (planned {res['planned_duration_s']} s)")
    print(f"completed    : {res['requests_completed']} req | status {{{st}}} | "
          f"{res['bytes_downloaded'] / 1e6:.2f} MB")
    print(f"throughput   : avg {res['avg_Mbitps']} Mbit/s ({res['avg_MBps']} MB/s) | "
          f"steady[{res['steady_window_s'][0]:.0f},{res['steady_window_s'][1]:.0f}s] "
          f"{res['steady_Mbitps']} Mbit/s")
    print(f"peak 1s      : {res['peak_1s_Mbitps']} Mbit/s ({res['peak_1s_MBps']} MB/s)")
    print(f"latency      : min {lat['min']} p50 {lat['p50']} p90 {lat['p90']} "
          f"p99 {lat['p99']} max {lat['max']} s")
    print(f"transport err: {res['transport_errors']} {kinds} | "
          f"conn opens {res['conn_opens']} conn errors {res['conn_connect_errors']}")
    print(f"target 429/5xx: {res['target_429_5xx_count']} | "
          f"integrity mismatch: {res['integrity_mismatch']} | "
          f"aborted on downshift: {res['aborted_on_downshift']}")
    if res['phases']:
        parts = []
        for p in res['phases']:
            mbps = f"{p['Mbitps']} Mbit/s" if p['Mbitps'] is not None else 'n/a'
            parts.append(f"{p['conc']}c {p['from_s']:.1f}-{p['to_s']:.1f}s "
                         f"{mbps} ({p['requests']} req)")
        print('phases       : ' + ' ; '.join(parts))
    if res['probes']:
        parts = []
        for p in res['probes']:
            if p.get('success'):
                parts.append(f"{p.get('kind')}={p.get('status')}")
            else:
                parts.append(f"{p.get('kind')}=ERR({p.get('error')})")
        print('probes       : ' + ' ; '.join(parts))
    print(f"stop_reason  : {res['stop_reason'] or 'duration reached'}")
    print(f"json written : {out_path}")
    print('=' * 64)


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--host', default='www.a2oentertainment.world')
    ap.add_argument('--port', type=int, default=443)
    ap.add_argument('--path', default='/assets/ui-CUuYWyrn.js')
    ap.add_argument('--obj-size', type=int, default=885948)
    ap.add_argument('--duration', type=float, default=540.0)
    ap.add_argument('--conc-start', type=int, default=16)
    ap.add_argument('--conc-max', type=int, default=32)
    ap.add_argument('--step-at', type=float, default=300.0)
    ap.add_argument('--byte-cap', type=float, default=9.5e9)
    ap.add_argument('--timeout', type=float, default=25.0)
    ap.add_argument('--steady-skip', type=float, default=2.0)
    ap.add_argument('--insecure', action='store_true',
                    help='skip TLS certificate verification (diagnostics only)')
    ap.add_argument('--quiet', action='store_true',
                    help='no live line / events, only the final summary')
    ap.add_argument('--print-json', action='store_true',
                    help='also print the raw compact JSON line at the end')
    ap.add_argument('--out', default='sustained_local.json')
    args = ap.parse_args()

    if args.obj_size <= 1:
        ap.error('--obj-size must be > 1')
    if args.conc_start < 1 or args.conc_max < args.conc_start:
        ap.error('need 1 <= --conc-start <= --conc-max')
    if args.timeout <= 0 or args.duration <= 0:
        ap.error('--timeout and --duration must be > 0')

    if args.insecure:
        global SSL_CTX
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        SSL_CTX = ctx

    console = Console(enabled=not args.quiet)
    console.banner([
        f"[sustained_local] target {args.host}:{args.port}{args.path} "
        f"({args.obj_size} B)",
        f"[sustained_local] plan: {args.conc_start} conns -> {args.conc_max} at "
        f"t={args.step_at:.0f}s, duration {args.duration:.0f}s, "
        f"byte-cap {args.byte_cap / 1e9:.2f} GB, timeout {args.timeout:.0f}s",
        f"[sustained_local] out {args.out}  (Ctrl+C stops early and still writes the report)",
    ])

    S = {'req': 0, 'bytes': 0, 'status': Counter(), 'errors': 0,
         'conn_opens': 0, 'conn_errors': 0, 'err_kinds': Counter(),
         'lat': [], 'samples': [], 'sec_bytes': Counter(), 'err_times': [],
         'rl_times': [], 'rl_status': Counter(), 'rl_samples': [],
         'other_status': Counter(), 'other_samples': [],
         'active_conc': args.conc_start,
         'conc_changes': [{'t_rel': 0.0, 'conc': args.conc_start,
                           'reason': 'start'}],
         'downshift_events': [], 'decisions': [], 'probes': [],
         'aborted_on_downshift': 0, 'integrity_mismatch': 0,
         'integrity_samples': [],
         'stop_reason': None, 'last_ok': time.monotonic(),
         'last_http': time.monotonic(), 'deadline': 1e18,
         'byte_cap': args.byte_cap, 'start_ev': asyncio.Event(),
         'evict_events': [asyncio.Event() for _ in range(args.conc_max)],
         'steady_skip': args.steady_skip, 't0': 0.0, 'console': console}

    stop_ev = asyncio.Event()
    t0ref = Ref()
    counter = itertools.count(1)

    tasks = [asyncio.create_task(worker(i, args, S, t0ref, counter, stop_ev))
             for i in range(args.conc_max)]

    t0 = time.monotonic()
    t0ref.v = t0
    S['t0'] = t0
    S['deadline'] = t0 + args.duration
    S['last_ok'] = t0
    S['last_http'] = t0
    S['start_ev'].set()

    def _on_sigint(signum, frame):
        S['stop_reason'] = 'interrupted_by_user'
        stop_ev.set()

    old_sigint = None
    try:
        old_sigint = signal.signal(signal.SIGINT, _on_sigint)
    except Exception:
        old_sigint = None

    sched_probes = sorted({60.0, float(args.step_at), 480.0})
    pi = 0
    probe_tasks = []
    last_prog_write = 0.0

    def write_progress(el):
        try:
            with open(args.out + '.progress', 'w') as f:
                json.dump(summarize(S, el, args.duration), f, ensure_ascii=False)
        except Exception:
            pass

    try:
        while time.monotonic() < S['deadline'] and not stop_ev.is_set():
            el = time.monotonic() - t0
            if pi < len(sched_probes) and el >= sched_probes[pi]:
                st = sched_probes[pi]
                pi += 1
                probe_tasks.append(asyncio.create_task(
                    scheduled_probe(args, st, t0ref, S, stop_ev)))
            if el - last_prog_write >= 60.0:
                last_prog_write = el
                write_progress(el)
            console.live(live_line(S, args, el), 1.0)

            now_el = time.monotonic() - t0
            rl_recent = [t for t in S['rl_times'] if now_el - t <= 10.0]
            if len(rl_recent) >= 3:
                S['stop_reason'] = (f'target_429_5xx_sustained: {len(rl_recent)} in last 10s '
                                    f'(total={len(S["rl_times"])})')
                stop_ev.set()
                break
            if S['bytes'] >= args.byte_cap:
                S['stop_reason'] = f'byte_cap_reached: {S["bytes"]} >= {int(args.byte_cap)}'
                stop_ev.set()
                break
            if time.monotonic() - S['last_ok'] > 120.0:
                S['stop_reason'] = ('no_2xx_response_gt_120s: no successful (2xx/3xx) '
                                    'HTTP response for >120 s')
                stop_ev.set()
                break
            await asyncio.sleep(0.25)
    finally:
        if old_sigint is not None:
            try:
                signal.signal(signal.SIGINT, old_sigint)
            except Exception:
                pass

    elapsed = time.monotonic() - t0
    stop_ev.set()
    await asyncio.wait(tasks, timeout=8.0)
    for tsk in tasks:
        if not tsk.done():
            tsk.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)

    # Let scheduled probes finish (or cancel them) before writing the final report.
    if probe_tasks:
        await asyncio.wait(probe_tasks, timeout=5.0)
        for pt in probe_tasks:
            if not pt.done():
                pt.cancel()
        await asyncio.gather(*probe_tasks, return_exceptions=True)

    await probe(args, 'post_stop_recovery', t0ref, S)
    elapsed = time.monotonic() - t0

    res = summarize(S, elapsed, args.duration)
    res['other_samples'] = S['other_samples']
    res['err_times_tail'] = S['err_times'][-20:]
    res['err_times_count'] = len(S['err_times'])
    with open(args.out, 'w') as f:
        json.dump(res, f, ensure_ascii=False, indent=2)
    write_progress(elapsed)

    console.finish_live()
    emit_event(S, f"[stop] t={elapsed:.2f}s {res['stop_reason'] or 'duration reached'}")
    print_summary(res, args, args.out)
    if args.print_json:
        compact = {k: v for k, v in res.items()
                   if k not in ('per_second_MB', 'per_second_requests',
                                'per_minute_MB', 'per_minute_requests')}
        print(json.dumps(compact, ensure_ascii=False))


if __name__ == '__main__':
    asyncio.run(main())
