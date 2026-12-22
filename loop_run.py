#!/usr/bin/env python3
"""Multi-round loop driver for sustained_local.py (one process per node).

Runs ``sustained_local.py`` sequentially for ``--rounds`` rounds (0 = run
until stopped), pauses ``--gap`` seconds between rounds, stores one JSON per
round under ``--out-dir`` and finishes with an aggregate summary.  Designed
to be copied to each VPS: every machine runs its own driver with a distinct
``--node`` label; nothing is orchestrated across hosts.

Anything after ``--`` is forwarded verbatim to ``sustained_local.py``::

    python loop_run.py --rounds 5 --gap 60 --node vps1 --authorized \\
        -- --duration 540 --conc-start 16 --conc-max 32 --step-at 300

Safety gates
------------
* ``--authorized`` is mandatory (exit 3 without it).  Only point this at a
  host you own or have written permission to test.
* ``--max-total-gb`` (default 30 GB, 0 disables) caps cumulative downloaded
  bytes across rounds so a forgotten loop cannot run up unbounded egress.
* The loop stops early if any round saw a target 429/5xx, an integrity
  mismatch, or produced unreadable/missing JSON.
* Ctrl+C stops the current round gracefully (the child writes its JSON as
  usual) and the loop exits without starting another round.
"""
import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

EXIT_OK = 0
EXIT_USAGE = 2
EXIT_UNAUTHORIZED = 3
EXIT_INTERRUPTED = 130


def parse_args(argv):
    ap = argparse.ArgumentParser(
        description='Loop driver for sustained_local.py (see --help of that script)',
        epilog="Arguments after `--` are passed to sustained_local.py. "
               "Example: loop_run.py --rounds 3 --authorized -- --duration 120")
    ap.add_argument('--rounds', type=int, default=3,
                    help='number of rounds; 0 = keep looping until stopped (default 3)')
    ap.add_argument('--gap', type=float, default=60.0,
                    help='seconds to wait between rounds (default 60)')
    ap.add_argument('--node', default='node',
                    help='label used in output file names (e.g. vps1)')
    ap.add_argument('--out-dir', default='loop_results',
                    help='directory for per-round JSON and the summary')
    ap.add_argument('--max-total-gb', type=float, default=30.0,
                    help='cumulative downloaded-byte cap across rounds in GB; '
                         '0 disables (default 30)')
    ap.add_argument('--authorized', action='store_true',
                    help='confirm the target host is yours or you have written permission')
    ap.add_argument('--dry-run', action='store_true',
                    help='print the commands that would run and exit')
    ap.add_argument('passthrough', nargs=argparse.REMAINDER,
                    help='arguments after `--` forwarded to sustained_local.py')
    args = ap.parse_args(argv)
    if args.passthrough and args.passthrough[0] == '--':
        args.passthrough = args.passthrough[1:]
    if args.rounds < 0:
        ap.error('--rounds must be >= 0')
    if args.gap < 0:
        ap.error('--gap must be >= 0')
    if args.max_total_gb < 0:
        ap.error('--max-total-gb must be >= 0')
    return args


def fmt_gb(nbytes):
    return f'{nbytes / 1e9:.3f} GB'


def load_round(path):
    """Return the round result dict or None when missing/invalid."""
    try:
        with open(path, 'r', encoding='utf-8') as f:
            return json.load(f)
    except Exception:
        return None


def main(argv=None):
    args = parse_args(sys.argv[1:] if argv is None else argv)

    if not args.authorized:
        print('refusing to loop without --authorized: only run this against a host '
              'you own or have written permission to test', file=sys.stderr)
        return EXIT_UNAUTHORIZED

    script = Path(__file__).resolve().with_name('sustained_local.py')
    if not script.exists():
        print(f'missing {script}; keep loop_run.py next to sustained_local.py',
              file=sys.stderr)
        return EXIT_USAGE

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    max_bytes = int(args.max_total_gb * 1e9) if args.max_total_gb > 0 else 0

    def build_cmd(n):
        out = out_dir / f'{args.node}_round{n:02d}.json'
        return [sys.executable, '-u', str(script), *args.passthrough, '--out', str(out)], out

    total_rounds = args.rounds
    print(f'[loop] node={args.node} rounds={"forever" if total_rounds == 0 else total_rounds} '
          f'gap={args.gap:g}s out-dir={out_dir} '
          f'max-total-gb={"off" if not max_bytes else f"{args.max_total_gb:g}"}')
    print(f'[loop] target script: {script.name} {" ".join(args.passthrough)}'.rstrip())

    if args.dry_run:
        n = 1
        while total_rounds == 0 or n <= total_rounds:
            cmd, _ = build_cmd(n)
            print('[dry-run]', ' '.join(cmd))
            n += 1
            if n > 20 and total_rounds == 0:
                print('[dry-run] ... (forever)')
                break
        return EXIT_OK

    done = 0
    total_bytes = 0
    total_req = 0
    total_elapsed = 0.0
    total_429 = 0
    total_err = 0
    total_mismatch = 0
    peak_mbitps = 0.0
    steady_values = []
    records = []
    stop_reason = None
    exit_code = EXIT_OK

    n = 0
    while total_rounds == 0 or n < total_rounds:
        n += 1
        cmd, out_path = build_cmd(n)
        label = f'{n}/{total_rounds}' if total_rounds else f'{n}/forever'
        print(f'[loop] round {label} start {time.strftime("%H:%M:%S")} -> {out_path}')
        t0 = time.monotonic()
        interrupted = False
        rc = None
        proc = subprocess.Popen(cmd)
        try:
            rc = proc.wait()
        except KeyboardInterrupt:
            interrupted = True
            try:
                rc = proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                proc.terminate()
                try:
                    rc = proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    rc = -1

        res = load_round(out_path)
        wall = time.monotonic() - t0
        if res is None:
            print(f'[loop] round {n}: no readable JSON at {out_path} (rc={rc}, {wall:.1f}s) - stopping')
            stop_reason = f'round {n}: missing_or_invalid_json (rc={rc})'
            exit_code = 1 if not interrupted else EXIT_INTERRUPTED
            break

        r_bytes = int(res.get('bytes_downloaded') or 0)
        r_req = int(res.get('requests_completed') or 0)
        r_el = float(res.get('elapsed_s') or 0)
        r_429 = int(res.get('target_429_5xx_count') or 0)
        r_err = int(res.get('transport_errors') or 0)
        r_mis = int(res.get('integrity_mismatch') or 0)
        r_peak = float(res.get('peak_1s_Mbitps') or 0)
        r_steady = float(res.get('steady_Mbitps') or 0)
        r_avg = float(res.get('avg_Mbitps') or 0)
        r_stop = res.get('stop_reason')
        statuses = res.get('status_dist') or {}

        done += 1
        total_bytes += r_bytes
        total_req += r_req
        total_elapsed += r_el
        total_429 += r_429
        total_err += r_err
        total_mismatch += r_mis
        peak_mbitps = max(peak_mbitps, r_peak)
        if r_steady:
            steady_values.append(r_steady)
        records.append({
            'round': n, 'file': str(out_path), 'elapsed_s': round(r_el, 2),
            'requests': r_req, 'bytes': r_bytes,
            'avg_Mbitps': r_avg, 'steady_Mbitps': r_steady,
            'peak_1s_Mbitps': r_peak, 'status_dist': statuses,
            'target_429_5xx_count': r_429, 'transport_errors': r_err,
            'integrity_mismatch': r_mis, 'stop_reason': r_stop,
        })
        print(f'[loop] round {n} done in {wall:.1f}s: req={r_req} {fmt_gb(r_bytes)} '
              f'avg={r_avg:.1f} steady={r_steady:.1f} peak={r_peak:.1f} Mbps '
              f'status={statuses} rl={r_429} err={r_err} mismatch={r_mis} '
              f'stop={r_stop}')

        if interrupted:
            stop_reason = f'round {n}: interrupted_by_user'
            exit_code = EXIT_INTERRUPTED
            break
        if r_429 > 0:
            stop_reason = f'round {n}: target_429_5xx_count={r_429} - stopping further rounds'
            break
        if r_mis > 0:
            stop_reason = f'round {n}: integrity_mismatch={r_mis} - stopping further rounds'
            break
        if max_bytes and total_bytes >= max_bytes:
            stop_reason = (f'max_total_gb reached after round {n}: '
                           f'{total_bytes / 1e9:.3f} GB >= {args.max_total_gb:g} GB')
            break

        if (total_rounds == 0 or n < total_rounds) and args.gap > 0:
            deadline = time.monotonic() + args.gap
            print(f'[loop] waiting {args.gap:g}s before next round (Ctrl+C stops loop)')
            try:
                while True:
                    left = deadline - time.monotonic()
                    if left <= 0:
                        break
                    time.sleep(min(left, 1.0))
            except KeyboardInterrupt:
                stop_reason = f'round {n}: interrupted_by_user (during gap)'
                exit_code = EXIT_INTERRUPTED
                break

    if stop_reason is None:
        stop_reason = (f'completed_planned_rounds ({done})' if total_rounds
                       else 'loop_exited')
    overall_mbitps = (total_bytes * 8 / total_elapsed / 1e6) if total_elapsed else 0.0
    mean_steady = (sum(steady_values) / len(steady_values)) if steady_values else 0.0
    summary = {
        'node': args.node,
        'rounds_completed': done,
        'planned_rounds': total_rounds,
        'passthrough_args': args.passthrough,
        'total_bytes': total_bytes,
        'total_gb': round(total_bytes / 1e9, 3),
        'total_requests': total_req,
        'total_elapsed_s': round(total_elapsed, 2),
        'overall_avg_Mbitps': round(overall_mbitps, 2),
        'mean_steady_Mbitps': round(mean_steady, 2),
        'peak_1s_Mbitps': round(peak_mbitps, 2),
        'total_target_429_5xx': total_429,
        'total_transport_errors': total_err,
        'total_integrity_mismatch': total_mismatch,
        'stop_reason': stop_reason,
        'rounds': records,
    }
    summary_path = out_dir / f'{args.node}_loop_summary.json'
    try:
        with open(summary_path, 'w', encoding='utf-8') as f:
            json.dump(summary, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print(f'[loop] failed to write summary: {e}', file=sys.stderr)

    print(f'[loop] aggregate: rounds={done}/{total_rounds or "forever"} '
          f'req={total_req} total={fmt_gb(total_bytes)} '
          f'overall_avg={overall_mbitps:.1f} mean_steady={mean_steady:.1f} '
          f'peak={peak_mbitps:.1f} Mbps | rl={total_429} err={total_err} '
          f'mismatch={total_mismatch} | stop={stop_reason}')
    print(f'[loop] summary written to {summary_path}')
    return exit_code


if __name__ == '__main__':
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        sys.exit(EXIT_INTERRUPTED)
