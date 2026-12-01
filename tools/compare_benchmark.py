"""Compare a synthetic benchmark run (08_benchmark results JSON) with the source's run (query-history CSV export).

    python tools/compare_benchmark.py --ours results/bench_iter01-xxxx.json [results/bench_rerun-yyyy.json ...] \
        --baseline perf_run_iter_01.csv [perf_run_iter_02.csv ...] [--queries-dir queries/] [--json-out compare.json]

``--ours``: one or more JSON files written by ``08_benchmark``, or CSV exports of a beaker metrics table
(``09_benchmark_beaker``); a later file replaces earlier results for the same
query (e.g. a rerun of failed queries). ``--baseline``: one or more CSV exports of the source's query history with at
least ``query_text``, ``duration`` (ms), ``rows_produced`` and ``metrics`` (JSON with ``read_bytes``,
``rows_read_count``, ``spill_to_disk_bytes``...). Several files = several iterations: the first is compared, and the
median duration of all is shown too.

Baseline queries are named from a tag comment in their text (``--name-regex``, default ``--<word>-<digits>--`` ->
``q<digits>``); queries without a tag are matched to ``--queries-dir`` files by their whitespace-normalized text.
"""

from __future__ import annotations

import argparse
import csv
import glob
import json
import os
import re
import statistics
import sys


def norm(sql: str) -> str:
    return re.sub(r"\s+", "", re.sub(r"--[^\n]*", "", sql)).rstrip(";").lower()


def load_baseline(paths, name_regex, queries_dir):
    csv.field_size_limit(sys.maxsize)
    by_text = {}
    if queries_dir:
        for p in glob.glob(os.path.join(queries_dir, "*.sql")):
            by_text[norm(open(p).read())] = os.path.basename(p)[:-4].lower()
    runs = {}
    for path in paths:
        for r in csv.DictReader(open(path, newline="")):
            m = re.search(name_regex, r.get("query_text") or "")
            q = f"q{m.group(1)}" if m else by_text.get(norm(r.get("query_text") or ""))
            if not q:
                continue
            mt = json.loads(r.get("metrics") or "{}")
            runs.setdefault(q, []).append({
                "secs": int(r.get("duration") or 0) / 1000, "rows": int(r.get("rows_produced") or 0),
                "read_bytes": mt.get("read_bytes", 0) or 0, "rows_read": mt.get("rows_read_count", 0) or 0,
                "spill": mt.get("spill_to_disk_bytes", 0) or 0, "status": r.get("status")})
    return runs


def load_ours(paths, name_regex=r"--\w+-(\d{3})--", queries_dir=None):
    out = {}
    for path in paths:
        if path.endswith(".csv"):  # a beaker metrics table exported as CSV: same columns as a query-history export
            for q, runs in load_baseline([path], name_regex, queries_dir).items():
                r = runs[-1]
                out[q] = {"ok": r["status"] in (None, "", "FINISHED"), "state": r["status"], "error": None,
                          "secs": r["secs"], "rows": r["rows"], "read_bytes": r["read_bytes"], "rows_read": r["rows_read"],
                          "spill": r["spill"]}
            continue
        for r in json.load(open(path))["runs"]:
            m = r.get("metrics") or {}
            out[r["q"]] = {"ok": r.get("state") == "SUCCEEDED", "state": r.get("state"), "error": r.get("error"),
                           "secs": (r.get("duration_ms") or 0) / 1000,
                           "rows": r.get("rows_produced") if r.get("rows_produced") is not None else m.get("rows_produced_count", 0),
                           "read_bytes": m.get("read_bytes", 0) or 0, "rows_read": m.get("rows_read_count", 0) or 0,
                           "spill": m.get("spill_to_disk_bytes", 0) or 0}
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--ours", nargs="+", required=True)
    ap.add_argument("--baseline", nargs="+", required=True)
    ap.add_argument("--name-regex", default=r"--\w+-(\d{3})--")
    ap.add_argument("--queries-dir")
    ap.add_argument("--top", type=int, default=15)
    ap.add_argument("--json-out")
    a = ap.parse_args(argv)
    base, ours = load_baseline(a.baseline, a.name_regex, a.queries_dir), load_ours(a.ours, a.name_regex, a.queries_dir)

    rows = []
    for q in sorted(set(base) | set(ours)):
        b, o = base.get(q), ours.get(q)
        if not b or not o:
            rows.append({"q": q, "missing": "baseline" if not b else "ours"})
            continue
        rows.append({"q": q, "ok": o["ok"], "state": o["state"], "error": o["error"], "ours_s": o["secs"],
                     "base_s": b[0]["secs"], "base_median_s": statistics.median(x["secs"] for x in b),
                     "ours_read": o["read_bytes"], "base_read": b[0]["read_bytes"], "ours_rows_read": o["rows_read"],
                     "base_rows_read": b[0]["rows_read"], "ours_rows": o["rows"], "base_rows": b[0]["rows"],
                     "ours_spill": o["spill"], "base_spill": max(x["spill"] for x in b)})
    ok = [r for r in rows if r.get("ok")]
    tot = lambda k: sum(r[k] for r in ok)  # noqa: E731
    print(f"{len(ok)} comparable queries ({len(rows) - len(ok)} failed or missing)")
    if ok:
        print(f"  time: ours {tot('ours_s'):,.0f}s vs baseline {tot('base_s'):,.0f}s ({tot('ours_s') / max(tot('base_s'), 1e-9):.2f}x); "
              f"baseline median of iterations {tot('base_median_s'):,.0f}s")
        print(f"  bytes read: ours {tot('ours_read') / 1e12:.2f} TB vs {tot('base_read') / 1e12:.2f} TB; rows read ours "
              f"{tot('ours_rows_read') / 1e9:,.1f}B vs {tot('base_rows_read') / 1e9:,.1f}B")
        same = sum(r["ours_rows"] == r["base_rows"] for r in ok)
        print(f"  rows produced identical: {same}/{len(ok)}")
        extra = sum(r["ours_s"] - r["base_s"] for r in ok)
        print(f"\nlargest time differences (total {extra:+,.0f}s):")
        print(f"  {'q':6s} {'ours s':>8s} {'base s':>8s} {'ratio':>6s} {'read GB o/b':>15s} {'rows read B o/b':>17s} {'spill GB o/b':>13s}")
        for r in sorted(ok, key=lambda r: -(r["ours_s"] - r["base_s"]))[:a.top]:
            print(f"  {r['q']:6s} {r['ours_s']:8.0f} {r['base_s']:8.0f} {r['ours_s'] / max(r['base_s'], 0.1):6.1f} "
                  f"{r['ours_read'] / 1e9:7.0f}/{r['base_read'] / 1e9:<7.0f} {r['ours_rows_read'] / 1e9:8.1f}/{r['base_rows_read'] / 1e9:<8.1f} "
                  f"{r['ours_spill'] / 1e9:6.0f}/{r['base_spill'] / 1e9:<6.0f}")
        diff = [r for r in ok if r["ours_rows"] != r["base_rows"]]
        if diff:
            print("\nrows produced differ:")
            for r in diff:
                print(f"  {r['q']}: ours {r['ours_rows']:,} vs baseline {r['base_rows']:,}")
    bad = [r for r in rows if not r.get("ok")]
    if bad:
        print("\nfailed or missing:")
        for r in bad:
            print(f"  {r['q']}: {r.get('missing') and 'missing in ' + r['missing'] or r.get('state')} {(r.get('error') or '')[:150]}")
    if a.json_out:
        json.dump(rows, open(a.json_out, "w"), indent=1)
        print(f"\nwritten {a.json_out}")


if __name__ == "__main__":
    main()
