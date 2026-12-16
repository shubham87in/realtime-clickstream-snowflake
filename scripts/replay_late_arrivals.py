"""Replay the seed as if it were arriving live, and compare the incremental path with the full path.

The warehouse "clock" advances in steps of --cadence-hours. At each step stg_events only sees events
whose ingested_at is before the clock (var ingested_before), and the incremental models run once,
the way a scheduled dbt job would. At the end the full (dynamic-table) path is built over the same data
and the two are compared:

  * rows re-sessionized per run    (work done by the incremental path, vs every staged row for a full recompute)
  * events dropped                 (arrived later than the lookback, so never sessionized)
  * events in the wrong session    (sessionized before a late event that should have merged/split it)
  * funnel days that disagree      (fct_funnel_daily_incr vs fct_funnel_daily)

Usage:
  python scripts/replay_late_arrivals.py --policy max
  python scripts/replay_late_arrivals.py --policy p99 --lookback-seconds 21600 --cadence-hours 24
  python scripts/replay_late_arrivals.py --all --write reports/incremental_replay.md
  python scripts/replay_late_arrivals.py --lookback-seconds 172800 --cadence-hours 24 --check

Runs on DuckDB in a temporary database; nothing outside the temp dir is touched.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path

import duckdb
from dbt.cli.main import dbtRunner

ROOT = Path(__file__).resolve().parents[1]
INCR_SELECT = ["stg_events", "fct_event_lateness", "int_sessionized_events_incr+"]
FULL_SELECT = ["stg_events", "int_sessionized_events", "fct_sessions", "fct_funnel_daily"]


@dataclass
class Result:
    label: str
    runs: int = 0
    rows_resessionized: list[int] = field(default_factory=list)
    rows_staged: list[int] = field(default_factory=list)
    days_rebuilt: list[int] = field(default_factory=list)
    staged_events: int = 0
    dropped_events: int = 0
    wrong_session_events: int = 0
    funnel_days_differing: int = 0
    publish_sessions_full: int = 0
    publish_sessions_incr: int = 0
    seconds: float = 0.0


def _dbt(args: list[str]) -> None:
    res = dbtRunner().invoke(args)
    if not res.success:
        raise SystemExit(f"dbt failed: {' '.join(args)}\n{res.exception or ''}")


def replay(label: str, policy: str, lookback_seconds: int | None, cadence_hours: int) -> Result:
    started = time.perf_counter()
    tmp = Path(tempfile.mkdtemp(prefix="replay_"))
    db = tmp / "replay.duckdb"
    os.environ["CLICKSTREAM_DUCKDB_PATH"] = str(db)
    common = ["--profiles-dir", str(ROOT), "--project-dir", str(ROOT), "--target-path", str(tmp / "target"),
              "--log-path", str(tmp / "logs"), "--quiet"]

    _dbt(["seed", *common])
    con = duckdb.connect(str(db))
    first, last = con.execute("select min(ingested_at), max(ingested_at) from raw_events").fetchone()
    con.close()

    res = Result(label=label)
    base_vars: dict[str, object] = {"enable_incremental_path": True, "incremental_lookback_policy": policy}
    if lookback_seconds is not None:
        base_vars["incremental_lookback_seconds"] = lookback_seconds

    clock = datetime(first.year, first.month, first.day) + timedelta(hours=cadence_hours)
    final = last + timedelta(seconds=1)
    while True:
        cutoff = min(clock, final)
        run_vars = {**base_vars, "ingested_before": cutoff.isoformat(sep=" ")}
        _dbt(["run", *common, "--select", *INCR_SELECT, "--vars", json.dumps(run_vars)])
        con = duckdb.connect(str(db))
        res.rows_resessionized.append(con.execute(
            "select count(*) from int_sessionized_events_incr "
            "where sessionized_at = (select max(sessionized_at) from int_sessionized_events_incr)").fetchone()[0])
        res.rows_staged.append(con.execute("select count(*) from stg_events").fetchone()[0])
        res.days_rebuilt.append(con.execute(
            "select count(*) from fct_funnel_daily_incr").fetchone()[0] if res.runs == 0 else con.execute(
            "select count(distinct session_date) from fct_sessions_incr "
            "where built_at = (select max(built_at) from fct_sessions_incr)").fetchone()[0])
        con.close()
        res.runs += 1
        if cutoff >= final:
            break
        clock += timedelta(hours=cadence_hours)

    # Full path over exactly the same data (final cutoff) for comparison.
    _dbt(["run", *common, "--select", *FULL_SELECT,
          "--vars", json.dumps({**base_vars, "ingested_before": final.isoformat(sep=" ")})])

    con = duckdb.connect(str(db))
    res.staged_events = con.execute("select count(*) from stg_events").fetchone()[0]
    res.dropped_events = con.execute(
        "select count(*) from stg_events s anti join int_sessionized_events_incr i using (event_id)").fetchone()[0]
    res.wrong_session_events = con.execute("""
        with full_path as (
            select event_id, min(event_ts) over (partition by session_id) as session_start
            from int_sessionized_events
        )
        select count(*) from full_path f join int_sessionized_events_incr i using (event_id)
        where f.session_start <> i.session_start
    """).fetchone()[0]
    steps = ["sessions", "app_open_sessions", "project_create_sessions", "query_run_sessions",
             "dashboard_publish_sessions"]
    diff = " or ".join(f"f.{c} is distinct from i.{c}" for c in steps)
    res.funnel_days_differing = con.execute(f"""
        select count(*) from fct_funnel_daily f full outer join fct_funnel_daily_incr i using (session_date)
        where {diff}
    """).fetchone()[0]
    res.publish_sessions_full = con.execute("select sum(dashboard_publish_sessions) from fct_funnel_daily").fetchone()[0]
    res.publish_sessions_incr = con.execute(
        "select sum(dashboard_publish_sessions) from fct_funnel_daily_incr").fetchone()[0]
    con.close()
    res.seconds = time.perf_counter() - started
    return res


def to_markdown(results: list[Result], cadence_hours: int) -> str:
    lines = [
        "# Incremental replay: late arrivals vs lookback",
        "",
        f"Generated by `python scripts/replay_late_arrivals.py --all --cadence-hours {cadence_hours} "
        "--write reports/incremental_replay.md` on DuckDB over the synthetic seed. "
        f"The warehouse clock advances {cadence_hours} h per incremental run; each run sees only events "
        "ingested before the clock. The full path is then built over the same data and compared.",
        "",
        "| Lookback | Runs | Avg rows re-sessionized / run | Avg rows a full recompute reads / run | Avg days rebuilt / run "
        "| Events dropped | Events in wrong session | Funnel days differing | Publish sessions (incr vs full) |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---|",
    ]
    for r in results:
        avg = lambda xs: sum(xs[1:]) / max(len(xs) - 1, 1)  # noqa: E731  (skip the initial full load)
        lines.append(
            f"| {r.label} | {r.runs} | {avg(r.rows_resessionized):,.0f} | {avg(r.rows_staged):,.0f} "
            f"| {avg(r.days_rebuilt):.1f} | {r.dropped_events} of {r.staged_events:,} "
            f"| {r.wrong_session_events} | {r.funnel_days_differing} | "
            f"{r.publish_sessions_incr:,} vs {r.publish_sessions_full:,} |"
        )
    lines += [
        "",
        "Averages exclude the first run (the initial full load). \"Avg rows a full recompute reads\" is every staged "
        "event at that point: what re-sessionizing from scratch would read. Whether a Snowflake dynamic table "
        "refreshes incrementally or fully is decided per table (see `refresh_mode` in `SHOW DYNAMIC TABLES`), so "
        "treat that column as the upper bound for the dynamic-table path, not a measurement of it.",
        "",
    ]
    return "\n".join(lines)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--policy", choices=["max", "p99"], default="max")
    ap.add_argument("--lookback-seconds", type=int, default=None, help="fixed lookback, overrides --policy")
    ap.add_argument("--cadence-hours", type=int, default=6)
    ap.add_argument("--all", action="store_true", help="compare max, p99 and a fixed 6 h lookback")
    ap.add_argument("--write", type=Path, help="write a markdown report here")
    ap.add_argument("--check", action="store_true",
                    help="exit 1 unless the incremental path matches the full path exactly")
    args = ap.parse_args()

    if args.all:
        configs = [
            ("policy=max (worst lateness seen so far)", "max", None),
            ("policy=p99 (worst daily p99 so far)", "p99", None),
            ("fixed 6 h", "max", 6 * 3600),
        ]
    else:
        label = f"fixed {args.lookback_seconds} s" if args.lookback_seconds is not None else f"policy={args.policy}"
        configs = [(label, args.policy, args.lookback_seconds)]

    results = []
    for label, policy, lookback in configs:
        r = replay(label, policy, lookback, args.cadence_hours)
        results.append(r)
        print(f"{label}: runs={r.runs} dropped={r.dropped_events} wrong_session={r.wrong_session_events} "
              f"funnel_days_differing={r.funnel_days_differing} ({r.seconds:.0f}s)")

    report = to_markdown(results, args.cadence_hours)
    if args.write:
        args.write.parent.mkdir(parents=True, exist_ok=True)
        args.write.write_text(report)
    else:
        print(report)

    if args.check:
        bad = [r for r in results if r.dropped_events or r.wrong_session_events or r.funnel_days_differing]
        if bad:
            print("incremental path diverged from full path:", ", ".join(r.label for r in bad), file=sys.stderr)
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
