"""Generate clickstream events for "Nimbus Studio", a multi-app data workspace.

Realistic mess on purpose: ~1% duplicate deliveries, ~3% events arriving minutes to hours late,
~0.5% arriving a day or more late, and a navigation problem: users who switch from notebooks to
dashboards often have to search for the feature they wanted.

Writes seeds/raw_events.csv (local dbt) and, with --jsonl, a JSONL file for Snowflake ingestion.
"""

import argparse
import csv
import json
import random
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
rng = random.Random(21)
START = datetime(2026, 11, 1)
DAYS = 28
APPS = ["sql_editor", "notebooks", "dashboards"]


def session_events(user: str, start: datetime) -> list[dict]:
    events = []
    t = start
    app = rng.choice(APPS)

    def emit(name: str, **props):
        nonlocal t
        t += timedelta(seconds=rng.randint(5, 240))
        events.append({"event_name": name, "event_ts": t, "user_id": user, "props": {"app": app, **props}})

    emit("app_open", device=rng.choice(["web", "web", "desktop"]))
    if rng.random() < 0.7:
        emit("project_create")
        if rng.random() < 0.75:
            emit("query_run", rows=rng.randint(1, 5000))
            for _ in range(rng.randint(0, 3)):
                emit("query_run", rows=rng.randint(1, 5000))
            if rng.random() < 0.6:
                target = "dashboards"
                from_app = app if app != target else "notebooks"
                emit("app_switch", from_app=from_app, to_app=target)
                app = target
                # Discoverability problem: coming from notebooks, users often search for "publish".
                lost = 0.55 if from_app == "notebooks" else 0.15
                if rng.random() < lost:
                    emit("feature_search", query=rng.choice(["publish", "share dashboard", "export chart"]))
                    if rng.random() < 0.4:
                        return events  # gave up
                if rng.random() < 0.8:
                    emit("dashboard_publish")
    return events


def main(jsonl: bool) -> None:
    users = [f"anon_{i:04d}" for i in range(1, 401)]
    rows = []
    for d in range(DAYS):
        day = START + timedelta(days=d)
        for user in users:
            if rng.random() > 0.35:
                continue
            start = day + timedelta(seconds=rng.randint(6 * 3600, 22 * 3600))
            for e in session_events(user, start):
                lateness = timedelta(seconds=rng.randint(1, 20))
                r = rng.random()
                if r < 0.005:
                    lateness = timedelta(hours=rng.randint(24, 48))  # offline desktop client syncing
                elif r < 0.035:
                    lateness = timedelta(minutes=rng.randint(10, 360))  # mobile network / retry queue
                rows.append({
                    "event_id": f"evt_{len(rows) + 1:08d}",
                    "user_id": e["user_id"],
                    "event_name": e["event_name"],
                    "event_ts": e["event_ts"].isoformat(sep=" "),
                    "ingested_at": (e["event_ts"] + lateness).isoformat(sep=" "),
                    "payload": json.dumps(e["props"], separators=(",", ":")),
                })
    for r in rng.sample(rows, len(rows) // 100):  # at-least-once delivery: duplicates
        dup = dict(r)
        dup["ingested_at"] = (datetime.fromisoformat(r["ingested_at"]) + timedelta(seconds=rng.randint(1, 90))).isoformat(sep=" ")
        rows.append(dup)
    rows.sort(key=lambda r: r["ingested_at"])
    (ROOT / "seeds").mkdir(exist_ok=True)
    with open(ROOT / "seeds" / "raw_events.csv", "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    if jsonl:
        with open(ROOT / "events.jsonl", "w") as fh:
            for r in rows:
                fh.write(json.dumps({**r, "payload": json.loads(r["payload"])}) + "\n")
    print(f"{len(rows)} events ({len(rows) // 101} duplicates)")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--jsonl", action="store_true", help="also write events.jsonl for Snowflake ingestion")
    main(p.parse_args().jsonl)
