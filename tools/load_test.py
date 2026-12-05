"""
Scalability test: publish 10, 100 and 1,000 events and measure how the system copes.

For each size it starts a fresh broker and the three subscribers (built-in rules, so the LLM's
speed and rate limits do not hide the system's own behaviour), publishes the events from 8
publisher threads at once, and waits until every delivery has been processed. It reports:

  * publish throughput    events accepted by the broker per second
  * delivery success      processed deliveries / expected deliveries
  * latency               time from publish to the subscriber's decision (average, 95th percentile, max)
  * ordering              whether every agent handled its events in publish order

Run from the project folder:   python tools/load_test.py            (10, 100 and 1000 events)
                               python tools/load_test.py 50 500     (your own sizes)
Results are also saved to data/logs/load_test.json.
"""
import json
import os
import random
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
AGENT_FILES = ("broker_agent", "maintenance_agent", "dispatch_agent", "customer_agent")
VEHICLES = ["V-101", "V-205", "V-310", "V-412", "V-520", "V-533", "V-547"]


def make_event(i):
    """A valid event of a random kind, so the load mixes topics and severities like a real fleet."""
    v = random.choice(VEHICLES)
    eid = "LOAD-%05d" % i
    kind = random.choice(["OVERSPEED", "OVERSPEED", "HARSH_BRAKING", "LOW_FUEL", "SERVICE_DUE",
                          "ENGINE_WARNING", "LOW_TYRE_PRESSURE"])
    if kind == "OVERSPEED":
        return "fleet.safety", {"event_id": eid, "event_type": kind, "vehicle_id": v,
                                "speed_kmh": random.randint(90, 140), "speed_limit_kmh": 80}
    if kind == "HARSH_BRAKING":
        return "fleet.safety", {"event_id": eid, "event_type": kind, "vehicle_id": v}
    if kind == "LOW_FUEL":
        return "fleet.fuel", {"event_id": eid, "event_type": kind, "vehicle_id": v,
                              "fuel_percent": random.randint(3, 15)}
    if kind == "SERVICE_DUE":
        return "fleet.maintenance", {"event_id": eid, "event_type": kind, "vehicle_id": v,
                                     "km_overdue": random.randint(100, 2000)}
    if kind == "ENGINE_WARNING":
        return "fleet.maintenance", {"event_id": eid, "event_type": kind, "vehicle_id": v,
                                     "engine_temp_c": random.randint(95, 125)}
    return "fleet.maintenance", {"event_id": eid, "event_type": kind, "vehicle_id": v,
                                 "tyre_pressure_psi": random.randint(15, 30)}


def percentile(values, p):
    values = sorted(values)
    if not values:
        return 0.0
    k = min(len(values) - 1, int(round(p / 100.0 * (len(values) - 1))))
    return values[k]


def run(n):
    tmp = tempfile.mkdtemp(prefix="fleet_load_")
    env = dict(os.environ, FLEET_DATA_DIR=tmp, FLEET_RULES_ONLY="1")
    os.environ.update(env)
    from config import AGENT_KEYS, BROKER_URL, PUBLISHER_ID  # noqa: E402  (after FLEET_DATA_DIR is set)
    from common import a2a  # noqa: E402

    procs = [subprocess.Popen([sys.executable, "-u", str(ROOT / (name + ".py"))], cwd=str(ROOT), env=env,
                              stdout=open(os.path.join(tmp, name + ".log"), "w"), stderr=subprocess.STDOUT)
             for name in AGENT_FILES]
    try:
        end = time.time() + 30
        while time.time() < end:  # wait for the 6 subscriptions
            try:
                with urllib.request.urlopen(BROKER_URL + "/api/state") as r:
                    if len(json.loads(r.read())["subscriptions"]) >= 6:
                        break
            except Exception:
                pass
            time.sleep(0.3)
        time.sleep(1)

        random.seed(904 + n)
        events = [make_event(i) for i in range(n)]

        def publish(item):
            topic, event = item
            return a2a.send_message(BROKER_URL, {"operation": "publish", "agent_id": PUBLISHER_ID, "topic": topic,
                                                 "event": event}, api_key=AGENT_KEYS[PUBLISHER_ID], timeout=30)

        t0 = time.time()
        with ThreadPoolExecutor(max_workers=8) as pool:
            replies = list(pool.map(publish, events))
        publish_seconds = time.time() - t0
        accepted = sum(r.get("status") == "published" for r in replies)
        expected = sum(len(r.get("recipients", [])) for r in replies)

        db = os.path.join(tmp, "broker.db")
        deadline = time.time() + max(180, n * 1.0)
        while time.time() < deadline:
            with sqlite3.connect(db) as c:
                done = c.execute("SELECT COUNT(*) FROM deliveries WHERE status='processed' "
                                 "AND event_id LIKE 'LOAD-%'").fetchone()[0]
            if done >= expected:
                break
            time.sleep(0.5)
        total_seconds = time.time() - t0

        with sqlite3.connect(db) as c:
            lat = [row[0] for row in c.execute(
                "SELECT d.processed_ts - e.published_ts FROM deliveries d JOIN events e ON e.event_id = d.event_id "
                "WHERE d.status='processed' AND d.event_id LIKE 'LOAD-%'")]
        ordered = True
        for agent in ("maintenance_agent", "dispatch_agent", "customer_agent"):
            with sqlite3.connect(os.path.join(tmp, agent + "_memory.db")) as c:
                seqs = [r[0] for r in c.execute("SELECT seq FROM memory WHERE action IS NOT NULL "
                                                "ORDER BY processed_at")]
            ordered = ordered and seqs == sorted(seqs)
        return {
            "events": n, "accepted": accepted, "deliveries_expected": expected, "deliveries_processed": len(lat),
            "success_percent": round(100.0 * len(lat) / expected, 1) if expected else 0.0,
            "publish_throughput_per_s": round(accepted / publish_seconds, 1),
            "latency_avg_s": round(sum(lat) / len(lat), 3) if lat else None,
            "latency_p95_s": round(percentile(lat, 95), 3), "latency_max_s": round(max(lat), 3) if lat else None,
            "all_processed_after_s": round(total_seconds, 1), "ordering_held": ordered,
        }
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(timeout=5)
            except Exception:
                p.kill()
        time.sleep(1)


if __name__ == "__main__":
    sizes = [int(a) for a in sys.argv[1:]] or [10, 100, 1000]
    rows = []
    for n in sizes:
        print("Publishing %d events..." % n, flush=True)
        rows.append(run(n))
        print("  ", rows[-1], flush=True)
    print("\n%-7s %-10s %-12s %-14s %-11s %-11s %-11s %s" % ("events", "delivered", "success", "publish/s",
                                                             "avg lat", "p95 lat", "max lat", "order kept"))
    for r in rows:
        print("%-7d %-10s %-12s %-14s %-11s %-11s %-11s %s" % (
            r["events"], "%d/%d" % (r["deliveries_processed"], r["deliveries_expected"]), "%s%%" % r["success_percent"],
            r["publish_throughput_per_s"], "%ss" % r["latency_avg_s"], "%ss" % r["latency_p95_s"],
            "%ss" % r["latency_max_s"], "yes" if r["ordering_held"] else "NO"))
    out = ROOT / "data" / "logs"
    out.mkdir(parents=True, exist_ok=True)
    (out / "load_test.json").write_text(json.dumps(rows, indent=2), encoding="utf-8")
    print("\nSaved to data/logs/load_test.json")
