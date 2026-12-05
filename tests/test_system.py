"""
Automatic end-to-end test of the whole system (about 30 seconds).

It starts the broker and the three subscribers in a temporary folder, publishes the sample
events, then checks every feature: routing, smart routing, duplicate protection, agent keys
and access control, input validation, unsubscribe, tools and tool-call validation, memory,
ordered processing, acknowledgement only after processing, recovery from a failed attempt,
published decisions and replay after an agent goes offline.

Run from the project folder:   python tests/test_system.py
Add --llm to use your Groq key instead of the built-in rules.
"""
import json
import os
import subprocess
import sys
import tempfile
import time
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

TMP = tempfile.mkdtemp(prefix="fleet_test_")
ENV = dict(os.environ, FLEET_DATA_DIR=TMP, FLEET_FAULT_INJECTION="1")
if "--llm" not in sys.argv:
    ENV["FLEET_RULES_ONLY"] = "1"
os.environ.update(ENV)

from config import AGENT_KEYS, AGENTS, BROKER_URL, FLEET_DB, HOST, PUBLISHER_ID  # noqa: E402
import sqlite3  # noqa: E402
from common import a2a, fleet_tools  # noqa: E402

SAMPLES = json.load(open(os.path.join(ROOT, "events", "sample_events.json"), encoding="utf-8"))
procs = {}
results = []


def start(name):
    log = open(os.path.join(TMP, name + ".log"), "w")
    procs[name] = subprocess.Popen([sys.executable, "-u", os.path.join(ROOT, name + ".py")],
                                   cwd=ROOT, env=ENV, stdout=log, stderr=subprocess.STDOUT)


def stop(name):
    procs[name].terminate()
    procs[name].wait(timeout=5)


def state():
    with urllib.request.urlopen(BROKER_URL + "/api/state") as r:
        return json.loads(r.read())


def check(label, ok):
    results.append(ok)
    print("  [%s] %s" % ("PASS" if ok else "FAIL", label))


def publish(sample):
    return a2a.send_message(BROKER_URL, {"operation": "publish", "agent_id": PUBLISHER_ID,
                                         "topic": sample["topic"], "event": sample["event"]},
                            api_key=AGENT_KEYS[PUBLISHER_ID])


def backoffice(sql):
    with sqlite3.connect(str(FLEET_DB)) as c:
        return c.execute(sql).fetchall()


def send(data, agent_id):
    return a2a.send_message(BROKER_URL, dict(data, agent_id=agent_id), api_key=AGENT_KEYS[agent_id])


def memory(agent_id):
    with sqlite3.connect(os.path.join(TMP, "%s_memory.db" % agent_id)) as c:
        return c.execute("SELECT event_id, seq, processed_at, history_count FROM memory "
                         "WHERE action IS NOT NULL ORDER BY processed_at").fetchall()


def wait_until_processed(event_ids, seconds):
    """Wait until every delivery of these events is 'processed' (the agent published its decision)."""
    end = time.time() + seconds
    while time.time() < end:
        mine = [d for d in state()["deliveries"] if d["event_id"] in event_ids]
        if mine and all(d["status"] == "processed" for d in mine):
            return True
        time.sleep(0.5)
    return False


def wait_for_subscriptions(n, seconds=20):
    end = time.time() + seconds
    while time.time() < end:
        try:
            if len(state()["subscriptions"]) >= n:
                return True
        except Exception:
            pass
        time.sleep(0.3)
    return False


try:
    print("Starting agents (data folder: %s)" % TMP)
    start("broker_agent")
    for agent in ("maintenance_agent", "dispatch_agent", "customer_agent"):
        start(agent)
    check("all 6 subscriptions registered over A2A", wait_for_subscriptions(6))
    time.sleep(1)

    card = a2a.get_agent_card(BROKER_URL)
    check("broker publishes an A2A Agent Card", card.get("name") == "PubSub Broker Agent")

    SLOW = 1 if ENV.get("FLEET_RULES_ONLY") else 4  # the LLM needs more time to think
    replies = [publish(s) for s in SAMPLES[:7]]
    time.sleep(4 * SLOW)
    r = dict(zip([s["event"]["event_id"] + ("-dup" if i == 5 else "") for i, s in enumerate(SAMPLES[:7])], replies))

    check("low service event goes to Maintenance only", r["EVT-001"]["recipients"] == ["maintenance_agent"])
    check("low fuel goes to Dispatch only", r["EVT-002"]["recipients"] == ["dispatch_agent"])
    check("high overspeed is smart-routed to fleet.priority", "fleet.priority" in r["EVT-003"]["routed_to"])
    check("high overspeed reaches all 3 agents", len(r["EVT-003"]["recipients"]) == 3)
    check("duplicate EVT-002 is ignored", r["EVT-002-dup"]["status"] == "duplicate_ignored")

    denied = a2a.send_message(BROKER_URL, {"operation": "subscribe", "agent_id": "marketing_agent",
                                           "topic": "fleet.priority", "callback_url": "http://127.0.0.1:8009"})
    check("unauthorised subscribe is denied", denied["status"] == "denied")
    denied = a2a.send_message(BROKER_URL, {"operation": "publish", "agent_id": "marketing_agent",
                                           "topic": "fleet.safety", "event": {"event_id": "FAKE-1"}})
    check("unauthorised publish is denied", denied["status"] == "denied")
    spoof = a2a.send_message(BROKER_URL, {"operation": "publish", "agent_id": PUBLISHER_ID, "topic": "fleet.safety",
                                          "event": {"event_id": "SPOOF-1"}}, api_key="guessed-key")
    check("an agent pretending to be the publisher is denied", spoof["status"] == "denied")
    fake = a2a.send_message("http://%s:%d" % (HOST, AGENTS["dispatch_agent"]["port"]),
                            {"operation": "deliver_event", "event": {"event_id": "FAKE-2"}})
    check("a fake delivery that skips the broker is rejected", fake["status"] == "denied")

    first = ["EVT-00%d" % i for i in range(1, 8)]
    check("every delivery is acknowledged as processed only after the agent's decision",
          wait_until_processed(first, 20 * SLOW))

    bad = publish({"topic": "fleet.safety", "event": {"event_id": "BAD-1", "event_type": "OVERSPEED",
                                                      "vehicle_id": "V-310"}})
    wrong = publish({"topic": "fleet.safety", "event": {"event_id": "BAD-2", "event_type": "LOW_FUEL",
                                                        "vehicle_id": "V-205", "fuel_percent": 9}})
    check("malformed and wrongly-routed events are rejected", bad["status"] == "invalid" and wrong["status"] == "invalid")

    off = send({"operation": "unsubscribe", "topic": "fleet.fuel"}, "dispatch_agent")
    quiet = publish({"topic": "fleet.fuel", "event": {"event_id": "T-FUEL", "event_type": "LOW_FUEL",
                                                      "vehicle_id": "V-412", "fuel_percent": 20}})
    back = send({"operation": "subscribe", "topic": "fleet.fuel",
                 "callback_url": "http://%s:%d" % (HOST, AGENTS["dispatch_agent"]["port"])}, "dispatch_agent")
    check("unsubscribe stops deliveries, and subscribing again works",
          off["status"] == "unsubscribed" and quiet["recipients"] == [] and back["status"] == "subscribed")

    # Two events for the same vehicle, published back to back: they must be handled in order, and
    # the second must already see the first in memory.
    publish({"topic": "fleet.safety", "event": {"event_id": "T-SPEED-1", "event_type": "OVERSPEED",
                                                "vehicle_id": "V-547", "speed_kmh": 126, "speed_limit_kmh": 80}})
    publish({"topic": "fleet.safety", "event": {"event_id": "T-SPEED-2", "event_type": "OVERSPEED",
                                                "vehicle_id": "V-547", "speed_kmh": 131, "speed_limit_kmh": 80}})
    wait_until_processed(["T-SPEED-1", "T-SPEED-2"], 20 * SLOW)
    orders_ok = all([r[1] for r in memory(a)] == sorted(r[1] for r in memory(a))
                    for a in ("maintenance_agent", "dispatch_agent", "customer_agent"))
    check("every agent processed its events one at a time, in publish order", orders_ok)
    second = [r for r in memory("dispatch_agent") if r[0] == "T-SPEED-2"]
    check("an event published right after another still sees it in memory", bool(second) and second[0][3] >= 1)

    crash = publish({"topic": "fleet.safety", "event": {"event_id": "T-CRASH", "event_type": "HARSH_BRAKING",
                                                        "vehicle_id": "V-533", "simulate_failure": True}})
    recovered = wait_until_processed(["T-CRASH"], 20 * SLOW)
    failed_logged = any(a["kind"] == "PROCESSING_FAILED" and "T-CRASH" in a["detail"] for a in state()["audit"])
    check("a failed attempt is reported (nack) and the event is delivered again and finished",
          crash["status"] == "published" and failed_logged and recovered)

    v = fleet_tools.validate_call
    check("tool calls are validated (safety-critical tools need a HIGH event, bad arguments are refused)",
          not v("maintenance_agent", "ground_vehicle", {}, "low")[0]
          and not v("customer_agent", "send_sms", {"text": "hi"}, "high")[0]
          and not v("dispatch_agent", "send_sms", {"text": "hello there"}, "high")[0]
          and v("maintenance_agent", "book_workshop", {"urgency": "routine"}, "high")[1].get("urgency") == "urgent")

    st = state()
    actions = [json.loads(e["payload"]) for e in st["events"] if e["topic"] == "fleet.actions"]
    check("agents published decisions to fleet.actions", len(actions) >= 10)
    repeat = [a for a in actions if a["in_reply_to"] == "EVT-005" and a["agent"] == "Dispatch Agent"]
    check("dispatch remembers the earlier overspeed (memory)", bool(repeat) and "Repeat" in repeat[0]["action"]
          if ENV.get("FLEET_RULES_ONLY") else bool(repeat))

    bookings = backoffice("SELECT vehicle_id, urgency FROM workshop_bookings")
    check("maintenance used its tool to book an urgent workshop slot", ("V-101", "urgent") in bookings)
    sms = backoffice("SELECT customer FROM sms_outbox")
    check("customer agent sent SMS messages through its tool", len(sms) >= 2)
    seqs = [e["seq"] for e in sorted(st["events"], key=lambda e: e["seq"]) if e["topic"] != "fleet.actions"]
    check("events carry increasing sequence numbers", seqs == sorted(seqs) and len(set(seqs)) == len(seqs))

    print("Stopping the Customer Notification Agent to test replay...")
    stop("customer_agent")
    reply = publish(SAMPLES[7])  # high tyre pressure event
    time.sleep(8 + 2 * SLOW)  # broker retries, then marks the delivery failed
    st = state()
    failed = [d for d in st["deliveries"] if d["event_id"] == "EVT-008" and d["agent_id"] == "customer_agent"]
    check("delivery to the offline agent is marked failed", bool(failed) and failed[0]["status"] == "failed")
    start("customer_agent")
    time.sleep(5 * SLOW)
    st = state()
    done = [d for d in st["deliveries"] if d["event_id"] == "EVT-008" and d["agent_id"] == "customer_agent"]
    check("restarted agent catches up through replay and finishes the event",
          wait_until_processed(["EVT-008"], 15 * SLOW))
finally:
    for p in procs.values():
        if p.poll() is None:
            p.terminate()

print("\n%d/%d checks passed. Agent logs are in %s" % (sum(results), len(results), TMP))
sys.exit(0 if all(results) else 1)
