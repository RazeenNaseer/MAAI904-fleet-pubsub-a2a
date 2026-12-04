"""
PubSub Broker Agent  (port 8000)

The broker is itself an A2A agent (Approach B in the project brief). Other agents send it
normal A2A messages whose data part says which operation they want:

    subscribe        {operation, agent_id, topic, callback_url}
    unsubscribe      {operation, agent_id, topic}
    publish          {operation, agent_id, topic, event}
    list_subscribers {operation, topic}
    list_topics      {operation}
    replay           {operation, agent_id}   -> re-deliver events this agent missed

Extra features:
    * SQLite event log    - every event is stored, so late or restarted agents can catch up
    * Duplicate protection - an event_id that was already published is ignored
    * Access control       - SUBSCRIBE_ACL and PUBLISH_ACL in config.py
    * Smart routing        - the broker rates each event's severity (LLM or rules) and
                             copies high-severity events to the fleet.priority topic
    * Retries              - failed deliveries are retried, then stored as "failed"
    * Live dashboard       - http://127.0.0.1:8000/dashboard
"""
import json
import sqlite3
import threading
import time
from datetime import datetime

from config import (ACTIONS_TOPIC, BROKER_PORT, BROKER_URL, DATA_DIR, DELIVERY_ATTEMPTS,
                    HOST, PRIORITY_TOPIC, PUBLISH_ACL, SUBSCRIBE_ACL, TOPICS, ROOT)
from common import a2a
from common.llm import ask_llm_json, mode_label
from common.log import say

NAME = "Broker"
DB_PATH = DATA_DIR / "broker.db"
db_lock = threading.Lock()
conn = sqlite3.connect(str(DB_PATH), check_same_thread=False)
conn.row_factory = sqlite3.Row


def log(text, color="broker"):
    say(NAME, color, text)


def init_db():
    with db_lock:
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS events (
                event_id TEXT PRIMARY KEY, topic TEXT, publisher TEXT, severity TEXT,
                severity_reason TEXT, severity_source TEXT, routed_topics TEXT,
                payload TEXT, received_at TEXT);
            CREATE TABLE IF NOT EXISTS subscriptions (
                agent_id TEXT, topic TEXT, callback_url TEXT, created_at TEXT,
                PRIMARY KEY (agent_id, topic));
            CREATE TABLE IF NOT EXISTS deliveries (
                event_id TEXT, agent_id TEXT, status TEXT, attempts INTEGER, updated_at TEXT,
                PRIMARY KEY (event_id, agent_id));
            CREATE TABLE IF NOT EXISTS audit (
                id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT, kind TEXT, detail TEXT);
        """)
        conn.commit()


def ts():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def audit(kind, detail):
    with db_lock:
        conn.execute("INSERT INTO audit (ts, kind, detail) VALUES (?, ?, ?)", (ts(), kind, detail))
        conn.commit()


# --------------------------------------------------------------------------- smart routing
SEVERITY_SYSTEM_PROMPT = (
    "You are the routing brain inside a message broker for a vehicle rental fleet. "
    "Rate the severity of one telematics event as low, medium or high. "
    "high = safety risk or the vehicle may break down soon; medium = needs action today; "
    "low = routine. These are always high: 40+ km/h over the speed limit, engine temperature 110 C or more, "
    "tyre pressure below 25 psi, fuel 5% or less. "
    "Reply only with JSON: {\"severity\": \"low|medium|high\", \"reason\": \"one short sentence\"}"
)
SEVERITY_RANK = {"low": 0, "medium": 1, "high": 2}


def rule_severity(event):
    """Fallback severity rules, used when the LLM is not available."""
    etype = event.get("event_type", "")
    if etype == "OVERSPEED":
        over = event.get("speed_kmh", 0) - event.get("speed_limit_kmh", 0)
        if over >= 40:
            return "high", "%d km/h over the limit" % over
        return ("medium", "%d km/h over the limit" % over) if over >= 20 else ("low", "slightly over the limit")
    if etype == "LOW_FUEL":
        pct = event.get("fuel_percent", 100)
        return ("high", "fuel almost empty") if pct <= 5 else ("medium", "fuel at %d%%" % pct)
    if etype == "ENGINE_WARNING":
        temp = event.get("engine_temp_c", 0)
        return ("high", "engine overheating at %d C" % temp) if temp >= 110 else ("medium", "engine warning light")
    if etype == "LOW_TYRE_PRESSURE":
        psi = event.get("tyre_pressure_psi", 35)
        return ("high", "tyre pressure dangerously low") if psi < 25 else ("medium", "tyre pressure low")
    if etype == "HARSH_BRAKING":
        return "medium", "harsh braking detected"
    if etype == "SERVICE_DUE":
        km = event.get("km_overdue", 0)
        return ("medium", "service %d km overdue" % km) if km > 1000 else ("low", "routine service due")
    return "low", "unknown event type"


def classify(topic, event):
    """LLM rates severity; the rules act as a safety floor the LLM can raise but never lower."""
    if topic == ACTIONS_TOPIC:
        return event.get("severity", "low"), "agent decision", "n/a"
    rule_sev, rule_reason = rule_severity(event)
    answer = ask_llm_json(SEVERITY_SYSTEM_PROMPT, json.dumps(event))
    if answer and str(answer.get("severity", "")).lower() in SEVERITY_RANK:
        llm_sev = answer["severity"].lower()
        if SEVERITY_RANK[rule_sev] > SEVERITY_RANK[llm_sev]:
            return rule_sev, "%s (LLM said %s; safety rule raised it)" % (rule_reason, llm_sev), "groq + safety rule"
        return llm_sev, str(answer.get("reason", "")), "groq"
    return rule_sev, rule_reason, "rules"


# --------------------------------------------------------------------------- operations
def op_subscribe(data):
    agent_id, topic, url = data.get("agent_id"), data.get("topic"), data.get("callback_url")
    if not (agent_id and topic and url):
        return {"status": "error", "reason": "agent_id, topic and callback_url are required"}
    if topic not in TOPICS:
        return {"status": "error", "reason": "unknown topic %s" % topic}
    allowed = SUBSCRIBE_ACL.get(topic)
    if allowed is not None and agent_id not in allowed:
        log("ACCESS DENIED: %s tried to subscribe to %s" % (agent_id, topic), "error")
        audit("DENIED", "%s tried to subscribe to %s" % (agent_id, topic))
        return {"status": "denied", "reason": "%s is not allowed to subscribe to %s" % (agent_id, topic)}
    # A2A discovery: check the subscriber really is an agent by fetching its Agent Card.
    try:
        card = a2a.get_agent_card(url)
    except Exception:
        return {"status": "error", "reason": "could not fetch the Agent Card at %s" % url}
    with db_lock:
        conn.execute("INSERT OR REPLACE INTO subscriptions VALUES (?, ?, ?, ?)", (agent_id, topic, url, ts()))
        conn.commit()
    log("%s subscribed to %s  (Agent Card: '%s')" % (agent_id, topic, card.get("name")))
    audit("SUBSCRIBE", "%s -> %s" % (agent_id, topic))
    return {"status": "subscribed", "topic": topic, "agent_card_name": card.get("name")}


def op_unsubscribe(data):
    with db_lock:
        cur = conn.execute("DELETE FROM subscriptions WHERE agent_id = ? AND topic = ?",
                           (data.get("agent_id"), data.get("topic")))
        conn.commit()
    if cur.rowcount:
        log("%s unsubscribed from %s" % (data.get("agent_id"), data.get("topic")))
        audit("UNSUBSCRIBE", "%s -> %s" % (data.get("agent_id"), data.get("topic")))
        return {"status": "unsubscribed"}
    return {"status": "not_subscribed"}


def op_list_subscribers(data):
    with db_lock:
        rows = conn.execute("SELECT agent_id, callback_url FROM subscriptions WHERE topic = ?",
                            (data.get("topic"),)).fetchall()
    return {"topic": data.get("topic"), "subscribers": [dict(r) for r in rows]}


def op_list_topics(_data):
    return {"topics": TOPICS}


def op_publish(data):
    publisher, topic, event = data.get("agent_id"), data.get("topic"), data.get("event") or {}
    event_id = event.get("event_id")
    if topic not in TOPICS:
        return {"status": "error", "reason": "unknown topic %s" % topic}
    if not event_id:
        return {"status": "error", "reason": "event must have an event_id"}
    allowed = PUBLISH_ACL.get(topic)
    if allowed is not None and publisher not in allowed:
        log("ACCESS DENIED: %s tried to publish to %s" % (publisher, topic), "error")
        audit("DENIED", "%s tried to publish to %s" % (publisher, topic))
        return {"status": "denied", "reason": "%s is not allowed to publish to %s" % (publisher, topic)}

    with db_lock:
        exists = conn.execute("SELECT 1 FROM events WHERE event_id = ?", (event_id,)).fetchone()
    if exists:
        log("DUPLICATE ignored: %s was already published" % event_id, "error")
        audit("DUPLICATE", "%s from %s ignored" % (event_id, publisher))
        return {"status": "duplicate_ignored", "event_id": event_id}

    severity, reason, source = classify(topic, event)
    routed = [topic]
    if severity == "high" and topic != ACTIONS_TOPIC:
        routed.append(PRIORITY_TOPIC)

    with db_lock:
        conn.execute("INSERT INTO events VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                     (event_id, topic, publisher, severity, reason, source,
                      json.dumps(routed), json.dumps(event), ts()))
        conn.commit()

    if topic == ACTIONS_TOPIC:
        log("action from %s stored: %s" % (publisher, event.get("action", "")), "grey")
    else:
        log("published %s on %s | severity %s (%s: %s)" % (event_id, topic, severity.upper(), source, reason))
        if PRIORITY_TOPIC in routed:
            log("SMART ROUTING: %s copied to %s" % (event_id, PRIORITY_TOPIC))

    recipients = deliver_to_subscribers(event_id, routed, publisher)
    return {"status": "published", "event_id": event_id, "severity": severity,
            "severity_reason": reason, "routed_to": routed, "recipients": recipients}


def subscribers_for(topics, exclude=None):
    """Map agent_id -> (callback_url, [matched topics]). Each agent gets an event only once."""
    marks = ",".join("?" * len(topics))
    with db_lock:
        rows = conn.execute("SELECT agent_id, topic, callback_url FROM subscriptions WHERE topic IN (%s)" % marks,
                            topics).fetchall()
    result = {}
    for r in rows:
        if r["agent_id"] == exclude:
            continue
        result.setdefault(r["agent_id"], [r["callback_url"], []])[1].append(r["topic"])
    return result


def deliver_to_subscribers(event_id, routed, publisher):
    targets = subscribers_for(routed, exclude=publisher)
    for agent_id, (url, matched) in targets.items():
        with db_lock:
            conn.execute("INSERT OR REPLACE INTO deliveries VALUES (?, ?, 'pending', 0, ?)", (event_id, agent_id, ts()))
            conn.commit()
        threading.Thread(target=deliver, args=(event_id, agent_id, url, matched), daemon=True).start()
    return sorted(targets.keys())


def deliver(event_id, agent_id, url, matched_topics, replayed=False):
    """Send one stored event to one subscriber over A2A, with retries."""
    with db_lock:
        row = conn.execute("SELECT * FROM events WHERE event_id = ?", (event_id,)).fetchone()
    payload = {
        "operation": "deliver_event",
        "topic": row["topic"],
        "matched_topics": matched_topics,
        "published_by": row["publisher"],
        "severity": row["severity"],
        "severity_reason": row["severity_reason"],
        "replayed": replayed,
        "event": json.loads(row["payload"]),
    }
    for attempt in range(1, DELIVERY_ATTEMPTS + 1):
        try:
            a2a.send_message(url, payload, timeout=10)
            with db_lock:
                conn.execute("UPDATE deliveries SET status='delivered', attempts=?, updated_at=? "
                             "WHERE event_id=? AND agent_id=?", (attempt, ts(), event_id, agent_id))
                conn.commit()
            if row["topic"] != ACTIONS_TOPIC:
                log("  -> delivered %s to %s%s" % (event_id, agent_id, " (replay)" if replayed else ""))
            return
        except Exception:
            time.sleep(attempt)
    with db_lock:
        conn.execute("UPDATE deliveries SET status='failed', attempts=?, updated_at=? "
                     "WHERE event_id=? AND agent_id=?", (DELIVERY_ATTEMPTS, ts(), event_id, agent_id))
        conn.commit()
    log("  -> could not reach %s for %s; stored for replay" % (agent_id, event_id), "error")
    audit("FAILED", "%s could not be delivered to %s" % (event_id, agent_id))


def op_replay(data):
    """Re-deliver every stored event this agent should have received but did not."""
    agent_id = data.get("agent_id")
    with db_lock:
        subs = conn.execute("SELECT topic, callback_url FROM subscriptions WHERE agent_id = ?", (agent_id,)).fetchall()
        events = conn.execute("SELECT event_id, routed_topics, publisher FROM events ORDER BY rowid").fetchall()
        done = {r["event_id"] for r in conn.execute(
            "SELECT event_id FROM deliveries WHERE agent_id = ? AND status = 'delivered'", (agent_id,))}
    if not subs:
        return {"status": "error", "reason": "agent has no subscriptions"}
    my_topics = {s["topic"] for s in subs}
    url = subs[0]["callback_url"]
    missed = []
    for ev in events:
        matched = sorted(my_topics & set(json.loads(ev["routed_topics"])))
        if matched and ev["event_id"] not in done and ev["publisher"] != agent_id:
            missed.append((ev["event_id"], matched))

    def run():
        for event_id, matched in missed:
            with db_lock:
                conn.execute("INSERT OR REPLACE INTO deliveries VALUES (?, ?, 'pending', 0, ?)", (event_id, agent_id, ts()))
                conn.commit()
            deliver(event_id, agent_id, url, matched, replayed=True)

    if missed:
        log("REPLAY: sending %d missed event(s) to %s" % (len(missed), agent_id))
        audit("REPLAY", "%d event(s) replayed to %s" % (len(missed), agent_id))
        threading.Thread(target=run, daemon=True).start()
    return {"status": "ok", "replaying": len(missed)}


OPERATIONS = {
    "subscribe": op_subscribe,
    "unsubscribe": op_unsubscribe,
    "publish": op_publish,
    "list_subscribers": op_list_subscribers,
    "list_topics": op_list_topics,
    "replay": op_replay,
}


def handle(data):
    op = OPERATIONS.get(data.get("operation"))
    if not op:
        return {"status": "error", "reason": "unknown operation %s" % data.get("operation")}
    return op(data)


# --------------------------------------------------------------------------- dashboard
def route_state(_query):
    with db_lock:
        events = [dict(r) for r in conn.execute(
            "SELECT event_id, topic, publisher, severity, severity_reason, severity_source, routed_topics, payload, received_at "
            "FROM events ORDER BY rowid DESC LIMIT 60")]
        subs = [dict(r) for r in conn.execute("SELECT agent_id, topic FROM subscriptions ORDER BY topic, agent_id")]
        deliveries = [dict(r) for r in conn.execute("SELECT event_id, agent_id, status FROM deliveries")]
        audit_rows = [dict(r) for r in conn.execute("SELECT ts, kind, detail FROM audit ORDER BY id DESC LIMIT 40")]
    return 200, {"events": events, "subscriptions": subs, "deliveries": deliveries,
                 "audit": audit_rows, "mode": mode_label()}, "application/json"


def route_dashboard(_query):
    html = (ROOT / "dashboard.html").read_bytes()
    return 200, html, "text/html; charset=utf-8"


CARD = a2a.make_agent_card(
    "PubSub Broker Agent",
    "Topic-based publish/subscribe broker for a vehicle fleet, built on top of A2A messaging.",
    BROKER_URL,
    [
        ("subscribe", "Subscribe", "Register an agent's callback URL for a topic"),
        ("unsubscribe", "Unsubscribe", "Remove a subscription"),
        ("publish", "Publish", "Publish an event to a topic; the broker delivers it to all subscribers"),
        ("list_subscribers", "List subscribers", "List the agents subscribed to a topic"),
        ("replay", "Replay", "Re-deliver events an agent missed while it was offline"),
    ],
)

if __name__ == "__main__":
    init_db()
    log("PubSub Broker Agent running at %s" % BROKER_URL)
    log("Agent Card:  %s%s" % (BROKER_URL, a2a.AGENT_CARD_PATH))
    log("Dashboard:   %s/dashboard" % BROKER_URL)
    log("Severity rating uses: %s" % mode_label())
    try:
        a2a.serve(HOST, BROKER_PORT, CARD, handle,
                  {"/dashboard": route_dashboard, "/api/state": route_state, "/": route_dashboard})
    except KeyboardInterrupt:
        pass
