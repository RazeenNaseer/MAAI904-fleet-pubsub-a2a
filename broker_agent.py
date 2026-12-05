"""
PubSub Broker Agent  (port 8000)

The broker is itself an A2A agent. Other agents send it
normal A2A messages whose data part says which operation they want:

    subscribe        {operation, agent_id, topic, callback_url}
    unsubscribe      {operation, agent_id, topic}
    publish          {operation, agent_id, topic, event}
    list_subscribers {operation, topic}
    list_topics      {operation}
    replay           {operation, agent_id}   -> re-deliver events this agent missed or did not finish
    nack             {operation, agent_id, event_id, reason} -> the agent could not finish an event

Extra features:
    * Agent keys           - every request must carry the key of the agent_id it claims to be
    * SQLite event log    - every event is stored, so late or restarted agents can catch up
    * Ordering             - each event gets a sequence number, and each subscriber has its own
                             delivery queue, so it receives events in the order they were published
    * Acknowledgement     - a delivery is 'delivered' when the agent has it and only 'processed'
                             when the agent publishes its decision; a nack sends it again
    * Input validation     - malformed or wrongly routed events are rejected
    * Duplicate protection - an event_id that was already published is ignored
    * Access control       - SUBSCRIBE_ACL and PUBLISH_ACL in config.py
    * Smart routing        - the broker rates each event's severity (LLM or rules) and
                             copies high-severity events to the fleet.priority topic
    * Retries              - failed deliveries are retried, then stored as "failed"
    * Live dashboard       - http://127.0.0.1:8000/dashboard
"""
import asyncio
import json
import queue
import sqlite3
import threading
import time
from datetime import datetime

from config import (ACTIONS_TOPIC, AGENT_KEYS, BROKER_ID, BROKER_PORT, BROKER_URL, DATA_DIR,
                    DELIVERY_ATTEMPTS, HOST, PRIORITY_TOPIC, PUBLISH_ACL, PUBLISHER_ID, ROOT,
                    SUBSCRIBE_ACL, TOPICS)
from common import a2a, fleet_tools
from common.llm import ask_llm_json, mode_label
from common.log import say

NAME = "Broker"
DB_PATH = DATA_DIR / "broker.db"
db_lock = threading.Lock()
publish_lock = threading.Lock()
conn = sqlite3.connect(str(DB_PATH), check_same_thread=False)
conn.row_factory = sqlite3.Row
# WAL lets readers (the dashboard, the tests) work while the broker writes, and NORMAL sync
# avoids a full disk flush on every commit, which was slow on Windows.
conn.execute("PRAGMA journal_mode=WAL")
conn.execute("PRAGMA synchronous=NORMAL")


def log(text, color="broker"):
    say(NAME, color, text)


def init_db():
    with db_lock:
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS events (
                seq INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT UNIQUE, topic TEXT, publisher TEXT, severity TEXT,
                severity_reason TEXT, severity_source TEXT, routed_topics TEXT,
                payload TEXT, received_at TEXT, published_ts REAL);
            CREATE TABLE IF NOT EXISTS subscriptions (
                agent_id TEXT, topic TEXT, callback_url TEXT, created_at TEXT,
                PRIMARY KEY (agent_id, topic));
            CREATE TABLE IF NOT EXISTS deliveries (
                event_id TEXT, agent_id TEXT, status TEXT, attempts INTEGER, updated_at TEXT,
                processed_ts REAL, PRIMARY KEY (event_id, agent_id));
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


# --------------------------------------------------------------------------- identity
def check_identity(data, caller_key):
    """The agent_id in the message must match the API key in the request header."""
    agent_id = data.get("agent_id")
    expected = AGENT_KEYS.get(agent_id)
    if expected and caller_key == expected and agent_id != BROKER_ID:
        return None
    what = "has no key" if not caller_key else "used a key that does not belong to it"
    log("ACCESS DENIED: request as '%s' %s" % (agent_id, what), "error")
    audit("DENIED", "%s: %s (%s)" % (agent_id, what, data.get("operation")))
    return {"status": "denied", "reason": "agent '%s' could not be verified (%s)" % (agent_id, what)}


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


# Which event types belong on which topic, and which numeric reading each type must carry.
EVENT_TYPES = {
    "SERVICE_DUE": ("fleet.maintenance", "km_overdue"),
    "ENGINE_WARNING": ("fleet.maintenance", "engine_temp_c"),
    "LOW_TYRE_PRESSURE": ("fleet.maintenance", "tyre_pressure_psi"),
    "OVERSPEED": ("fleet.safety", "speed_kmh"),
    "HARSH_BRAKING": ("fleet.safety", None),
    "LOW_FUEL": ("fleet.fuel", "fuel_percent"),
}


def validate_event(topic, event):
    """Reject malformed events before they reach any agent. Returns a reason, or None if valid."""
    if not isinstance(event, dict):
        return "the event must be a JSON object"
    event_id = event.get("event_id")
    if not isinstance(event_id, str) or not event_id or len(event_id) > 64:
        return "event_id must be a text of 1-64 characters"
    if topic == ACTIONS_TOPIC:
        return None if event.get("in_reply_to") else "a decision must say which event it answers (in_reply_to)"
    etype = event.get("event_type")
    if etype not in EVENT_TYPES:
        return "unknown event_type %r" % (etype,)
    expected_topic, reading = EVENT_TYPES[etype]
    if topic != expected_topic:
        return "%s events belong on %s, not %s" % (etype, expected_topic, topic)
    if not isinstance(event.get("vehicle_id"), str) or not event.get("vehicle_id"):
        return "vehicle_id is missing"
    if reading:
        value = event.get(reading)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or value < 0 or value > 100000:
            return "%s must be a number between 0 and 100000" % reading
    if etype == "OVERSPEED" and not isinstance(event.get("speed_limit_kmh"), (int, float)):
        return "speed_limit_kmh must be a number"
    return None


def op_publish(data):
    publisher, topic, event = data.get("agent_id"), data.get("topic"), data.get("event") or {}
    if topic not in TOPICS:
        return {"status": "error", "reason": "unknown topic %s" % topic}
    problem = validate_event(topic, event)
    if problem:
        log("INVALID event from %s rejected: %s" % (publisher, problem), "error")
        audit("INVALID", "%s: %s" % (publisher, problem))
        return {"status": "invalid", "reason": problem}
    event_id = event.get("event_id")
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

    # Numbering and queueing happen under one lock, so with many publishers at once the events
    # still go into every subscriber's queue in the same order as their sequence numbers.
    with publish_lock:
        try:
            with db_lock:
                cur = conn.execute("INSERT INTO events (event_id, topic, publisher, severity, severity_reason, "
                                   "severity_source, routed_topics, payload, received_at, published_ts) "
                                   "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                                   (event_id, topic, publisher, severity, reason, source,
                                    json.dumps(routed), json.dumps(event), ts(), time.time()))
                seq = cur.lastrowid
                conn.commit()
        except sqlite3.IntegrityError:  # the same event arrived twice at the same moment
            audit("DUPLICATE", "%s from %s ignored" % (event_id, publisher))
            return {"status": "duplicate_ignored", "event_id": event_id}
        recipients = deliver_to_subscribers(event_id, routed, publisher)

    if topic == ACTIONS_TOPIC:
        # A published decision is the agent's proof that it finished the event: mark it processed.
        with db_lock:
            conn.execute("UPDATE deliveries SET status='processed', processed_ts=?, updated_at=? "
                         "WHERE event_id=? AND agent_id=?", (time.time(), ts(), event.get("in_reply_to"), publisher))
            conn.commit()
        log("action from %s stored: %s" % (publisher, event.get("action", "")), "grey")
    else:
        log("published %s (seq %d) on %s | severity %s (%s: %s)" % (event_id, seq, topic, severity.upper(),
                                                                   source, reason))
        if PRIORITY_TOPIC in routed:
            log("SMART ROUTING: %s copied to %s" % (event_id, PRIORITY_TOPIC))
    return {"status": "published", "event_id": event_id, "seq": seq, "severity": severity,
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


# One delivery queue and one worker thread per subscriber: different agents are served in
# parallel, but each agent gets its events one at a time, in publish (seq) order.
queues = {}
queues_lock = threading.Lock()


def _worker(agent_id):
    q = queues[agent_id]
    while True:
        event_id, url, matched, replayed = q.get()
        try:
            deliver(event_id, agent_id, url, matched, replayed)
        finally:
            q.task_done()


def enqueue(agent_id, event_id, url, matched, replayed=False):
    with queues_lock:
        if agent_id not in queues:
            queues[agent_id] = queue.Queue()
            threading.Thread(target=_worker, args=(agent_id,), daemon=True).start()
    with db_lock:
        conn.execute("INSERT OR REPLACE INTO deliveries (event_id, agent_id, status, attempts, updated_at) "
                     "VALUES (?, ?, 'pending', 0, ?)", (event_id, agent_id, ts()))
        conn.commit()
    queues[agent_id].put((event_id, url, matched, replayed))


def deliver_to_subscribers(event_id, routed, publisher):
    targets = subscribers_for(routed, exclude=publisher)
    for agent_id, (url, matched) in targets.items():
        enqueue(agent_id, event_id, url, matched)
    return sorted(targets.keys())


def deliver(event_id, agent_id, url, matched_topics, replayed=False):
    """Send one stored event to one subscriber over A2A, with retries."""
    with db_lock:
        row = conn.execute("SELECT * FROM events WHERE event_id = ?", (event_id,)).fetchone()
    payload = {
        "operation": "deliver_event",
        "seq": row["seq"],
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
            a2a.send_message(url, payload, api_key=AGENT_KEYS[BROKER_ID], timeout=10)
            with db_lock:  # 'delivered' = the agent has it; 'processed' comes when it publishes its decision
                conn.execute("UPDATE deliveries SET status='delivered', attempts=?, updated_at=? "
                             "WHERE event_id=? AND agent_id=? AND status != 'processed'",
                             (attempt, ts(), event_id, agent_id))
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
        events = conn.execute("SELECT event_id, routed_topics, publisher FROM events ORDER BY seq").fetchall()
        # Only events the agent finished (decision published) count as done. Anything it never got,
        # or got but did not finish (it crashed or went offline mid-way), is sent again.
        done = {r["event_id"] for r in conn.execute(
            "SELECT event_id FROM deliveries WHERE agent_id = ? AND status = 'processed'", (agent_id,))}
    if not subs:
        return {"status": "error", "reason": "agent has no subscriptions"}
    my_topics = {s["topic"] for s in subs}
    url = subs[0]["callback_url"]
    missed = []
    for ev in events:
        matched = sorted(my_topics & set(json.loads(ev["routed_topics"])))
        if matched and ev["event_id"] not in done and ev["publisher"] != agent_id:
            missed.append((ev["event_id"], matched))

    if missed:
        log("REPLAY: sending %d missed event(s) to %s, oldest first" % (len(missed), agent_id))
        audit("REPLAY", "%d event(s) replayed to %s" % (len(missed), agent_id))
        for event_id, matched in missed:
            enqueue(agent_id, event_id, url, matched, replayed=True)
    return {"status": "ok", "replaying": len(missed)}


nack_counts = {}


def op_nack(data):
    """A subscriber could not finish an event. Mark it failed and send it again (twice at most)."""
    agent_id, event_id = data.get("agent_id"), data.get("event_id")
    with db_lock:
        row = conn.execute("SELECT d.status, s.callback_url FROM deliveries d JOIN subscriptions s "
                           "ON s.agent_id = d.agent_id WHERE d.event_id = ? AND d.agent_id = ? LIMIT 1",
                           (event_id, agent_id)).fetchone()
        conn.execute("UPDATE deliveries SET status='failed', updated_at=? WHERE event_id=? AND agent_id=?",
                     (ts(), event_id, agent_id))
        conn.commit()
    if not row:
        return {"status": "error", "reason": "no delivery of %s to %s" % (event_id, agent_id)}
    key = (event_id, agent_id)
    nack_counts[key] = nack_counts.get(key, 0) + 1
    log("PROCESSING FAILED: %s could not finish %s (%s)" % (agent_id, event_id, data.get("reason", "")), "error")
    audit("PROCESSING_FAILED", "%s could not finish %s" % (agent_id, event_id))
    if nack_counts[key] > 2:
        return {"status": "failed", "redelivering": False}
    with db_lock:
        ev = conn.execute("SELECT routed_topics FROM events WHERE event_id = ?", (event_id,)).fetchone()
        mine = {r["topic"] for r in conn.execute("SELECT topic FROM subscriptions WHERE agent_id = ?", (agent_id,))}
    matched = sorted(mine & set(json.loads(ev["routed_topics"])))
    threading.Timer(1.0, enqueue, args=(agent_id, event_id, row["callback_url"], matched, True)).start()
    log("  -> %s will be delivered to %s again" % (event_id, agent_id))
    return {"status": "failed", "redelivering": True}


OPERATIONS = {
    "subscribe": op_subscribe,
    "unsubscribe": op_unsubscribe,
    "publish": op_publish,
    "list_subscribers": op_list_subscribers,
    "list_topics": op_list_topics,
    "replay": op_replay,
    "nack": op_nack,
}


PROTECTED = {"subscribe", "unsubscribe", "publish", "replay", "nack"}


def handle(data, caller_key=""):
    name = data.get("operation")
    op = OPERATIONS.get(name)
    if not op:
        return {"status": "error", "reason": "unknown operation %s" % name}
    if name in PROTECTED:
        denied = check_identity(data, caller_key)
        if denied:
            return denied
    return op(data)


# --------------------------------------------------------------------------- dashboard
SAMPLES = json.loads((ROOT / "events" / "sample_events.json").read_text(encoding="utf-8"))


def state():
    with db_lock:
        events = [dict(r) for r in conn.execute(
            "SELECT seq, event_id, topic, publisher, severity, severity_reason, severity_source, routed_topics, "
            "payload, received_at FROM events ORDER BY seq DESC LIMIT 60")]
        subs = [dict(r) for r in conn.execute("SELECT agent_id, topic FROM subscriptions ORDER BY topic, agent_id")]
        deliveries = [dict(r) for r in conn.execute("SELECT event_id, agent_id, status FROM deliveries")]
        audit_rows = [dict(r) for r in conn.execute("SELECT ts, kind, detail FROM audit ORDER BY id DESC LIMIT 40")]
    return {"events": events, "subscriptions": subs, "deliveries": deliveries, "audit": audit_rows,
            "tools": fleet_tools.recent_tool_calls(), "mode": mode_label()}


async def route_state(_request):
    return a2a.json_response(await asyncio.to_thread(state))


async def route_dashboard(_request):
    return a2a.html_response((ROOT / "dashboard.html").read_bytes())


async def route_samples(_request):
    return a2a.json_response([{"label": s["label"], "event_id": s["event"]["event_id"]} for s in SAMPLES])


async def route_demo_publish(request):
    """Demo button: the Telematics Agent publishes sample event i to the broker over A2A."""
    body = await request.json()
    sample = SAMPLES[int(body.get("index", 0))]
    event = dict(sample["event"], timestamp=datetime.now().strftime("%Y-%m-%dT%H:%M:%S"))
    msg = {"operation": "publish", "agent_id": PUBLISHER_ID, "topic": sample["topic"], "event": event}
    reply = await asyncio.to_thread(a2a.send_message, BROKER_URL, msg, AGENT_KEYS[PUBLISHER_ID])
    return a2a.json_response(reply)


async def route_demo_attack(_request):
    """Demo button: an unknown agent tries four things over A2A, and the broker refuses all of them."""
    stamp = str(int(time.time()))
    tries = [
        ("subscribe to fleet.priority", {"operation": "subscribe", "agent_id": "marketing_agent",
                                         "topic": "fleet.priority", "callback_url": "http://127.0.0.1:8009"}, ""),
        ("publish a fake event", {"operation": "publish", "agent_id": "marketing_agent", "topic": "fleet.safety",
                                  "event": {"event_id": "FAKE-" + stamp, "event_type": "OVERSPEED",
                                            "vehicle_id": "V-999"}}, ""),
        ("pretend to be the Telematics Agent", {"operation": "publish", "agent_id": PUBLISHER_ID,
                                                "topic": "fleet.safety",
                                                "event": {"event_id": "SPOOF-" + stamp, "event_type": "OVERSPEED",
                                                          "vehicle_id": "V-999"}}, "stolen-or-guessed-key"),
        ("publish straight to fleet.priority", {"operation": "publish", "agent_id": "marketing_agent",
                                                "topic": "fleet.priority",
                                                "event": {"event_id": "FAKE-P-" + stamp,
                                                          "event_type": "ENGINE_WARNING", "vehicle_id": "V-999"}}, ""),
    ]
    out = []
    for label, msg, key in tries:
        reply = await asyncio.to_thread(a2a.send_message, BROKER_URL, msg, key)
        out.append({"attempt": label, "status": reply.get("status")})
    return a2a.json_response(out)


CARD = a2a.make_agent_card(
    "PubSub Broker Agent",
    "Topic-based publish/subscribe broker for a vehicle fleet, built on top of A2A messaging.",
    BROKER_URL,
    [
        ("subscribe", "Subscribe", "Register an agent's callback URL for a topic"),
        ("unsubscribe", "Unsubscribe", "Remove a subscription"),
        ("publish", "Publish", "Publish an event to a topic; the broker delivers it to all subscribers"),
        ("list_subscribers", "List subscribers", "List the agents subscribed to a topic"),
        ("replay", "Replay", "Re-deliver events an agent missed or did not finish"),
        ("nack", "Report failure", "A subscriber reports it could not finish an event, so it is delivered again"),
    ],
)

if __name__ == "__main__":
    init_db()
    log("PubSub Broker Agent running at %s" % BROKER_URL)
    log("Agent Card:  %s%s" % (BROKER_URL, a2a.AGENT_CARD_PATH))
    log("Dashboard:   %s/dashboard" % BROKER_URL)
    log("Severity rating uses: %s" % mode_label())
    fleet_tools.init_backoffice()
    try:
        a2a.serve(HOST, BROKER_PORT, CARD, handle, {
            ("GET", "/"): route_dashboard, ("GET", "/dashboard"): route_dashboard,
            ("GET", "/api/state"): route_state, ("GET", "/api/samples"): route_samples,
            ("POST", "/api/demo/publish"): route_demo_publish, ("POST", "/api/demo/attack"): route_demo_attack})
    except KeyboardInterrupt:
        pass
