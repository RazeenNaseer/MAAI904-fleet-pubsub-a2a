"""
Shared code for the three subscriber agents.

Each subscriber is an A2A agent that:
  1. starts its own A2A server and publishes its Agent Card
  2. subscribes to its topics by sending A2A messages to the broker
  3. asks the broker to replay anything it missed while offline
  4. for every delivered event: skips duplicates, reads its memory of that vehicle,
     asks the LLM (or its rules) what to do, saves the decision to memory, and
     publishes the decision back to the broker on the fleet.actions topic
"""
import json
import sqlite3
import threading
import time
from datetime import datetime

from config import ACTIONS_TOPIC, AGENTS, BROKER_URL, DATA_DIR, HOST
from common import a2a
from common.llm import ask_llm_json, mode_label
from common.log import say


class SubscriberAgent:
    def __init__(self, agent_id, color, role, rules_fn, own_event_types=None):
        cfg = AGENTS[agent_id]
        self.agent_id = agent_id
        self.name = cfg["name"]
        self.port = cfg["port"]
        self.topics = cfg["topics"]
        self.url = "http://%s:%d" % (HOST, self.port)
        self.color = color
        self.role = role            # plain-English job description used in the LLM prompt
        self.rules_fn = rules_fn    # fallback: rules_fn(event, severity, history) -> dict
        # Event types this agent is always responsible for (None = every event it receives).
        self.own_event_types = own_event_types
        self.lock = threading.Lock()
        self.db = sqlite3.connect(str(DATA_DIR / ("%s_memory.db" % agent_id)), check_same_thread=False)
        self.db.execute("""CREATE TABLE IF NOT EXISTS memory (
            event_id TEXT PRIMARY KEY, vehicle_id TEXT, event_type TEXT, severity TEXT,
            action TEXT, message TEXT, decided_by TEXT, ts TEXT)""")
        self.db.commit()

    def log(self, text, color=None):
        say(self.name, color or self.color, text)

    # ----------------------------------------------------------------- memory
    def already_seen(self, event_id):
        """Reserve the event_id. Returns True if it was processed before (duplicate)."""
        with self.lock:
            try:
                self.db.execute("INSERT INTO memory (event_id, ts) VALUES (?, ?)",
                                (event_id, datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
                self.db.commit()
                return False
            except sqlite3.IntegrityError:
                return True

    def vehicle_history(self, vehicle_id, exclude_event):
        with self.lock:
            rows = self.db.execute(
                "SELECT event_type, severity, action, ts FROM memory WHERE vehicle_id = ? AND event_id != ? "
                "AND action IS NOT NULL ORDER BY ts DESC LIMIT 5", (vehicle_id, exclude_event)).fetchall()
        return [{"event_type": r[0], "severity": r[1], "action": r[2], "time": r[3]} for r in rows]

    def remember(self, event, severity, decision):
        with self.lock:
            self.db.execute(
                "UPDATE memory SET vehicle_id=?, event_type=?, severity=?, action=?, message=?, decided_by=? "
                "WHERE event_id=?",
                (event.get("vehicle_id"), event.get("event_type"), severity, decision["action"],
                 decision.get("message", ""), decision["decided_by"], event["event_id"]))
            self.db.commit()

    # ----------------------------------------------------------------- A2A handler
    def handle(self, data):
        op = data.get("operation")
        if op == "deliver_event":
            event = data.get("event") or {}
            event_id = event.get("event_id", "?")
            if self.already_seen(event_id):
                self.log("duplicate %s skipped (already handled)" % event_id, "grey")
                return {"status": "duplicate_ignored"}
            # Acknowledge at once; think in the background (asynchronous Pub/Sub delivery).
            threading.Thread(target=self.process, args=(data,), daemon=True).start()
            return {"status": "received", "event_id": event_id}
        if op == "status":
            with self.lock:
                count = self.db.execute("SELECT COUNT(*) FROM memory").fetchone()[0]
            return {"agent": self.name, "topics": self.topics, "events_in_memory": count}
        return {"status": "error", "reason": "unknown operation %s" % op}

    def process(self, data):
        event, severity = data["event"], data.get("severity", "low")
        vehicle = event.get("vehicle_id", "?")
        tag = " (replayed)" if data.get("replayed") else ""
        self.log("received %s %s for %s via %s, severity %s%s" % (
            event.get("event_id"), event.get("event_type"), vehicle,
            ", ".join(data.get("matched_topics", [data.get("topic")])), severity.upper(), tag))

        history = self.vehicle_history(vehicle, event.get("event_id"))
        if history:
            self.log("  memory: %d earlier record(s) for %s" % (len(history), vehicle), "grey")

        decision = self.decide(event, severity, data.get("severity_reason", ""), history)
        self.log("  DECISION (%s): %s" % (decision["decided_by"], decision["action"]))
        if decision.get("message"):
            self.log("  message: %s" % decision["message"])
        self.remember(event, severity, decision)
        self.publish_action(event, severity, decision)

    def decide(self, event, severity, severity_reason, history):
        system = (
            "You are the %s in a vehicle rental company's fleet monitoring system. %s "
            "You receive one telematics event plus your memory of earlier events for the same vehicle. "
            "Decide ONE concrete action that is your job. Write the action as a short plain-English sentence "
            "starting with a verb, without underscores (for example 'Book a routine service this week'). "
            "If the event is not your responsibility, the action is 'No action needed' and the message says why. "
            "If your memory shows the same kind of event for this vehicle before, say so and escalate. "
            "Reply only with JSON: {\"action\": \"...\", \"message\": \"one or two sentences "
            "(for the customer agent: the message to send the customer)\", \"priority\": \"low|medium|high\"}"
        ) % (self.name, self.role)
        user = json.dumps({"event": event, "severity": severity, "severity_reason": severity_reason,
                           "memory_for_this_vehicle": history}, indent=1)
        answer = ask_llm_json(system, user)
        if answer and answer.get("action"):
            decision = {"action": str(answer["action"]), "message": str(answer.get("message", "")),
                        "priority": str(answer.get("priority", severity)), "decided_by": "groq"}
            problem = self.check_action(event, severity, decision["action"])
            if not problem:
                return decision
            # Action guardrail: the LLM's action is not acceptable, so the agent's rules decide.
            self.log("  action check: LLM said '%s' (%s); using rules instead" % (decision["action"], problem), "grey")
            result = self.rules_fn(event, severity, history)
            result["decided_by"] = "groq + action check"
            return result
        result = self.rules_fn(event, severity, history)
        result["decided_by"] = "rules"
        return result

    def check_action(self, event, severity, action):
        """Rule checks on the LLM's action (the action guardrail). Returns a reason, or None if fine."""
        text = action.lower()
        mine = self.own_event_types is None or event.get("event_type") in self.own_event_types
        if mine and ("no action" in text or text.startswith("none")):
            return "this event is this agent's own responsibility"
        if severity == "high" and "routine" in text:
            return "a routine action is too weak for a HIGH-severity event"
        return None

    def publish_action(self, event, severity, decision):
        """Subscribers are publishers too: the decision goes back to the broker."""
        action_event = {
            "event_id": "ACT-%s-%s" % (event.get("event_id"), self.agent_id),
            "in_reply_to": event.get("event_id"),
            "vehicle_id": event.get("vehicle_id"),
            "agent": self.name,
            "action": decision["action"],
            "message": decision.get("message", ""),
            "severity": severity,
            "decided_by": decision["decided_by"],
        }
        try:
            a2a.send_message(BROKER_URL, {"operation": "publish", "agent_id": self.agent_id,
                                          "topic": ACTIONS_TOPIC, "event": action_event})
        except Exception as exc:
            self.log("could not publish action: %s" % exc, "error")

    # ----------------------------------------------------------------- startup
    def connect_to_broker(self):
        """Discover the broker via its Agent Card, subscribe to topics, then ask for a replay."""
        for _ in range(30):
            try:
                card = a2a.get_agent_card(BROKER_URL)
                break
            except Exception:
                time.sleep(1)
        else:
            self.log("broker not reachable at %s" % BROKER_URL, "error")
            return
        self.log("found '%s' via its Agent Card" % card["name"])
        for topic in self.topics:
            reply = a2a.send_message(BROKER_URL, {"operation": "subscribe", "agent_id": self.agent_id,
                                                  "topic": topic, "callback_url": self.url})
            self.log("subscribe %s -> %s" % (topic, reply.get("status")))
        reply = a2a.send_message(BROKER_URL, {"operation": "replay", "agent_id": self.agent_id})
        if reply.get("replaying"):
            self.log("catching up on %d missed event(s)" % reply["replaying"])

    def run(self):
        card = a2a.make_agent_card(
            self.name, self.role, self.url,
            [("deliver_event", "Receive event", "Receives fleet events delivered by the PubSub broker"),
             ("status", "Status", "Reports subscriptions and memory size")])
        server = threading.Thread(target=a2a.serve, args=(HOST, self.port, card, self.handle), daemon=True)
        server.start()
        self.log("running at %s | decisions use %s" % (self.url, mode_label()))
        time.sleep(0.5)
        self.connect_to_broker()
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            pass
