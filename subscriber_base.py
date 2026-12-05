"""
Shared code for the three subscriber agents.

Each subscriber is an A2A agent that:
  1. starts its own A2A server and publishes its Agent Card
  2. subscribes to its topics by sending A2A messages to the broker
  3. asks the broker to replay anything it missed while it was offline
  4. for every delivered event:
       - checks the delivery really came from the broker (broker API key)
       - skips duplicates and puts the event in its inbox
  5. one worker takes events from the inbox one at a time, in the order they arrived, so two
     events for the same vehicle are never handled at the same time. For each event it:
       - reads its memory of that vehicle and looks the vehicle and rental up (lookup tools)
       - asks the LLM (or its rules) what to do, and which of its tools to call
       - action guardrail: rules check the LLM's plan and add any tool call it must not skip
       - runs the tools, saves the decision to memory and publishes it on fleet.actions
"""
import json
import os
import queue
import re
import sqlite3
import threading
import time
from datetime import datetime

from config import ACTIONS_TOPIC, AGENT_KEYS, AGENTS, BROKER_ID, BROKER_URL, DATA_DIR, HOST
from common import a2a, fleet_tools
from common.llm import ask_llm_json, mode_label
from common.log import say

# How each tool reads in a decision, so an action is always a proper sentence.
TOOL_PHRASES = {
    "book_workshop": "book a workshop slot",
    "ground_vehicle": "take the vehicle off the road",
    "send_roadside_assistance": "send roadside assistance",
    "contact_driver": "call the driver",
    "find_fuel_station": "send the driver to the nearest fuel station",
    "arrange_replacement": "send a replacement vehicle",
    "flag_trip_for_review": "flag the trip for a safety review",
    "send_sms": "send the renter an SMS",
}
# Words that show an action already mentions a tool, so it is not repeated.
TOOL_WORDS = {
    "book_workshop": ("workshop", "service", "inspection"), "ground_vehicle": ("off the road", "ground"),
    "send_roadside_assistance": ("roadside",), "contact_driver": ("call", "contact"),
    "find_fuel_station": ("fuel",), "arrange_replacement": ("replacement",),
    "flag_trip_for_review": ("review", "flag"), "send_sms": ("sms", "message"),
}


class SubscriberAgent:
    def __init__(self, agent_id, color, role, rules_fn, required_tools_fn, own_event_types=None):
        cfg = AGENTS[agent_id]
        self.agent_id = agent_id
        self.key = AGENT_KEYS[agent_id]
        self.name = cfg["name"]
        self.port = cfg["port"]
        self.topics = cfg["topics"]
        self.url = "http://%s:%d" % (HOST, self.port)
        self.color = color
        self.role = role                            # job description used in the LLM prompt
        self.rules_fn = rules_fn                    # fallback: rules_fn(event, severity, history) -> dict
        self.required_tools_fn = required_tools_fn  # guardrail: tool calls this event must include
        self.own_event_types = own_event_types      # event types that are always this agent's job
        self.tools = fleet_tools.TOOLS_BY_AGENT[agent_id]
        self.lock = threading.Lock()
        self.last_seq = 0
        self.inbox = queue.Queue()
        self.failed_once = set()                    # only used by the fault-injection test
        self.db = sqlite3.connect(str(DATA_DIR / ("%s_memory.db" % agent_id)), check_same_thread=False)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.execute("""CREATE TABLE IF NOT EXISTS memory (
            event_id TEXT PRIMARY KEY, vehicle_id TEXT, event_type TEXT, severity TEXT,
            action TEXT, message TEXT, decided_by TEXT, ts TEXT,
            seq INTEGER, processed_at REAL, history_count INTEGER)""")
        # Events that were reserved but never finished (the agent stopped half-way) are forgotten,
        # so that the broker's replay can deliver them again.
        cur = self.db.execute("DELETE FROM memory WHERE action IS NULL")
        self.db.commit()
        if cur.rowcount:
            self.log("forgot %d unfinished event(s) from last time; replay will bring them back" % cur.rowcount,
                     "grey")
        fleet_tools.init_backoffice()

    def log(self, text, color=None):
        say(self.name, color or self.color, text)

    # ----------------------------------------------------------------- memory
    def already_seen(self, event_id):
        """Reserve the event_id. Returns True if it was handled before (duplicate)."""
        with self.lock:
            try:
                self.db.execute("INSERT INTO memory (event_id, ts) VALUES (?, ?)",
                                (event_id, datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
                self.db.commit()
                return False
            except sqlite3.IntegrityError:
                return True

    def forget_unfinished(self, event_id):
        with self.lock:
            self.db.execute("DELETE FROM memory WHERE event_id = ? AND action IS NULL", (event_id,))
            self.db.commit()

    def stored_decision(self, event_id):
        with self.lock:
            row = self.db.execute("SELECT vehicle_id, severity, action, message, decided_by FROM memory "
                                  "WHERE event_id = ? AND action IS NOT NULL", (event_id,)).fetchone()
        return row

    def vehicle_history(self, vehicle_id, exclude_event):
        with self.lock:
            rows = self.db.execute(
                "SELECT event_type, severity, action, ts FROM memory WHERE vehicle_id = ? AND event_id != ? "
                "AND action IS NOT NULL ORDER BY processed_at DESC LIMIT 5", (vehicle_id, exclude_event)).fetchall()
        return [{"event_type": r[0], "severity": r[1], "action": r[2], "time": r[3]} for r in rows]

    def remember(self, event, severity, decision, seq, history_count):
        with self.lock:
            self.db.execute(
                "UPDATE memory SET vehicle_id=?, event_type=?, severity=?, action=?, message=?, decided_by=?, "
                "seq=?, processed_at=?, history_count=? WHERE event_id=?",
                (event.get("vehicle_id"), event.get("event_type"), severity, decision["action"],
                 decision.get("message", ""), decision["decided_by"], seq, time.time(), history_count,
                 event["event_id"]))
            self.db.commit()

    # ----------------------------------------------------------------- A2A handler
    def handle(self, data, caller_key):
        op = data.get("operation")
        if op == "deliver_event":
            if caller_key != AGENT_KEYS[BROKER_ID]:
                self.log("rejected a delivery that did not come from the broker", "error")
                return {"status": "denied", "reason": "only the broker may deliver events"}
            event = data.get("event") or {}
            event_id = event.get("event_id", "?")
            if self.already_seen(event_id):
                done = self.stored_decision(event_id)
                if done:
                    # Already finished, but the broker never saw the decision (it was lost on the way):
                    # publish the stored decision again instead of doing the work twice.
                    self.log("duplicate %s: already handled, sending the stored decision again" % event_id, "grey")
                    threading.Thread(target=self.publish_action, daemon=True, args=(
                        event, done[1], {"action": done[2], "message": done[3], "decided_by": done[4]})).start()
                else:
                    self.log("duplicate %s skipped (already in the inbox)" % event_id, "grey")
                return {"status": "duplicate_ignored"}
            seq = int(data.get("seq") or 0)
            with self.lock:
                late = seq and seq < self.last_seq
                self.last_seq = max(self.last_seq, seq)
            if late and not data.get("replayed"):
                self.log("note: %s (seq %d) arrived after a newer event" % (event_id, seq), "grey")
            # Acknowledge at once so the broker is never kept waiting; the worker handles the inbox
            # in order. The broker only counts the event as finished when the decision arrives.
            self.inbox.put(data)
            return {"status": "received", "event_id": event_id, "seq": seq}
        if op == "status":
            with self.lock:
                count = self.db.execute("SELECT COUNT(*) FROM memory").fetchone()[0]
            return {"agent": self.name, "topics": self.topics, "events_in_memory": count}
        return {"status": "error", "reason": "unknown operation %s" % op}

    def worker(self):
        """Handle the inbox one event at a time, in the order the events arrived."""
        while True:
            data = self.inbox.get()
            try:
                self.safe_process(data)
            finally:
                self.inbox.task_done()

    def safe_process(self, data):
        event_id = (data.get("event") or {}).get("event_id")
        try:
            self.process(data)
        except Exception as exc:  # one bad event must not stop the agent
            self.log("could not finish %s: %s" % (event_id, exc), "error")
            # Undo the reservation and tell the broker, so the event is delivered again.
            self.forget_unfinished(event_id)
            try:
                a2a.send_message(BROKER_URL, {"operation": "nack", "agent_id": self.agent_id, "event_id": event_id,
                                              "reason": str(exc)[:200]}, api_key=self.key)
            except Exception as nack_exc:
                self.log("could not report the failure to the broker: %s" % nack_exc, "error")

    def process(self, data):
        event, severity = data["event"], data.get("severity", "low")
        vehicle = event.get("vehicle_id", "?")
        if (os.environ.get("FLEET_FAULT_INJECTION") == "1" and event.get("simulate_failure")
                and event.get("event_id") not in self.failed_once):
            self.failed_once.add(event.get("event_id"))  # test only: fail the first attempt on purpose
            raise RuntimeError("simulated crash while handling the event")
        tag = " (replayed)" if data.get("replayed") else ""
        self.log("received %s %s for %s via %s, severity %s, seq %s%s" % (
            event.get("event_id"), event.get("event_type"), vehicle,
            ", ".join(data.get("matched_topics", [data.get("topic")])), severity.upper(), data.get("seq"), tag))

        history = self.vehicle_history(vehicle, event.get("event_id"))
        if history:
            self.log("  memory: %d earlier record(s) for %s" % (len(history), vehicle), "grey")
        context = {"vehicle": fleet_tools.lookup_vehicle(vehicle), "rental": fleet_tools.lookup_rental(vehicle)}

        decision = self.decide(event, severity, data.get("severity_reason", ""), history, context)
        self.log("  DECISION (%s): %s" % (decision["decided_by"], decision["action"]))
        results = []
        for call in decision.get("tool_calls", []):
            ok, args = fleet_tools.validate_call(self.agent_id, call["tool"], call.get("args"), severity)
            if not ok:
                self.log("  tool call rejected: %s" % args, "grey")
                continue
            result = fleet_tools.run_tool(self.agent_id, event, call["tool"], args)
            if result is not None:
                results.append({"tool": call["tool"], "result": result})
                self.log("  tool %s -> %s" % (call["tool"], result))
        decision["tool_results"] = results
        if decision.get("message"):
            self.log("  message: %s" % decision["message"])
        self.remember(event, severity, decision, int(data.get("seq") or 0), len(history))
        self.publish_action(event, severity, decision)

    # ----------------------------------------------------------------- deciding
    def decide(self, event, severity, severity_reason, history, context):
        tool_list = "\n".join("- %s: %s" % (n, d) for n, d in self.tools.items())
        system = (
            "You are the %s in a vehicle rental company's fleet monitoring system. %s\n"
            "You get one telematics event, what the back office knows about the vehicle and its rental, "
            "and your memory of earlier events for the same vehicle. Decide ONE concrete action that is your "
            "job and call the tools you need to carry it out. Your tools:\n%s\n"
            "The action is a short plain sentence starting with a verb, for example 'Call the driver and "
            "flag the trip for a safety review'. It is NOT a tool name and has no underscores. "
            "If the event is not your job, the action is 'No action needed', tool_calls is empty and the "
            "message says why. If memory shows the same kind of event for this vehicle before, say so and "
            "escalate. Reply only with JSON: {\"action\": \"...\", \"message\": \"one or two sentences "
            "(for the customer agent: the SMS text)\", \"priority\": \"low|medium|high\", "
            "\"tool_calls\": [{\"tool\": \"name\", \"args\": {...}}]}"
        ) % (self.name, self.role, tool_list)
        user = json.dumps({"event": event, "severity": severity, "severity_reason": severity_reason,
                           "back_office": context, "memory_for_this_vehicle": history}, indent=1)
        answer = ask_llm_json(system, user)
        if answer and answer.get("action"):
            decision = {"action": str(answer["action"]), "message": str(answer.get("message", "")),
                        "priority": str(answer.get("priority", severity)), "decided_by": "groq",
                        "tool_calls": self._clean_calls(answer.get("tool_calls"), severity)}
            problem = self.check_action(event, severity, decision["action"])
            if problem:
                self.log("  action check: LLM said '%s' (%s); using rules instead" % (decision["action"], problem),
                         "grey")
                decision = self.rules_fn(event, severity, history, context)
                decision["decided_by"] = "groq + action check"
        else:
            decision = self.rules_fn(event, severity, history, context)
            decision["decided_by"] = "rules"
        decision.setdefault("tool_calls", [])
        return self.enforce_required_tools(event, severity, history, decision)

    def _clean_calls(self, calls, severity):
        """Keep only tool calls that pass validation: this agent's tools, known arguments, sensible
        values, and safety-critical tools only for events serious enough to need them."""
        out = []
        for c in calls if isinstance(calls, list) else []:
            if not isinstance(c, dict):
                continue
            ok, result = fleet_tools.validate_call(self.agent_id, c.get("tool"), c.get("args"), severity)
            if ok:
                out.append({"tool": c["tool"], "args": result})
            else:
                self.log("  tool call rejected: %s" % result, "grey")
        return out

    def check_action(self, event, severity, action):
        """Rule checks on the LLM's action. Returns a reason, or None if the action is fine."""
        text = action.lower()
        mine = self.own_event_types is None or event.get("event_type") in self.own_event_types
        if mine and ("no action" in text or text.startswith("none")):
            return "this event is this agent's own responsibility"
        if severity == "high" and "routine" in text:
            return "a routine action is too weak for a HIGH-severity event"
        return None

    def enforce_required_tools(self, event, severity, history, decision):
        """Guardrail on actions: some events must lead to a real tool call, whatever the LLM said."""
        have = {c["tool"] for c in decision["tool_calls"]}
        added = []
        for tool, args in self.required_tools_fn(event, severity, history, decision):
            if tool not in have:
                decision["tool_calls"].append({"tool": tool, "args": args})
                have.add(tool)
                added.append(tool)
                if decision["decided_by"] != "rules":
                    self.log("  guardrail: added required tool %s" % tool, "grey")
                    if "guardrail" not in decision["decided_by"]:
                        decision["decided_by"] += " + guardrail"
        # The action text must match what is actually done: if the LLM wrote a bare tool name, or
        # said 'no action' while tools are being run, describe the tool calls in a sentence instead.
        action = decision["action"].strip()
        tool_like = bool(re.fullmatch(r"[A-Za-z_]+", action)) or "_" in action
        if decision["tool_calls"] and (tool_like or "no action" in action.lower()):
            phrases = []
            for c in decision["tool_calls"]:
                ph = TOOL_PHRASES.get(c["tool"], c["tool"].replace("_", " "))
                if ph not in phrases:
                    phrases.append(ph)
            text = phrases[0] if len(phrases) == 1 else ", ".join(phrases[:-1]) + " and " + phrases[-1]
            decision["action"] = text[0].upper() + text[1:]
        elif tool_like:
            decision["action"] = action.replace("_", " ").capitalize()
        elif added and decision["decided_by"] != "rules":
            low = action.lower()
            extra = [TOOL_PHRASES.get(t, t.replace("_", " ")) for t in added
                     if not any(w in low for w in TOOL_WORDS.get(t, ()))]
            if extra:
                decision["action"] = "%s; also %s" % (action.rstrip("."), " and ".join(extra))
        return decision

    def publish_action(self, event, severity, decision):
        """Subscribers are publishers too: the decision goes back to the broker."""
        action_event = {
            "event_id": "ACT-%s-%s" % (event.get("event_id"), self.agent_id),
            "in_reply_to": event.get("event_id"),
            "vehicle_id": event.get("vehicle_id"),
            "agent": self.name,
            "action": decision["action"],
            "message": decision.get("message", ""),
            "tools_used": decision.get("tool_results", []),
            "severity": severity,
            "decided_by": decision["decided_by"],
        }
        try:
            a2a.send_message(BROKER_URL, {"operation": "publish", "agent_id": self.agent_id,
                                          "topic": ACTIONS_TOPIC, "event": action_event}, api_key=self.key)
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
                                                  "topic": topic, "callback_url": self.url}, api_key=self.key)
            self.log("subscribe %s -> %s" % (topic, reply.get("status")))
        reply = a2a.send_message(BROKER_URL, {"operation": "replay", "agent_id": self.agent_id}, api_key=self.key)
        if reply.get("replaying"):
            self.log("catching up on %d missed event(s)" % reply["replaying"])

    def run(self):
        card = a2a.make_agent_card(
            self.name, self.role, self.url,
            [("deliver_event", "Receive event", "Receives fleet events delivered by the PubSub broker"),
             ("status", "Status", "Reports subscriptions and memory size")])
        threading.Thread(target=self.worker, daemon=True).start()
        a2a.serve_in_background(HOST, self.port, card, self.handle)
        for _ in range(40):  # wait until this agent's server answers before subscribing
            try:
                a2a.get_agent_card(self.url, timeout=1)
                break
            except Exception:
                time.sleep(0.25)
        self.log("running at %s | decisions use %s" % (self.url, mode_label()))
        self.connect_to_broker()
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            pass
