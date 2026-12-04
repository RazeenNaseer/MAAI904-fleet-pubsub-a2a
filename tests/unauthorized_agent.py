"""
Security demo: an unknown 'marketing_agent' tries to
  1. subscribe to fleet.priority (private, high-severity data)  -> denied (it has no key)
  2. publish a fake event to fleet.safety                        -> denied (it has no key)
  3. pretend to be the Telematics Agent with a guessed key       -> denied (key does not match)
  4. deliver a fake event straight to the Dispatch Agent         -> denied (only the broker may deliver)

Run from the project folder:  python tests/unauthorized_agent.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config import AGENTS, BROKER_URL, HOST, PUBLISHER_ID  # noqa: E402
from common import a2a  # noqa: E402
from common.log import say  # noqa: E402

NAME = "Marketing Agent (unauthorised)"


def attempt(description, url, data, key=""):
    try:
        reply = a2a.send_message(url, data, api_key=key)
    except Exception as exc:
        reply = {"status": "error", "reason": str(exc)}
    say(NAME, "error", "%s -> %s: %s" % (description, reply.get("status"), reply.get("reason", "")))
    return reply


if __name__ == "__main__":
    attempt("subscribe to fleet.priority", BROKER_URL,
            {"operation": "subscribe", "agent_id": "marketing_agent", "topic": "fleet.priority",
             "callback_url": "http://127.0.0.1:8009"})
    attempt("publish a fake overspeed event", BROKER_URL,
            {"operation": "publish", "agent_id": "marketing_agent", "topic": "fleet.safety",
             "event": {"event_id": "FAKE-1", "event_type": "OVERSPEED", "vehicle_id": "V-999"}})
    attempt("pretend to be the Telematics Agent", BROKER_URL,
            {"operation": "publish", "agent_id": PUBLISHER_ID, "topic": "fleet.safety",
             "event": {"event_id": "SPOOF-1", "event_type": "OVERSPEED", "vehicle_id": "V-999"}},
            key="guessed-key-123")
    attempt("deliver a fake event straight to the Dispatch Agent",
            "http://%s:%d" % (HOST, AGENTS["dispatch_agent"]["port"]),
            {"operation": "deliver_event", "severity": "high",
             "event": {"event_id": "FAKE-2", "event_type": "OVERSPEED", "vehicle_id": "V-999"}})
