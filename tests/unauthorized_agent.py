"""
Security demo: an unknown 'marketing_agent' tries to
  1. subscribe to fleet.priority (private, high-severity data)  -> denied
  2. publish a fake event to fleet.safety                        -> denied
  3. publish straight to fleet.priority                          -> denied (only the broker fills it)

Run from the project folder:  python tests/unauthorized_agent.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config import BROKER_URL  # noqa: E402
from common import a2a  # noqa: E402
from common.log import say  # noqa: E402

NAME = "Marketing Agent (unauthorised)"


def attempt(description, data):
    reply = a2a.send_message(BROKER_URL, data)
    say(NAME, "error", "%s -> %s: %s" % (description, reply.get("status"), reply.get("reason", "")))


attempt("subscribe to fleet.priority",
        {"operation": "subscribe", "agent_id": "marketing_agent", "topic": "fleet.priority",
         "callback_url": "http://127.0.0.1:8009"})
attempt("publish a fake overspeed event",
        {"operation": "publish", "agent_id": "marketing_agent", "topic": "fleet.safety",
         "event": {"event_id": "FAKE-1", "event_type": "OVERSPEED", "vehicle_id": "V-999"}})
attempt("publish straight to fleet.priority",
        {"operation": "publish", "agent_id": "marketing_agent", "topic": "fleet.priority",
         "event": {"event_id": "FAKE-2", "event_type": "ENGINE_WARNING", "vehicle_id": "V-999"}})
