"""
Telematics Agent (the publisher).

Plays the role of the vehicles' tracking devices: it publishes events to topics on the broker.
It never knows which agents will receive them - it only knows the topic.

    python publisher_agent.py            interactive menu (best for the live demo)
    python publisher_agent.py --all      publish every sample event, 3 seconds apart
    python publisher_agent.py --event 3  publish sample event number 3
"""
import argparse
import json
import time

from config import AGENT_KEYS, BROKER_URL, PUBLISHER_ID, ROOT
from common import a2a
from common.log import say

NAME = "Telematics Agent"
SAMPLES = json.loads((ROOT / "events" / "sample_events.json").read_text(encoding="utf-8"))


def log(text, color="telematics"):
    say(NAME, color, text)


def publish(sample):
    event = dict(sample["event"])
    event.setdefault("timestamp", time.strftime("%Y-%m-%dT%H:%M:%S"))
    log("publishing %s %s on %s" % (event["event_id"], event["event_type"], sample["topic"]))
    reply = a2a.send_message(BROKER_URL, {"operation": "publish", "agent_id": PUBLISHER_ID,
                                          "topic": sample["topic"], "event": event},
                             api_key=AGENT_KEYS[PUBLISHER_ID])
    status = reply.get("status")
    if status == "published":
        log("  broker: seq %s, severity %s, routed to %s, delivered to %s" % (
            reply["seq"], reply["severity"].upper(), ", ".join(reply["routed_to"]), ", ".join(reply["recipients"]) or "nobody"))
    else:
        log("  broker: %s %s" % (status, reply.get("reason", "")), "error")
    return reply


def menu():
    card = a2a.get_agent_card(BROKER_URL)
    log("connected to '%s' (found via its Agent Card)" % card["name"])
    while True:
        print()
        for i, s in enumerate(SAMPLES, 1):
            print("  %d. %s" % (i, s["label"]))
        print("  a. publish all   q. quit")
        choice = input("Choose an event to publish: ").strip().lower()
        if choice == "q":
            return
        if choice == "a":
            for s in SAMPLES:
                publish(s)
                time.sleep(3)
        elif choice.isdigit() and 1 <= int(choice) <= len(SAMPLES):
            publish(SAMPLES[int(choice) - 1])
        time.sleep(1.5)  # give the subscribers a moment to print their decisions


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Telematics publisher agent")
    parser.add_argument("--all", action="store_true", help="publish every sample event")
    parser.add_argument("--event", type=int, help="publish one sample event by number")
    parser.add_argument("--delay", type=float, default=3.0, help="seconds between events with --all")
    args = parser.parse_args()
    if args.all:
        for s in SAMPLES:
            publish(s)
            time.sleep(args.delay)
    elif args.event:
        publish(SAMPLES[args.event - 1])
    else:
        menu()
