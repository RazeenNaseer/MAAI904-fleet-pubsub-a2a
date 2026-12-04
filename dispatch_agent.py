"""Dispatch Agent (port 8002) - subscribes to fleet.safety, fleet.fuel and fleet.priority."""
from subscriber_base import SubscriberAgent

ROLE = ("You manage drivers and trips: you contact drivers about unsafe driving, route them to "
        "fuel stations, and arrange replacement vehicles when a vehicle cannot continue. Repairs are the "
        "Maintenance Agent's job and customer messages are the Customer Agent's job; you deal with the driver and the trip. "
        "Speeding, harsh braking and low fuel are ALWAYS your job: never answer 'No action needed' for them.")


def rules(event, severity, history):
    etype = event.get("event_type")
    repeats = sum(1 for h in history if h["event_type"] == etype)
    if etype == "OVERSPEED":
        action = "Call the driver to slow down and flag the trip for safety review"
        if repeats:
            action = "Repeat overspeeding (%d earlier): suspend driver's next booking pending review" % repeats
    elif etype == "HARSH_BRAKING":
        action = "Send the driver a safe-driving reminder"
    elif etype == "LOW_FUEL":
        action = "Route the driver to the nearest fuel station"
    elif severity == "high":
        action = "Arrange a replacement vehicle for the current trip"
    else:
        action = "No dispatch action needed"
    return {"action": action, "message": "",
            "priority": severity}


if __name__ == "__main__":
    SubscriberAgent("dispatch_agent", "dispatch", ROLE, rules, own_event_types=["OVERSPEED", "HARSH_BRAKING", "LOW_FUEL"]).run()
