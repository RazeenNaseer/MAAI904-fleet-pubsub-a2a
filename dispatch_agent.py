"""Dispatch Agent (port 8002) - subscribes to fleet.safety, fleet.fuel and fleet.priority."""
from subscriber_base import SubscriberAgent

ROLE = ("You manage drivers and trips: you contact drivers about unsafe driving, route them to "
        "fuel stations, and arrange replacement vehicles when a vehicle cannot continue. Repairs are the "
        "Maintenance Agent's job and customer messages are the Customer Agent's job; you deal with the driver "
        "and the trip. Speeding, harsh braking and low fuel are ALWAYS your job: never answer 'No action "
        "needed' for them.")
OWN = ["OVERSPEED", "HARSH_BRAKING", "LOW_FUEL"]


def required_tools(event, severity, history, decision):
    etype = event.get("event_type")
    repeats = sum(1 for h in history if h["event_type"] == etype)
    if etype == "OVERSPEED":
        calls = [("contact_driver", {"note": "recorded %s km/h where the limit is %s km/h, please slow down" % (
            event.get("speed_kmh"), event.get("speed_limit_kmh"))})]
        if repeats or severity == "high":
            calls.append(("flag_trip_for_review", {"reason": "repeat overspeeding" if repeats else "severe overspeeding"}))
        return calls
    if etype == "HARSH_BRAKING":
        return [("contact_driver", {"note": "harsh braking detected, safe-driving reminder"})]
    if etype == "LOW_FUEL":
        return [("find_fuel_station", {})]
    if etype in ("ENGINE_WARNING", "LOW_TYRE_PRESSURE") and severity == "high":
        return [("arrange_replacement", {})]
    return []


def rules(event, severity, history, context):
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
    return {"action": action, "message": "", "priority": severity,
            "tool_calls": [{"tool": t, "args": a} for t, a in required_tools(event, severity, history, None)]}


if __name__ == "__main__":
    SubscriberAgent("dispatch_agent", "dispatch", ROLE, rules, required_tools, own_event_types=OWN).run()
