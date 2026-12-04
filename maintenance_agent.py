"""Maintenance Agent (port 8001) - subscribes to fleet.maintenance and fleet.priority."""
from subscriber_base import SubscriberAgent

ROLE = ("You look after the vehicles' mechanical health: you book services, order workshop "
        "inspections and take unsafe vehicles off the road. Driving behaviour (speeding, braking) and fuel "
        "are the Dispatch Agent's job, not yours, unless they point to a mechanical fault.")
OWN = ["ENGINE_WARNING", "LOW_TYRE_PRESSURE", "SERVICE_DUE"]


def required_tools(event, severity, history, decision):
    """Tool calls the guardrail always adds for this agent, whatever the LLM decided."""
    etype = event.get("event_type")
    if etype == "ENGINE_WARNING" and severity == "high":
        return [("ground_vehicle", {"reason": "engine overheating"}), ("book_workshop", {"urgency": "urgent"})]
    if etype == "LOW_TYRE_PRESSURE" and severity == "high":
        return [("send_roadside_assistance", {"issue": "tyre pressure %s psi" % event.get("tyre_pressure_psi")})]
    if etype == "SERVICE_DUE":
        return [("book_workshop", {"urgency": "routine"})]
    return []


def rules(event, severity, history, context):
    etype = event.get("event_type")
    repeats = sum(1 for h in history if h["event_type"] == etype)
    if etype == "ENGINE_WARNING":
        action = "Take vehicle off the road and book an urgent workshop inspection"
        if repeats:
            action = "Repeat engine fault: ground the vehicle and escalate to the workshop manager"
    elif etype == "LOW_TYRE_PRESSURE":
        action = "Send roadside assistance to check and inflate or replace the tyre"
    elif etype == "SERVICE_DUE":
        action = "Book a routine service in the next free workshop slot"
    else:
        action = "No workshop action needed; logged against the vehicle record"
    return {"action": action, "message": "", "priority": severity,
            "tool_calls": [{"tool": t, "args": a} for t, a in required_tools(event, severity, history, None)]}


if __name__ == "__main__":
    SubscriberAgent("maintenance_agent", "maintenance", ROLE, rules, required_tools, own_event_types=OWN).run()
