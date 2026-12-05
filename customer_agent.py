"""Customer Notification Agent (port 8003) - subscribes only to fleet.priority."""
from subscriber_base import SubscriberAgent

ROLE = ("You keep rental customers informed. You only see high-severity events. Write a short, calm, "
        "polite SMS to the customer who is renting the vehicle, telling them what is happening "
        "and what the company is doing, and send it with send_sms. Never blame the customer.")


def default_text(event):
    customer = event.get("customer", "Customer")
    vehicle = event.get("vehicle_id")
    etype = event.get("event_type", "").replace("_", " ").lower()
    if event.get("event_type") == "OVERSPEED":
        return ("Dear %s, our system recorded high speed on vehicle %s. For your safety, please keep to the "
                "speed limit. Our team may contact you shortly." % (customer, vehicle))
    return ("Dear %s, our system picked up a problem on vehicle %s (%s). Please stop safely when possible; "
            "our team is arranging help and will contact you shortly." % (customer, vehicle, etype))


def required_tools(event, severity, history, decision):
    """Every high-severity event must end with an SMS to the renter."""
    if severity != "high":
        return []
    text = (decision or {}).get("message") or ""
    if not 10 <= len(text) <= 320:  # the SMS tool only accepts 10-320 characters
        text = default_text(event)
    return [("send_sms", {"text": text})]


def rules(event, severity, history, context):
    msg = default_text(event)
    return {"action": "Send SMS to %s" % event.get("customer", "the renter"), "message": msg,
            "priority": severity, "tool_calls": [{"tool": "send_sms", "args": {"text": msg}}]}


if __name__ == "__main__":
    SubscriberAgent("customer_agent", "customer", ROLE, rules, required_tools, own_event_types=None).run()
