"""Customer Notification Agent (port 8003) - subscribes only to fleet.priority."""
from subscriber_base import SubscriberAgent

ROLE = ("You keep rental customers informed. You only see high-severity events. Write a short, calm, "
        "polite message to the customer who is renting the vehicle, telling them what is happening "
        "and what the company is doing. Never blame the customer.")


def rules(event, severity, history):
    customer = event.get("customer", "Customer")
    vehicle = event.get("vehicle_id")
    etype = event.get("event_type", "").replace("_", " ").lower()
    if event.get("event_type") == "OVERSPEED":
        msg = ("Dear %s, our system recorded high speed on vehicle %s. For your safety, please keep to the "
               "speed limit. Our team may contact you shortly." % (customer, vehicle))
    else:
        msg = ("Dear %s, we detected a %s on vehicle %s. Please stop safely when possible; our team is "
               "arranging help and will contact you shortly." % (customer, etype, vehicle))
    return {"action": "Send SMS to %s" % customer, "message": msg, "priority": severity}


if __name__ == "__main__":
    SubscriberAgent("customer_agent", "customer", ROLE, rules, own_event_types=None).run()
