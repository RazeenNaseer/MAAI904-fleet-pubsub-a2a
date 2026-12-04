"""
Central configuration for the Fleet Monitoring Pub/Sub system.

Everything that describes "who talks to whom" lives here:
ports, topics, which agent subscribes to what, and the access rules.
"""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DATA_DIR = Path(os.environ.get("FLEET_DATA_DIR", ROOT / "data"))
DATA_DIR.mkdir(parents=True, exist_ok=True)

HOST = "127.0.0.1"
BROKER_PORT = 8000
BROKER_URL = "http://%s:%d" % (HOST, BROKER_PORT)

# The broker's own smart-routing topic: high-severity events are copied here.
PRIORITY_TOPIC = "fleet.priority"
ACTIONS_TOPIC = "fleet.actions"

# Every topic the broker knows about.
TOPICS = {
    "fleet.maintenance": "Service due, engine warnings, tyre pressure",
    "fleet.safety": "Overspeeding and harsh braking",
    "fleet.fuel": "Low fuel alerts",
    PRIORITY_TOPIC: "High-severity events (filled automatically by the broker's smart routing)",
    ACTIONS_TOPIC: "Decisions published back by the subscriber agents",
}

# The three subscriber agents: port, display name and the topics they subscribe to.
AGENTS = {
    "maintenance_agent": {
        "name": "Maintenance Agent",
        "port": 8001,
        "topics": ["fleet.maintenance", PRIORITY_TOPIC],
    },
    "dispatch_agent": {
        "name": "Dispatch Agent",
        "port": 8002,
        "topics": ["fleet.safety", "fleet.fuel", PRIORITY_TOPIC],
    },
    "customer_agent": {
        "name": "Customer Notification Agent",
        "port": 8003,
        "topics": [PRIORITY_TOPIC],
    },
}

PUBLISHER_ID = "telematics_agent"

# Access control: who may SUBSCRIBE to a topic (topics not listed are open to any agent).
SUBSCRIBE_ACL = {
    PRIORITY_TOPIC: ["maintenance_agent", "dispatch_agent", "customer_agent"],
}

# Access control: who may PUBLISH to a topic. Nobody may publish to fleet.priority directly:
# only the broker fills it, through smart routing.
PUBLISH_ACL = {
    "fleet.maintenance": [PUBLISHER_ID],
    "fleet.safety": [PUBLISHER_ID],
    "fleet.fuel": [PUBLISHER_ID],
    PRIORITY_TOPIC: [],
    ACTIONS_TOPIC: list(AGENTS.keys()),
}

# How many times the broker retries a delivery before marking it failed.
DELIVERY_ATTEMPTS = 3
