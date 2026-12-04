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
BROKER_ID = "broker"

# Each agent's own API key. The agent sends it in the X-API-Key header of every A2A request
# and the broker checks it belongs to the agent_id written in the message, so one agent cannot
# pretend to be another. The defaults are for the local demo only; set FLEET_KEY_<AGENT_ID>
# environment variables (or lines in .env) to use your own.
_DEFAULT_KEYS = {
    BROKER_ID: "demo-key-broker-4f1c",
    PUBLISHER_ID: "demo-key-telematics-9a2e",
    "maintenance_agent": "demo-key-maintenance-31bd",
    "dispatch_agent": "demo-key-dispatch-c7e0",
    "customer_agent": "demo-key-customer-58aa",
}


def _load_env_file():
    """Read KEY=VALUE lines from .env so keys can be set without exporting them by hand."""
    env_path = ROOT / ".env"
    if not env_path.exists():
        return
    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


_load_env_file()
AGENT_KEYS = {aid: os.environ.get("FLEET_KEY_" + aid.upper(), key) for aid, key in _DEFAULT_KEYS.items()}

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

# Shared "back office" database the agents' tools work on (vehicles, rentals, bookings, SMS outbox).
FLEET_DB = DATA_DIR / "fleet_backoffice.db"
