"""
The agents' tools: a small "back office" for the rental company, kept in SQLite.

Agents do not only talk: they look things up and change things through these tools.
  * lookup tools give the LLM real context (who is renting the car, where it is, its history)
  * action tools change the back office (book the workshop, ground a car, send an SMS ...)

Each agent may only use the tools in its own list (TOOLS_BY_AGENT). Every tool call is
written to the tool_log table so the dashboard can show what each agent actually did.
"""
import json
import sqlite3
import threading
import time
from datetime import datetime, timedelta

from config import FLEET_DB

_lock = threading.Lock()

VEHICLES = [
    # id, model, plate, odometer_km, last_service, status
    ("V-101", "Toyota Hiace", "DXB K 48213", 98400, "2026-06-02", "on rental"),
    ("V-205", "Nissan Patrol", "DXB M 11907", 61250, "2026-09-14", "on rental"),
    ("V-310", "Toyota Camry", "DXB A 73560", 43890, "2026-10-01", "on rental"),
    ("V-412", "Kia Sportage", "DXB R 20488", 72110, "2026-07-21", "on rental"),
    ("V-520", "Toyota Camry", "DXB A 90314", 18200, "2026-11-10", "available"),
    ("V-533", "Nissan Patrol", "DXB M 55071", 25900, "2026-11-02", "available"),
    ("V-547", "Toyota Hiace", "DXB K 60822", 31400, "2026-10-28", "available"),
]
RENTALS = [
    # vehicle_id, customer, phone, rental_ends, pickup_branch
    ("V-101", "Mr. Ahmed", "+971 50 412 7730", "2026-12-09", "Al Quoz"),
    ("V-205", "Ms. Fatima", "+971 55 208 6614", "2026-12-07", "Deira City Centre"),
    ("V-310", "Mr. John", "+971 52 731 0098", "2026-12-06", "Dubai Airport T3"),
    ("V-412", "Ms. Priya", "+971 56 904 2251", "2026-12-12", "Dubai Marina"),
]
FUEL_STATIONS = {
    "sheikh zayed": "ENOC, Sheikh Zayed Road (Interchange 3), about 2 km ahead",
    "al khail": "ADNOC, Al Khail Road near Al Quoz exit, about 3 km ahead",
    "emirates": "EPPCO, Emirates Road near Al Barsha South, about 4 km ahead",
    "default": "nearest ENOC station on the current route (sent to the driver's phone)",
}

# Which tools each agent is allowed to use, with a one-line description for the LLM.
TOOLS_BY_AGENT = {
    "maintenance_agent": {
        "book_workshop": "Book a workshop slot. args: {\"urgency\": \"routine\" or \"urgent\"}",
        "ground_vehicle": "Mark the vehicle as off the road so it cannot be rented. args: {\"reason\": \"...\"}",
        "send_roadside_assistance": "Send a roadside team to the vehicle. args: {\"issue\": \"...\"}",
    },
    "dispatch_agent": {
        "contact_driver": "Call the driver (the renter) with a short note. args: {\"note\": \"...\"}",
        "find_fuel_station": "Find the nearest fuel station and send it to the driver. args: {}",
        "arrange_replacement": "Send a replacement vehicle of the same type to the driver. args: {}",
        "flag_trip_for_review": "Flag the rental for a safety review by the fleet manager. args: {\"reason\": \"...\"}",
    },
    "customer_agent": {
        "send_sms": "Send an SMS to the renter of this vehicle. args: {\"text\": \"...\"}",
    },
}


_wal_on = False


def _conn():
    global _wal_on
    conn = sqlite3.connect(str(FLEET_DB), timeout=10)
    conn.row_factory = sqlite3.Row
    if not _wal_on:
        # All three agents share this file and start at the same moment. Switching it to WAL needs a short
        # exclusive lock, so try again for a few seconds; WAL only makes writes faster, so carry on without it.
        for _ in range(50):
            try:
                conn.execute("PRAGMA journal_mode=WAL")
                _wal_on = True
                break
            except sqlite3.OperationalError:
                time.sleep(0.1)
    conn.execute("PRAGMA synchronous=NORMAL")
    return conn


def init_backoffice():
    """Create and fill the back-office tables if they are not there yet."""
    with _lock, _conn() as c:
        c.executescript("""
            CREATE TABLE IF NOT EXISTS vehicles (vehicle_id TEXT PRIMARY KEY, model TEXT, plate TEXT,
                odometer_km INTEGER, last_service TEXT, status TEXT);
            CREATE TABLE IF NOT EXISTS rentals (vehicle_id TEXT PRIMARY KEY, customer TEXT, phone TEXT,
                rental_ends TEXT, pickup_branch TEXT);
            CREATE TABLE IF NOT EXISTS workshop_bookings (id INTEGER PRIMARY KEY AUTOINCREMENT,
                vehicle_id TEXT, urgency TEXT, slot TEXT, booked_by TEXT, created_at TEXT);
            CREATE TABLE IF NOT EXISTS sms_outbox (id INTEGER PRIMARY KEY AUTOINCREMENT, phone TEXT,
                customer TEXT, text TEXT, sent_by TEXT, created_at TEXT);
            CREATE TABLE IF NOT EXISTS tool_log (id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT,
                agent TEXT, event_id TEXT, vehicle_id TEXT, tool TEXT, args TEXT, result TEXT);
        """)
        c.executemany("INSERT OR IGNORE INTO vehicles VALUES (?, ?, ?, ?, ?, ?)", VEHICLES)
        c.executemany("INSERT OR IGNORE INTO rentals VALUES (?, ?, ?, ?, ?)", RENTALS)


def _now():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


# --------------------------------------------------------------------------- lookup tools
def lookup_vehicle(vehicle_id):
    with _lock, _conn() as c:
        v = c.execute("SELECT * FROM vehicles WHERE vehicle_id = ?", (vehicle_id,)).fetchone()
        b = c.execute("SELECT urgency, slot FROM workshop_bookings WHERE vehicle_id = ? ORDER BY id DESC LIMIT 1",
                      (vehicle_id,)).fetchone()
    if not v:
        return {"vehicle_id": vehicle_id, "found": False}
    out = dict(v)
    out["open_workshop_booking"] = dict(b) if b else None
    return out


def lookup_rental(vehicle_id):
    with _lock, _conn() as c:
        r = c.execute("SELECT * FROM rentals WHERE vehicle_id = ?", (vehicle_id,)).fetchone()
    return dict(r) if r else {"vehicle_id": vehicle_id, "found": False}


# --------------------------------------------------------------------------- action tools
def book_workshop(vehicle_id, urgency="routine", agent="", **_):
    urgency = "urgent" if str(urgency).lower().startswith("urg") else "routine"
    start = (datetime.now() + (timedelta(hours=2) if urgency == "urgent" else timedelta(days=2))).replace(
        minute=0, second=0, microsecond=0)
    if start.hour < 7:                       # workshop is open 07:00 - 22:00
        start = start.replace(hour=7)
    elif start.hour >= 22:
        start = (start + timedelta(days=1)).replace(hour=7)
    slot = start.strftime("%a %d %b, %H:%M") + " at Al Quoz workshop"
    with _lock, _conn() as c:
        c.execute("INSERT INTO workshop_bookings (vehicle_id, urgency, slot, booked_by, created_at) "
                  "VALUES (?, ?, ?, ?, ?)", (vehicle_id, urgency, slot, agent, _now()))
    return "%s workshop slot booked: %s" % (urgency, slot)


def ground_vehicle(vehicle_id, reason="", **_):
    with _lock, _conn() as c:
        c.execute("UPDATE vehicles SET status = 'grounded' WHERE vehicle_id = ?", (vehicle_id,))
    return "%s marked as grounded (%s)" % (vehicle_id, reason or "safety")


def send_roadside_assistance(vehicle_id, issue="", **_):
    return "roadside team dispatched to %s for %s, ETA about 35 min" % (vehicle_id, issue or "a fault")


def contact_driver(vehicle_id, note="", **_):
    r = lookup_rental(vehicle_id)
    return "called %s on %s: %s" % (r.get("customer", "the driver"), r.get("phone", "?"), note or "safety call")


def find_fuel_station(vehicle_id, location="", **_):
    loc = (location or "").lower()
    for key, station in FUEL_STATIONS.items():
        if key != "default" and key in loc:
            return "sent to driver: %s" % station
    return "sent to driver: %s" % FUEL_STATIONS["default"]


def arrange_replacement(vehicle_id, **_):
    with _lock, _conn() as c:
        model = c.execute("SELECT model FROM vehicles WHERE vehicle_id = ?", (vehicle_id,)).fetchone()
        spare = c.execute("SELECT vehicle_id FROM vehicles WHERE status = 'available' AND model = ? LIMIT 1",
                          (model[0] if model else "",)).fetchone()
        if spare:
            c.execute("UPDATE vehicles SET status = 'replacement en route' WHERE vehicle_id = ?", (spare[0],))
    if not spare:
        return "no spare %s free right now; request passed to the branch manager" % (model[0] if model else "vehicle")
    return "replacement %s (%s) on its way to the driver" % (spare[0], model[0])


def flag_trip_for_review(vehicle_id, reason="", **_):
    return "rental on %s flagged for fleet manager review (%s)" % (vehicle_id, reason or "unsafe driving")


def send_sms(vehicle_id, text="", agent="", **_):
    r = lookup_rental(vehicle_id)
    if not text:
        return "SMS not sent: empty text"
    with _lock, _conn() as c:
        c.execute("INSERT INTO sms_outbox (phone, customer, text, sent_by, created_at) VALUES (?, ?, ?, ?, ?)",
                  (r.get("phone", "?"), r.get("customer", "?"), text, agent, _now()))
    return "SMS sent to %s (%s)" % (r.get("customer", "renter"), r.get("phone", "?"))


ACTION_TOOLS = {
    "book_workshop": book_workshop,
    "ground_vehicle": ground_vehicle,
    "send_roadside_assistance": send_roadside_assistance,
    "contact_driver": contact_driver,
    "find_fuel_station": find_fuel_station,
    "arrange_replacement": arrange_replacement,
    "flag_trip_for_review": flag_trip_for_review,
    "send_sms": send_sms,
}


def run_tool(agent_id, event, name, args):
    """Run one tool for an agent, if that agent is allowed to use it. Returns the result text."""
    if name not in TOOLS_BY_AGENT.get(agent_id, {}):
        return None
    args = dict(args or {})
    vehicle_id = event.get("vehicle_id", "")
    if name == "find_fuel_station":
        args.setdefault("location", event.get("location", ""))
    try:
        result = ACTION_TOOLS[name](vehicle_id, agent=agent_id,
                                   **{k: v for k, v in args.items() if k not in ("vehicle_id", "agent")})
    except Exception as exc:
        result = "tool failed: %s" % exc
    with _lock, _conn() as c:
        c.execute("INSERT INTO tool_log (ts, agent, event_id, vehicle_id, tool, args, result) "
                  "VALUES (?, ?, ?, ?, ?, ?, ?)",
                  (_now(), agent_id, event.get("event_id"), vehicle_id, name, json.dumps(args), result))
    return result


def recent_tool_calls(limit=60):
    try:
        with _lock, _conn() as c:
            rows = c.execute("SELECT ts, agent, event_id, vehicle_id, tool, result FROM tool_log "
                             "ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
        return [dict(r) for r in rows]
    except sqlite3.Error:
        return []


# --------------------------------------------------------------------------- tool-call validation
# Which arguments each tool accepts (anything else is dropped) and the longest text allowed.
TOOL_ARGS = {
    "book_workshop": {"urgency": 10},
    "ground_vehicle": {"reason": 150},
    "send_roadside_assistance": {"issue": 150},
    "contact_driver": {"note": 200},
    "find_fuel_station": {},
    "arrange_replacement": {},
    "flag_trip_for_review": {"reason": 150},
    "send_sms": {"text": 320},
}
# Actions that take a car off the road or send out people and cars are only allowed when the
# event really is serious, whatever the LLM asks for.
MIN_SEVERITY = {"ground_vehicle": "high", "arrange_replacement": "high", "send_roadside_assistance": "medium"}
_RANK = {"low": 0, "medium": 1, "high": 2}


def validate_call(agent_id, name, args, severity):
    """Check one tool call before it runs. Returns (True, cleaned_args) or (False, reason)."""
    if name not in TOOLS_BY_AGENT.get(agent_id, {}):
        return False, "%s is not one of this agent's tools" % name
    need = MIN_SEVERITY.get(name)
    if need and _RANK.get(severity, 0) < _RANK[need]:
        return False, "%s needs a %s severity event, this one is %s" % (name, need.upper(), severity.upper())
    args = args if isinstance(args, dict) else {}
    clean = {}
    for key, max_len in TOOL_ARGS[name].items():
        value = args.get(key)
        if value is None:
            continue
        if not isinstance(value, str):
            return False, "argument %s must be text" % key
        clean[key] = value.strip()[:max_len]
    if name == "book_workshop":
        urgency = clean.get("urgency", "routine").lower()
        if urgency not in ("routine", "urgent"):
            return False, "urgency must be routine or urgent"
        clean["urgency"] = "urgent" if severity == "high" else urgency  # a HIGH event never gets a routine slot
    if name == "send_sms":
        text = clean.get("text", "")
        if len(text) < 10:
            return False, "the SMS text is missing or too short"
        if len(args.get("text", "")) > TOOL_ARGS["send_sms"]["text"]:
            return False, "the SMS text is longer than 320 characters"
    return True, clean
