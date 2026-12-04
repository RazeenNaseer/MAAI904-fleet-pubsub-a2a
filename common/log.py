"""Coloured, timestamped terminal output so each agent is easy to follow in the demo."""
import os
import sys
import threading
from datetime import datetime

if os.name == "nt":  # turn on colour support in Windows terminals
    os.system("")

COLORS = {
    "broker": "\033[95m",       # magenta
    "telematics": "\033[96m",   # cyan
    "maintenance": "\033[93m",  # yellow
    "dispatch": "\033[94m",     # blue
    "customer": "\033[92m",     # green
    "error": "\033[91m",        # red
    "grey": "\033[90m",
}
RESET = "\033[0m"
_lock = threading.Lock()


def now():
    return datetime.now().strftime("%H:%M:%S")


def say(who, color, text):
    """Print one line like:  12:01:05 [Broker] published EVT-001"""
    c = COLORS.get(color, "")
    with _lock:
        print("%s%s [%s]%s %s" % (c, now(), who, RESET, text))
        sys.stdout.flush()
