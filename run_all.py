"""
Start the broker and the three subscriber agents in one terminal.

    python run_all.py           start everything (keeps earlier events and memory)
    python run_all.py --reset   wipe the stored events and memories first (clean demo)

Then open a SECOND terminal and run:  python3 publisher_agent.py
Press Ctrl+C here to stop all agents.
"""
import subprocess
import sys
import time

from config import BROKER_URL, DATA_DIR, ROOT
from common import a2a

SUBSCRIBERS = ["maintenance_agent.py", "dispatch_agent.py", "customer_agent.py"]


def start(script):
    return subprocess.Popen([sys.executable, "-u", str(ROOT / script)], cwd=str(ROOT))


def main():
    if "--reset" in sys.argv:
        for f in DATA_DIR.glob("*.db"):
            f.unlink()
        print("Cleared stored events and agent memories.")

    procs = [start("broker_agent.py")]
    for _ in range(40):  # wait until the broker answers
        try:
            a2a.get_agent_card(BROKER_URL)
            break
        except Exception:
            time.sleep(0.25)
    for script in SUBSCRIBERS:
        procs.append(start(script))
        time.sleep(0.3)

    print("\nAll agents started. Dashboard: %s/dashboard" % BROKER_URL)
    print("Open a second terminal and run:  python3 publisher_agent.py\n")
    try:
        while all(p.poll() is None for p in procs):
            time.sleep(0.5)
        print("An agent stopped unexpectedly - stopping the others.")
    except KeyboardInterrupt:
        print("\nStopping all agents...")
    finally:
        for p in procs:
            if p.poll() is None:
                p.terminate()
        for p in procs:
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()


if __name__ == "__main__":
    main()
