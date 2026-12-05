"""
One-command demo run that records everything for the screenshots and the report.

    python3 tools/capture_demo.py

It (1) starts the broker and the 3 subscribers, (2) publishes sample events 1-8,
(3) runs the unauthorised-agent check, (4) stops the Customer Agent, publishes event 9,
restarts it to show replay, (5) stops everything, (6) compares the LLM's decisions with the
rules, (7) runs the automatic test and (8) runs the scalability test with 10, 100 and 1,000 events.
All output is saved in data/logs/ and the events stay in data/broker.db.
Takes about 8-10 minutes with the Groq LLM. Keep this window open until it says DONE.
The screenshots in docs/screenshots were taken from this run's terminals, logs and dashboard.
"""
import os
import subprocess
import sys
import time
import urllib.request
import json

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
os.chdir(ROOT)

from config import BROKER_URL, DATA_DIR  # noqa: E402

LOGS = DATA_DIR / "logs"
PY = sys.executable
procs = {}


def step(text):
    print("\n=== %s" % text)
    sys.stdout.flush()


def start(name):
    log = open(LOGS / ("%s.log" % name), "a")
    procs[name] = subprocess.Popen([PY, "-u", "%s.py" % name], stdout=log, stderr=subprocess.STDOUT)


def stop(name):
    p = procs.get(name)
    if p and p.poll() is None:
        p.terminate()
        p.wait(timeout=10)


def run_to_log(args, logname):
    with open(LOGS / logname, "a") as log:
        subprocess.run([PY, "-u"] + args, stdout=log, stderr=subprocess.STDOUT)


def subscriptions():
    try:
        with urllib.request.urlopen(BROKER_URL + "/api/state", timeout=3) as r:
            return len(json.loads(r.read())["subscriptions"])
    except Exception:
        return 0


def main():
    for f in DATA_DIR.glob("*.db"):
        f.unlink()
    LOGS.mkdir(exist_ok=True)
    for f in LOGS.glob("*.log"):
        f.unlink()

    step("Starting the broker and the 3 subscriber agents")
    start("broker_agent")
    time.sleep(1.5)
    for name in ("maintenance_agent", "dispatch_agent", "customer_agent"):
        start(name)
        time.sleep(0.5)
    for _ in range(40):
        if subscriptions() >= 6:
            break
        time.sleep(0.5)
    print("    %d subscriptions registered" % subscriptions())

    step("Publishing events 1-8 (about 8 seconds each so the LLM can answer)")
    for n in range(1, 9):
        print("    event %d" % n)
        sys.stdout.flush()
        run_to_log(["publisher_agent.py", "--event", str(n)], "publisher.log")
        time.sleep(8)

    step("Running the unauthorised-agent check")
    run_to_log(["tests/unauthorized_agent.py"], "unauthorized.log")
    time.sleep(1)

    step("Replay demo: stopping the Customer Agent and publishing event 9")
    stop("customer_agent")
    with open(LOGS / "customer_agent.log", "a") as log:
        log.write("\n--- Customer Notification Agent stopped (simulating an outage) ---\n\n")
    run_to_log(["publisher_agent.py", "--event", "9"], "publisher.log")
    print("    waiting while the broker retries the offline agent...")
    time.sleep(15)
    print("    restarting the Customer Agent")
    start("customer_agent")
    time.sleep(20)

    step("Stopping all agents")
    for name in list(procs):
        stop(name)
    time.sleep(2)

    step("Comparing the LLM's decisions with what the rules alone would have done")
    run_to_log(["tools/compare_llm_rules.py"], "llm_vs_rules.log")
    print("    saved in data/logs/llm_vs_rules.log")

    step("Running the automatic test with the LLM (about 2-4 minutes)")
    run_to_log(["tests/test_system.py", "--llm"], "test_results.log")
    print("    " + (LOGS / "test_results.log").read_text().strip().splitlines()[-1])

    step("Scalability test with 10, 100 and 1,000 events (built-in rules, about 2 minutes)")
    run_to_log(["tools/load_test.py"], "load_test.log")
    for line in (LOGS / "load_test.log").read_text().strip().splitlines()[-6:-2]:
        print("    " + line)

    print("\nDONE. Logs saved in data/logs.")


if __name__ == "__main__":
    try:
        main()
    finally:
        for name in list(procs):
            try:
                stop(name)
            except Exception:
                pass
