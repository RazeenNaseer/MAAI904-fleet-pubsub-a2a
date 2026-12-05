"""
What does the LLM add? Compare a recorded run against what the built-in rules alone would have done.

It reads a run's data folder (the broker's event log and each agent's memory) and, for every
event and every decision, works out the rules-only answer with the same functions the agents
use when the LLM is not available. It reports:

  * severity  where the LLM's rating differed from the rules, and which way
  * tools     where the LLM chose extra tool calls the rules would not have made
  * guardrail where the rules had to add a tool call the LLM left out

Run from the project folder after a run with the LLM:   python tools/compare_llm_rules.py [data folder]
Results are also saved to <data folder>/logs/llm_vs_rules.json.
"""
import json
import os
import re
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
DATA = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else ROOT / "data"
os.environ["FLEET_DATA_DIR"] = str(DATA)  # read the run's own files, never create new ones elsewhere

import broker_agent  # noqa: E402  (only its rule_severity function is used)
import customer_agent  # noqa: E402
import dispatch_agent  # noqa: E402
import maintenance_agent  # noqa: E402

AGENTS = {"Maintenance Agent": ("maintenance_agent", maintenance_agent),
          "Dispatch Agent": ("dispatch_agent", dispatch_agent),
          "Customer Notification Agent": ("customer_agent", customer_agent)}


def main():
    broker = sqlite3.connect(str(DATA / "broker.db"))
    broker.row_factory = sqlite3.Row
    events = {r["event_id"]: r for r in broker.execute("SELECT * FROM events WHERE topic != 'fleet.actions'")}
    actions = [json.loads(r["payload"]) for r in broker.execute(
        "SELECT payload FROM events WHERE topic = 'fleet.actions' ORDER BY seq")]

    severity_rows = []
    for eid, r in events.items():
        event = json.loads(r["payload"])
        rule_sev, _ = broker_agent.rule_severity(event)
        source = r["severity_source"] or ""
        if source == "rules":
            continue
        llm_sev = r["severity"]
        if "safety rule" in source:
            m = re.search(r"LLM said (\w+)", r["severity_reason"] or "")
            llm_sev = m.group(1) if m else "?"
        severity_rows.append({"event_id": eid, "event_type": event.get("event_type"), "rules": rule_sev,
                              "llm": llm_sev, "final": r["severity"]})

    decision_rows = []
    for a in actions:
        agent_id, module = AGENTS.get(a["agent"], (None, None))
        ev_row = events.get(a["in_reply_to"])
        if not module or not ev_row:
            continue
        event = json.loads(ev_row["payload"])
        with sqlite3.connect(str(DATA / ("%s_memory.db" % agent_id))) as c:
            cols = [r[1] for r in c.execute("PRAGMA table_info(memory)")]
            order = "processed_at" if "processed_at" in cols else "ts"
            mem = c.execute("SELECT event_id, vehicle_id, event_type, %s FROM memory "
                            "WHERE action IS NOT NULL ORDER BY %s" % (order, order)).fetchall()
        mine = [m for m in mem if m[0] == a["in_reply_to"]]
        history = [{"event_type": m[2]} for m in mem
                   if mine and m[1] == event.get("vehicle_id") and m[3] < mine[0][3]][-5:]
        rules_decision = module.rules(event, a["severity"], history, {})
        rules_tools = sorted({c["tool"] for c in rules_decision.get("tool_calls", [])})
        final_tools = sorted({t["tool"] for t in a.get("tools_used", [])})
        decision_rows.append({
            "event_id": a["in_reply_to"], "agent": a["agent"], "decided_by": a["decided_by"],
            "llm_action": a["action"], "rules_action": rules_decision["action"],
            "rules_tools": rules_tools, "final_tools": final_tools,
            "extra_tools_from_llm": sorted(set(final_tools) - set(rules_tools)),
            "guardrail_added": "guardrail" in a["decided_by"] or "action check" in a["decided_by"],
        })

    llm_decisions = [d for d in decision_rows if d["decided_by"].startswith("groq")]
    summary = {
        "events_rated_by_llm": len(severity_rows),
        "llm_rated_higher_than_rules": sum(broker_agent.SEVERITY_RANK.get(s["llm"], 0) >
                                           broker_agent.SEVERITY_RANK[s["rules"]] for s in severity_rows),
        "llm_rated_lower_than_rules_raised_by_floor": sum(s["final"] != s["llm"] for s in severity_rows),
        "llm_agreed_with_rules": sum(s["llm"] == s["rules"] for s in severity_rows),
        "decisions_by_llm": len(llm_decisions),
        "decisions_with_extra_tools_from_llm": sum(bool(d["extra_tools_from_llm"]) for d in llm_decisions),
        "decisions_corrected_by_guardrail_or_check": sum(d["guardrail_added"] for d in llm_decisions),
        "decisions_same_tools_as_rules": sum(d["final_tools"] == d["rules_tools"] for d in llm_decisions),
    }
    print("Severity (LLM vs rules):")
    for s in severity_rows:
        mark = "same" if s["llm"] == s["rules"] else ("LLM higher" if broker_agent.SEVERITY_RANK.get(s["llm"], 0) >
                                                      broker_agent.SEVERITY_RANK[s["rules"]] else "LLM lower")
        print("  %-8s %-18s rules %-6s LLM %-6s final %-6s %s" % (s["event_id"], s["event_type"], s["rules"],
                                                                 s["llm"], s["final"], mark))
    print("\nDecisions where the LLM went beyond the rules:")
    for d in llm_decisions:
        if d["extra_tools_from_llm"]:
            print("  %-8s %-28s +%s" % (d["event_id"], d["agent"], ", ".join(d["extra_tools_from_llm"])))
    print("\nSummary:", json.dumps(summary, indent=1))
    out = DATA / "logs"
    out.mkdir(parents=True, exist_ok=True)
    (out / "llm_vs_rules.json").write_text(json.dumps({"summary": summary, "severity": severity_rows,
                                                       "decisions": decision_rows}, indent=1), encoding="utf-8")


if __name__ == "__main__":
    main()
