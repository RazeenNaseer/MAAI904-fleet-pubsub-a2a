# Fleet Monitoring: Publish/Subscribe on top of A2A

MAAI904 Agentic AI and Autonomous Software Systems, Assessment 2.
Team: Razeen Naseer and Mohammad Sohaib Iftikhar.

This is a multi-agent system for a car rental fleet. A **Telematics Agent** publishes vehicle
events (overspeeding, low fuel, engine overheating and so on) to **topics**. A **PubSub Broker
Agent**, which is itself an A2A agent, passes every event to the agents subscribed to that topic.
Three subscriber agents (**Maintenance**, **Dispatch** and **Customer Notification**) each look the
vehicle up, use an LLM and their own memory to decide what to do, carry it out with their tools,
and publish the decision back to the broker.

All communication between agents uses the official A2A Python SDK (`a2a-sdk` 1.3.0): Agent Cards
for discovery and JSON-RPC messages with data parts. Publish/subscribe is not part of A2A itself, so
the subscribe, publish and replay operations are defined by this project and travel inside normal A2A messages.

![Architecture](docs/architecture.png)

## What is where
| Feature | Code |
|---|---|
| A2A server, client and Agent Cards (official SDK) | `common/a2a.py` |
| Pub/Sub operations: subscribe, unsubscribe, publish, list_subscribers, replay | `broker_agent.py` `OPERATIONS` |
| Topic routing, one event to many agents | `broker_agent.py` `op_publish`, `deliver_to_subscribers` |
| Smart routing: LLM rates severity, HIGH events also go to `fleet.priority` | `broker_agent.py` `classify` |
| Safety floor: rules can raise the LLM's severity but never lower it | `broker_agent.py` `classify`, `rule_severity` |
| Agent keys: each agent proves who it is with its own API key | `config.py` `AGENT_KEYS`, `broker_agent.py` `check_identity` |
| Topic access control | `config.py` `SUBSCRIBE_ACL`, `PUBLISH_ACL` |
| Ordering: sequence numbers, one delivery queue per subscriber, and one worker per agent that handles its inbox in order | `broker_agent.py` `enqueue`, `_worker`; `subscriber_base.py` `worker` |
| Acknowledgement: an event only counts as done when the agent publishes its decision | `broker_agent.py` `op_publish` (processed), `op_replay` |
| Failure recovery: an agent that cannot finish an event reports it (nack) and gets it again | `subscriber_base.py` `safe_process`, `broker_agent.py` `op_nack` |
| Retries, then replay when an offline agent comes back | `broker_agent.py` `deliver`, `op_replay` |
| Input validation: malformed or wrongly routed events are rejected | `broker_agent.py` `validate_event` |
| Duplicate protection | broker `op_publish`, subscriber `already_seen` |
| Agent tools (workshop booking, grounding a car, SMS, replacement car ...) | `common/fleet_tools.py` |
| Action guardrail: rules check the LLM's decision and add required tool calls | `subscriber_base.py` `check_action`, `enforce_required_tools` |
| Tool-call validation: known arguments only, safety-critical tools only for HIGH events | `common/fleet_tools.py` `validate_call` |
| Memory per vehicle | `subscriber_base.py` (SQLite per agent) |
| Live dashboard with demo buttons | `dashboard.html`, `broker_agent.py` routes |

## Requirements
* Python 3.10 or newer
* `pip install -r requirements.txt`
* Optional: a free Groq API key (https://console.groq.com/keys). Without it the agents use their
  built-in rules, so the demo still runs offline.

## Setup (once)
```bash
cd MAAI904-fleet-pubsub-a2a
python3 -m venv .venv
source .venv/bin/activate            # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env                 # Windows: copy .env.example .env
```
Open `.env` and paste your Groq key after `GROQ_API_KEY=`. `.env` is in `.gitignore`, so it is never
committed. On Windows use `python` instead of `python3` in the commands below.

## Run the demo
Terminal 1 starts the broker and the three subscribers:
```bash
python3 run_all.py --reset
```
Open http://127.0.0.1:8000/dashboard and use the demo buttons, or in Terminal 2:
```bash
python3 publisher_agent.py           # menu: pick events 1-9 one by one, or "a" for all
python3 tests/unauthorized_agent.py  # an unknown agent tries to get in four different ways
```
Stop everything with Ctrl+C in Terminal 1.

### Replay (an agent was offline)
1. Run `python3 broker_agent.py`, `python3 maintenance_agent.py` and `python3 dispatch_agent.py` in
   separate terminals (leave the Customer Agent off).
2. Publish event 9. The broker retries the Customer Agent three times, then stores the delivery as failed.
3. Start `python3 customer_agent.py`. It subscribes, asks for a replay and handles the missed event.

## Automatic test
```bash
python3 tests/test_system.py          # built-in rules, about 40 seconds
python3 tests/test_system.py --llm    # the same checks using your Groq key
```
It runs 25 checks: subscriptions, Agent Card, topic routing, smart routing, duplicates, access
control, agent keys, fake deliveries, input validation, unsubscribe, processing order, memory,
acknowledgement after processing, recovery from a failed attempt, tool-call validation, published
decisions, tool use and replay.

```bash
python3 tools/load_test.py            # scalability: 10, 100 and 1,000 events (about 2 minutes)
python3 tools/compare_llm_rules.py    # after a run with the LLM: what did the LLM add over the rules?
```

`python3 tools/capture_demo.py` does one full recorded run (all events, the security check, the
replay, the LLM-vs-rules comparison, the test and the scalability test, about 10 minutes with
Groq) and saves every agent's output in `data/logs/`.

## Project structure
```
config.py              ports, topics, subscriptions, access rules, agent keys
broker_agent.py        PubSub Broker Agent (A2A server on port 8000) + dashboard
subscriber_base.py     shared code for the subscriber agents
maintenance_agent.py   Maintenance Agent (port 8001)
dispatch_agent.py      Dispatch Agent (port 8002)
customer_agent.py      Customer Notification Agent (port 8003)
publisher_agent.py     Telematics Agent (publisher)
run_all.py             starts the broker and the subscribers together
dashboard.html         live web dashboard
common/a2a.py          A2A layer on the official SDK
common/fleet_tools.py  the agents' tools and the back-office database
common/llm.py          Groq call with rule-based fallback
common/log.py          coloured terminal output
events/sample_events.json   the 9 demo events
tests/                 automatic test and the unauthorised-agent check
tools/capture_demo.py  one-command recorded run
tools/load_test.py     scalability test (10 / 100 / 1,000 events)
tools/compare_llm_rules.py  LLM decisions compared with rules-only decisions
docs/                  architecture diagram, screenshots (also as screenshots.pdf), demo video
data/                  SQLite databases and logs (made at run time, not committed)
```

## Ports
Broker 8000, Maintenance 8001, Dispatch 8002, Customer 8003. If a port is busy, change it in `config.py`.

## Known limits
* The agent keys are fixed demo values over plain HTTP on one machine. A real deployment would load
  them from a secrets store and use HTTPS or OAuth.
* There is one broker, so it is a single point of failure. The same A2A interface could sit in front
  of RabbitMQ, NATS or Kafka with several broker instances.
* The vehicle data and the back office (workshop, SMS, replacement cars) are simulated.
