# Fleet Monitoring: Publish/Subscribe on top of A2A

MAAI904 Agentic AI and Autonomous Software Systems, Assessment 2 (Project 1).

A multi-agent system for a vehicle rental fleet. A **Telematics Agent** publishes vehicle events
(overspeeding, low fuel, engine overheating, ...) to **topics**. A **PubSub Broker Agent**, itself an
A2A agent, delivers each event to every agent subscribed to that topic. Three subscriber agents
(**Maintenance**, **Dispatch**, **Customer Notification**) each use an LLM plus their own memory to
decide what to do, and publish their decision back to the broker.

![Architecture](docs/architecture.png)

## Key ideas
| Concept | Where it is in the code |
|---|---|
| A2A Agent Cards (discovery) | `common/a2a.py` `make_agent_card`, served at `/.well-known/agent-card.json` |
| A2A messaging (`message/send`, JSON-RPC 2.0, data parts) | `common/a2a.py` `send_message` and `serve` |
| Pub/Sub layer on top of A2A (application-defined operations) | `broker_agent.py` `OPERATIONS` |
| Topic routing, one-to-many delivery | `broker_agent.py` `op_publish`, `deliver_to_subscribers` |
| Smart routing (LLM rates severity, HIGH goes to `fleet.priority`) | `broker_agent.py` `classify` |
| Duplicate protection | broker: `op_publish`; subscriber: `already_seen` |
| Action guardrail (rules override a weak or missing LLM action) | `subscriber_base.py` `check_action` |
| Access control | `config.py` `SUBSCRIBE_ACL`, `PUBLISH_ACL` |
| Memory / context | broker SQLite event log; each subscriber's SQLite memory per vehicle |
| Reliability: retries + replay for offline agents | `broker_agent.py` `deliver`, `op_replay` |
| Tool use | Groq LLM API (`common/llm.py`), SQLite, HTTP |

Pub/Sub is **not** a built-in A2A feature. A2A provides discovery and messaging; our broker adds
topics and subscriptions as application-defined operations carried inside normal A2A messages.

## Requirements
* Python 3.9 or newer. **No packages to install**: only the Python standard library is used.
* Optional: a free Groq API key (https://console.groq.com) for LLM decisions. Without a key, the agents
  use built-in rules, so the demo still works offline.

## Setup (once)
```bash
cd MAAI904-Project
cp .env.example .env        # Windows: copy .env.example .env
```
Open `.env` and paste your Groq key after `GROQ_API_KEY=`. Never commit `.env` (it is in `.gitignore`).

On Windows, type `python` instead of `python3` in the commands below.

## Run the demo
**Terminal 1** starts the broker and the three subscribers:
```bash
python3 run_all.py --reset
```
**Browser:** open http://127.0.0.1:8000/dashboard

**Terminal 2** runs the publisher (interactive menu):
```bash
python3 publisher_agent.py
```
Choose events 1-8 one by one, or `a` for all. Then show the security check:
```bash
python3 tests/unauthorized_agent.py
```
Stop everything with Ctrl+C in Terminal 1.

### Show replay (an agent was offline)
1. Start the broker and two subscribers in separate terminals instead of `run_all.py`:
   `python3 broker_agent.py`, `python3 maintenance_agent.py`, `python3 dispatch_agent.py`
2. Publish event 4 (engine overheating). The broker cannot reach the Customer Agent and marks it failed.
3. Start `python3 customer_agent.py`. It subscribes, asks for a replay and handles the missed event.

## Test everything automatically
```bash
python3 tests/test_system.py          # built-in rules, about 30 seconds
python3 tests/test_system.py --llm    # same test using your Groq key
```
It checks 13 behaviours: subscriptions, Agent Card, routing, smart routing, duplicates, access control,
memory, published decisions and replay.

## Project structure
```
config.py              ports, topics, subscriptions, access rules
broker_agent.py        PubSub Broker Agent (A2A server, port 8000) + dashboard
subscriber_base.py     shared code for the subscriber agents
maintenance_agent.py   Maintenance Agent (port 8001)
dispatch_agent.py      Dispatch Agent (port 8002)
customer_agent.py      Customer Notification Agent (port 8003)
publisher_agent.py     Telematics Agent (publisher)
run_all.py             starts the broker and subscribers together
dashboard.html         live web dashboard
common/a2a.py          A2A protocol: Agent Cards, message/send client and server
common/llm.py          Groq LLM call with rule-based fallback
common/log.py          coloured terminal output
events/sample_events.json   the 8 demo events
tests/                 end-to-end test and unauthorised-agent demo
docs/                  architecture diagram, screenshots, code cheat sheet
data/                  SQLite databases (created at run time, not committed)
```

## Ports
Broker 8000, Maintenance 8001, Dispatch 8002, Customer 8003. If a port is busy, change it in `config.py`.

## Limitations
* Agent identity is the `agent_id` the agent sends; there is no real authentication (a production system
  would use A2A's security schemes, e.g. OAuth or API keys per agent).
* Everything runs on one machine over HTTP; the broker is a single point of failure.
* The A2A wire format is implemented directly with the standard library (A2A protocol version 0.3 style)
  rather than with the official SDK, to keep the project dependency-free.
  ----
