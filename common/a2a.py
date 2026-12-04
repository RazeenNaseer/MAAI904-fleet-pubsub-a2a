"""
A small, dependency-free implementation of the A2A (Agent2Agent) protocol wire format.

What A2A gives us here:
  * Agent Card  - every agent publishes a JSON description of itself at
                  GET /.well-known/agent-card.json  (this is how agents discover each other)
  * message/send - agents talk by sending JSON-RPC 2.0 requests whose params contain an
                  A2A Message made of "parts". We use a "data" part to carry structured JSON.

Publish/Subscribe is NOT part of A2A. Our operations (subscribe, publish, ...) are
application-defined and travel inside the data part of a normal A2A message.
"""
import json
import uuid
import urllib.request
import urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

PROTOCOL_VERSION = "0.3.0"
AGENT_CARD_PATH = "/.well-known/agent-card.json"


class A2AError(Exception):
    """Raised when the other agent answers with a JSON-RPC error."""


def new_id():
    return str(uuid.uuid4())


def make_agent_card(name, description, url, skills):
    """Build an A2A Agent Card. `skills` is a list of (id, name, description) tuples."""
    return {
        "name": name,
        "description": description,
        "url": url,
        "version": "1.0.0",
        "protocolVersion": PROTOCOL_VERSION,
        "preferredTransport": "JSONRPC",
        "capabilities": {"streaming": False, "pushNotifications": False},
        "defaultInputModes": ["application/json"],
        "defaultOutputModes": ["application/json"],
        "skills": [
            {"id": sid, "name": sname, "description": sdesc, "tags": ["fleet", "pubsub"]}
            for sid, sname, sdesc in skills
        ],
    }


def build_request(data):
    """Wrap a Python dict in an A2A message/send JSON-RPC request."""
    return {
        "jsonrpc": "2.0",
        "id": new_id(),
        "method": "message/send",
        "params": {
            "message": {
                "kind": "message",
                "role": "user",
                "messageId": new_id(),
                "parts": [{"kind": "data", "data": data}],
            }
        },
    }


def extract_data(message):
    """Return the first data part of an A2A message (or the text part as {'text': ...})."""
    for part in message.get("parts", []):
        if part.get("kind") == "data":
            return part.get("data")
    for part in message.get("parts", []):
        if part.get("kind") == "text":
            return {"text": part.get("text")}
    return None


def send_message(url, data, timeout=10):
    """A2A client: send `data` to the agent at `url` and return the data it replies with."""
    body = json.dumps(build_request(data)).encode("utf-8")
    req = urllib.request.Request(
        url.rstrip("/") + "/", data=body, headers={"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        reply = json.loads(resp.read().decode("utf-8"))
    if "error" in reply:
        raise A2AError(reply["error"].get("message", "unknown A2A error"))
    return extract_data(reply["result"])


def get_agent_card(url, timeout=5):
    """A2A discovery: fetch another agent's Agent Card."""
    with urllib.request.urlopen(url.rstrip("/") + AGENT_CARD_PATH, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _rpc_error(req_id, code, message):
    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}}


def serve(host, port, card, handle_fn, extra_get_routes=None):
    """
    Start an A2A server (blocks forever).

    handle_fn(data: dict) -> dict   is called for every incoming message/send.
    extra_get_routes: {"/path": fn(query_dict) -> (status, body_bytes, content_type)}
    """
    extra_get_routes = extra_get_routes or {}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):  # keep the terminal clean
            pass

        def _send(self, status, body, ctype="application/json"):
            if isinstance(body, (dict, list)):
                body = json.dumps(body).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            parsed = urlparse(self.path)
            if parsed.path in (AGENT_CARD_PATH, "/.well-known/agent.json"):
                self._send(200, card)
            elif parsed.path in extra_get_routes:
                status, body, ctype = extra_get_routes[parsed.path](parse_qs(parsed.query))
                self._send(status, body, ctype)
            else:
                self._send(404, {"error": "not found"})

        def do_POST(self):
            try:
                length = int(self.headers.get("Content-Length", 0))
                req = json.loads(self.rfile.read(length).decode("utf-8"))
            except Exception:
                self._send(200, _rpc_error(None, -32700, "Parse error"))
                return
            req_id = req.get("id")
            if req.get("method") != "message/send":
                self._send(200, _rpc_error(req_id, -32601, "Method not found"))
                return
            message = (req.get("params") or {}).get("message") or {}
            data = extract_data(message)
            if not isinstance(data, dict):
                self._send(200, _rpc_error(req_id, -32602, "Expected a data part"))
                return
            try:
                result = handle_fn(data)
            except Exception as exc:  # never crash the server on one bad message
                self._send(200, _rpc_error(req_id, -32603, "Internal error: %s" % exc))
                return
            self._send(200, {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "kind": "message",
                    "role": "agent",
                    "messageId": new_id(),
                    "contextId": message.get("contextId") or new_id(),
                    "parts": [{"kind": "data", "data": result}],
                },
            })

    server = ThreadingHTTPServer((host, port), Handler)
    server.daemon_threads = True
    server.serve_forever()
