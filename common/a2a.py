"""
A2A layer for the whole project, built on the official A2A Python SDK (a2a-sdk 1.3.0).

Every agent in the system uses the same four things from here:

  make_agent_card()  the agent's public card, served at /.well-known/agent-card.json
  serve()            starts an A2A server (JSON-RPC over HTTP) around a handle(data) function
  send_message()     A2A client call: send one data message, get the data reply back
                     (connections are kept open and reused between calls)
  get_agent_card()   discovery: download another agent's card

Pub/Sub is not part of A2A itself. The operations (subscribe, publish, ...) are defined by this project
and they travel inside the data part of a normal A2A message.

Security: every agent has its own API key (config.AGENT_KEYS). The client puts it in the
X-API-Key header, and the card advertises this as an apiKey security scheme. The server
passes the caller's key to handle(), so the broker can check that the key really belongs
to the agent_id written in the message.
"""
import asyncio
import threading

import httpx
import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from a2a.client import A2ACardResolver, ClientConfig, create_client
from a2a.helpers import get_data_parts, get_message_text, new_data_message
from a2a.server.agent_execution import AgentExecutor
from a2a.server.request_handlers import DefaultRequestHandler
from a2a.server.routes import create_agent_card_routes, create_jsonrpc_routes
from a2a.server.tasks import InMemoryTaskStore
from a2a.types import (AgentCapabilities, AgentCard, AgentInterface, AgentSkill,
                       APIKeySecurityScheme, Role, SecurityRequirement, SecurityScheme,
                       SendMessageRequest, StringList)

AGENT_CARD_PATH = "/.well-known/agent-card.json"
API_KEY_HEADER = "X-API-Key"


class A2AError(Exception):
    """The other agent could not be reached or did not send a usable reply."""


# --------------------------------------------------------------------------- helpers
def _clean(value):
    """A2A data parts are protobuf Values, so whole numbers come back as floats (128 -> 128.0).
    Turn them back into ints so the agents see the same event that was published."""
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, dict):
        return {k: _clean(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_clean(v) for v in value]
    return value


def _data_of(message):
    parts = get_data_parts(message.parts)
    if parts:
        return _clean(parts[0])
    text = get_message_text(message)
    return {"text": text} if text else None


# --------------------------------------------------------------------------- server side
def make_agent_card(name, description, url, skills):
    """Build the Agent Card. `skills` is a list of (id, name, description) tuples."""
    return AgentCard(
        name=name,
        description=description,
        version="2.0.0",
        supported_interfaces=[AgentInterface(url=url.rstrip("/") + "/", protocol_binding="JSONRPC",
                                             protocol_version="1.0")],
        capabilities=AgentCapabilities(streaming=False),
        default_input_modes=["application/json"],
        default_output_modes=["application/json"],
        security_schemes={"agentKey": SecurityScheme(api_key_security_scheme=APIKeySecurityScheme(
            name=API_KEY_HEADER, location="header",
            description="Each agent has its own key; the broker checks it against the agent_id"))},
        security_requirements=[SecurityRequirement(schemes={"agentKey": StringList()})],
        skills=[AgentSkill(id=sid, name=sname, description=sdesc, tags=["fleet", "pubsub"])
                for sid, sname, sdesc in skills],
    )


class _Executor(AgentExecutor):
    """Where the A2A protocol meets the agent code: read the data part, call handle(), reply."""

    def __init__(self, handle_fn):
        self.handle_fn = handle_fn

    async def execute(self, context, event_queue):
        data = _data_of(context.message) if context.message else None
        if not isinstance(data, dict):
            result = {"status": "error", "reason": "expected a data part with a JSON object"}
        else:
            headers = (context.call_context.state or {}).get("headers", {}) if context.call_context else {}
            caller_key = headers.get(API_KEY_HEADER.lower(), "")
            try:
                # Agents do slow work (LLM calls, SQLite), so run it off the event loop.
                result = await asyncio.to_thread(self.handle_fn, data, caller_key)
            except Exception as exc:  # one bad message must never take the agent down
                result = {"status": "error", "reason": "internal error: %s" % exc}
        await event_queue.enqueue_event(new_data_message(result))

    async def cancel(self, context, event_queue):
        raise NotImplementedError("tasks in this system finish at once, so there is nothing to cancel")


def serve(host, port, card, handle_fn, extra_routes=None):
    """Start an A2A server and block. handle_fn(data, caller_key) -> dict.

    extra_routes: {(method, path): async fn(request) -> Response} for the dashboard.
    """
    handler = DefaultRequestHandler(agent_executor=_Executor(handle_fn),
                                    task_store=InMemoryTaskStore(), agent_card=card)
    routes = create_agent_card_routes(card) + create_jsonrpc_routes(handler, rpc_url="/")
    for (method, path), fn in (extra_routes or {}).items():
        routes.append(Route(path, fn, methods=[method]))
    server = uvicorn.Server(uvicorn.Config(Starlette(routes=routes), host=host, port=port,
                                           log_level="warning"))
    server.run()


def serve_in_background(host, port, card, handle_fn):
    thread = threading.Thread(target=serve, args=(host, port, card, handle_fn), daemon=True)
    thread.start()
    return thread


# --------------------------------------------------------------------------- client side
# One event loop runs in a background thread for the whole process, and the HTTP connections and
# A2A clients are kept and reused between calls. Opening a new HTTP client for every message was
# the slowest part of a call, most of all on Windows, where it set the limit on throughput.
_cards = {}
_cards_lock = threading.Lock()
_loop = None
_loop_lock = threading.Lock()
_http = {}        # api_key -> httpx.AsyncClient   (only touched from the loop thread)
_clients = {}     # (url, api_key) -> A2A client  (only touched from the loop thread)


def _get_loop():
    global _loop
    with _loop_lock:
        if _loop is None:
            loop = asyncio.new_event_loop()
            threading.Thread(target=loop.run_forever, name="a2a-client", daemon=True).start()
            _loop = loop
        return _loop


def get_agent_card(url, timeout=5):
    """DISCOVERY: download an agent's card from its well-known URL (returns a dict)."""
    r = httpx.get(url.rstrip("/") + AGENT_CARD_PATH, timeout=timeout)
    r.raise_for_status()
    return r.json()


async def _client_for(url, api_key):
    client = _clients.get((url, api_key))
    if client is not None:
        return client
    http = _http.get(api_key)
    if http is None:
        headers = {API_KEY_HEADER: api_key} if api_key else {}
        http = httpx.AsyncClient(timeout=120, headers=headers)
        _http[api_key] = http
    with _cards_lock:
        card = _cards.get(url)
    if card is None:  # discovery once per agent; the card is cached after that
        card = await A2ACardResolver(http, url).get_agent_card()
        with _cards_lock:
            _cards[url] = card
    client = await create_client(card, ClientConfig(streaming=False, httpx_client=http))
    _clients[(url, api_key)] = client
    return client


async def _send(url, data, api_key, timeout):
    async def call():
        client = await _client_for(url, api_key)
        request = SendMessageRequest(message=new_data_message(data, role=Role.ROLE_USER))
        reply = None
        async for response in client.send_message(request):
            if response.HasField("message"):
                reply = _data_of(response.message)
        return reply
    try:
        return await asyncio.wait_for(call(), timeout)
    except BaseException:
        _clients.pop((url, api_key), None)   # the agent may have restarted; connect again next time
        with _cards_lock:
            _cards.pop(url, None)
        raise


def send_message(url, data, api_key="", timeout=15):
    """A2A client: send `data` as a data part to the agent at `url` and return its data reply."""
    future = asyncio.run_coroutine_threadsafe(_send(url.rstrip("/"), data, api_key, timeout), _get_loop())
    try:
        reply = future.result(timeout + 5)
    except Exception as exc:
        future.cancel()
        raise A2AError("%s: %s" % (type(exc).__name__, exc) if str(exc) else type(exc).__name__) from exc
    if reply is None:
        raise A2AError("the agent sent an empty reply")
    return reply


def json_response(body, status=200):
    return JSONResponse(body, status_code=status)


def html_response(body):
    return Response(body, media_type="text/html; charset=utf-8")


__all__ = ["A2AError", "AGENT_CARD_PATH", "API_KEY_HEADER", "make_agent_card", "serve",
           "serve_in_background", "send_message", "get_agent_card", "json_response",
           "html_response", "Request"]
