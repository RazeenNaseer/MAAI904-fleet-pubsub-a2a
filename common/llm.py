"""
LLM helper (Groq, OpenAI-compatible API) using only the Python standard library.

If no GROQ_API_KEY is set, or the call fails (no internet, rate limit), the agents fall
back to simple built-in rules, so the demo never stops. Every decision is labelled with
where it came from: "groq" or "rules".
"""
import json
import os
import re
import ssl
import urllib.error
import urllib.request

from config import ROOT

GROQ_URL = "https://api.groq.com/openai/v1/chat/completions"
_warned = {"done": False}


def _ssl_context():
    """Some Python installs on macOS ship without root certificates; fall back to known bundles."""
    try:
        import certifi  # present in Anaconda and many installs
        return ssl.create_default_context(cafile=certifi.where())
    except Exception:
        pass
    for path in ("/etc/ssl/cert.pem", "/etc/ssl/certs/ca-certificates.crt"):
        if os.path.exists(path):
            return ssl.create_default_context(cafile=path)
    return ssl.create_default_context()


_SSL = _ssl_context()


def _load_env_file():
    """Read KEY=VALUE lines from the project's .env file (no extra package needed)."""
    env_path = ROOT / ".env"
    if not env_path.exists():
        return
    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


_load_env_file()


def llm_enabled():
    if os.environ.get("FLEET_RULES_ONLY") == "1":
        return False
    key = os.environ.get("GROQ_API_KEY", "").strip()
    return bool(key) and not key.lower().startswith("paste")


def mode_label():
    if llm_enabled():
        return "Groq LLM (%s)" % os.environ.get("GROQ_MODEL", "openai/gpt-oss-20b")
    return "built-in rules (no GROQ_API_KEY set)"


def ask_llm_json(system_prompt, user_prompt, timeout=20):
    """Ask the LLM for a JSON object. Returns a dict, or None if the LLM is unavailable."""
    if not llm_enabled():
        return None
    base = {
        "model": os.environ.get("GROQ_MODEL", "openai/gpt-oss-20b"),
        "temperature": 0.2,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ],
    }
    # First try JSON mode with low reasoning effort (fast); if the model refuses those
    # options, try again with a plain request and pull the JSON out of the text.
    attempts = [dict(base, response_format={"type": "json_object"}, reasoning_effort="low"), base]
    last_error = None
    for body in attempts:
        req = urllib.request.Request(
            GROQ_URL,
            data=json.dumps(body).encode("utf-8"),
            headers={
                "Authorization": "Bearer " + os.environ["GROQ_API_KEY"].strip(),
                "Content-Type": "application/json",
                "User-Agent": "MAAI904-FleetPubSub/1.0",
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout, context=_SSL) as resp:
                reply = json.loads(resp.read().decode("utf-8"))
            content = reply["choices"][0]["message"]["content"] or ""
            match = re.search(r"\{.*\}", content, re.S)
            return json.loads(match.group(0) if match else content)
        except urllib.error.HTTPError as exc:
            last_error = "HTTP %s: %s" % (exc.code, exc.read().decode("utf-8", "ignore")[:200])
            if exc.code != 400:
                break
        except Exception as exc:
            last_error = exc
            break
    if not _warned["done"]:
        print("  (LLM call failed, using built-in rules instead: %s)" % last_error)
        _warned["done"] = True
    return None
