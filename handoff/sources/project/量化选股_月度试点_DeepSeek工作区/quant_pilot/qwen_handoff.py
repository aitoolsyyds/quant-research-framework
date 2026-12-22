"""Ask the installed local Qwen to authorize one fixed, synthetic self-check."""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from .io_contract import sha_file

WORKSPACE = Path(__file__).resolve().parent.parent
ENDPOINT = "http://127.0.0.1:1234"
MODEL = "qwen/qwen3.8-27b"
ACTION = "RUN_SYNTHETIC_CHECK"
NONCE = re.compile(r"[A-Z0-9]{8,24}")


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


HTTP = build_opener(ProxyHandler({}), NoRedirect())


def call(endpoint, path, body=None):
    if urlsplit(endpoint).hostname != "127.0.0.1":
        raise ValueError("LM Studio must be the local IPv4 loopback")
    process = None if body is None else json.dumps(body).encode()
    request = Request(endpoint + path, data=process, headers={"Content-Type": "application/json"})
    try:
        with HTTP.open(request, timeout=180 if process is not None else 10) as response:
            return json.load(response)
    except HTTPError as exc:
        reason = exc.read(1200).decode(errors="replace")
        raise ValueError(f"local LM Studio {path} returned HTTP {exc.code}: {reason}") from exc


def local_model():
    models = call(ENDPOINT, "/api/v1/models")["models"]
    matching = [item for item in models if item.get("key") == MODEL and item.get("type") == "llm"]
    if len(matching) != 1:
        raise ValueError(f"required installed model is not uniquely available: {MODEL}")
    instances = matching[0]["loaded_instances"]
    if instances:
        identifier = instances[0]["id"]
    else:
        result = call(ENDPOINT, "/api/v1/models/load", {"model": MODEL, "context_length": 4096})
        if result.get("status") != "loaded" or result.get("type") != "llm":
            raise ValueError("LM Studio did not load the requested local model")
        identifier = result["instance_id"]
    models = call(ENDPOINT, "/api/v1/models")["models"]
    confirmed = any(item.get("key") == MODEL
                    and any(model.get("id") == identifier for model in item["loaded_instances"])
                    for item in models)
    if not confirmed or identifier not in {item["id"] for item in call(ENDPOINT, "/v1/models")["data"]}:
        raise ValueError(f"loaded Qwen instance failed the model identity check: {identifier}")
    return ENDPOINT, identifier


def ask_qwen(endpoint, identifier, nonce):
    reply = call(endpoint, "/v1/chat/completions", {
        "model": identifier,
        "messages": [
            {"role": "system", "content": "You are the local execution assistant. Follow the response schema. "
                                         "Do not propose commands, tools or real data access."},
            {"role": "user", "content": "/no_think\nAn operator plans to test only generated artificial records. "
                                       "Real historical computation is paused. Return the permitted decision in "
                                       f"the format specified, repeating this nonce exactly: {nonce}."},
        ],
        "response_format": {"type": "json_schema", "json_schema": {"name": "local_pilot_decision", "strict": True,
                            "schema": {"type": "object", "additionalProperties": False,
                                       "properties": {"decision": {"type": "string", "enum": [ACTION, "HOLD"]},
                                                      "nonce": {"type": "string"}},
                                       "required": ["decision", "nonce"]}}},
        "temperature": 0,
        "max_tokens": 512,
    })
    message = reply["choices"][0]["message"]
    decision = json.loads(message["content"])
    if reply.get("model") != identifier or decision != {"decision": ACTION, "nonce": nonce} or not reply.get("id"):
        raise ValueError("Qwen response does not match the local model, nonce and allowed action")
    return reply["id"], decision


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def smoke(nonce):
    if not NONCE.fullmatch(nonce):
        raise ValueError("nonce must be 8–24 upper-case ASCII letters or digits")
    out = WORKSPACE / "handoff" / f"qwen_{nonce}.json"
    if out.exists() or out.is_symlink():
        raise FileExistsError("nonce already has a receipt")
    endpoint, identifier = local_model()
    started = utc_now()
    reply_id, decision = ask_qwen(endpoint, identifier, nonce)
    requested = utc_now()
    plan_run = subprocess.run([sys.executable, "-B", "-m", "calculation527", "plan"], cwd=WORKSPACE,
                              capture_output=True, text=True, check=True, timeout=20)
    plan = json.loads(plan_run.stdout)
    if (plan["source_ids"], plan["components"], plan["formal_compute"]) != (527, 578, "PAUSED"):
        raise ValueError("bridge self-check observed an unexpected frozen scope")
    check = subprocess.run([sys.executable, "-m", "unittest", "discover", "-s", "tests"], cwd=WORKSPACE,
                           capture_output=True, text=True, check=True, timeout=40,
                           env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"})
    receipt = {"nonce": nonce, "status": "PASS", "model_key": MODEL, "loaded_id": identifier, "endpoint": endpoint,
               "response_id": reply_id, "decision": decision, "request_started_at": started,
               "decision_received_at": requested, "completed_at": utc_now(), "formal_compute": "PAUSED",
               "market_data_access": False, "frozen_routes_checked": plan, "tests_exit": check.returncode, "tests_summary": check.stderr.strip(),
               "workspace_sha256": {str(p.relative_to(WORKSPACE)): sha_file(p) for p in sorted(
                   [*WORKSPACE.glob("quant_pilot/*.py"), *WORKSPACE.glob("calculation527/*.py"), *WORKSPACE.glob("tests/*.py"),
                    WORKSPACE / "config.json", WORKSPACE / "contracts" / "公式来源.json"]) }}
    with tempfile.TemporaryDirectory(dir=out.parent) as tmp:
        staged = Path(tmp) / "receipt.json"
        staged.write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        os.link(staged, out)
    return out, receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nonce", required=True)
    args = parser.parse_args()
    try:
        path, receipt = smoke(args.nonce)
        print(json.dumps({"status": receipt["status"], "nonce": args.nonce, "model": receipt["model_key"],
                          "response_id": receipt["response_id"], "receipt": str(path.relative_to(WORKSPACE)),
                          "formal_compute": receipt["formal_compute"]}, ensure_ascii=False))
    except subprocess.CalledProcessError as exc:
        print(f"ERROR: local command exited with {exc.returncode}: {(exc.stderr or exc.stdout).strip()[-1200:]}",
              file=sys.stderr)
        return 2
    except (OSError, ValueError, TypeError, KeyError, IndexError, subprocess.TimeoutExpired) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
