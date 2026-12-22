"""Serve the Portal's versioned local simulation policy forms."""
from hmac import compare_digest
import json
import re
import sqlite3
from urllib.parse import parse_qs, urlencode, urlsplit

from .page import PAGE, render
from .store import EDITABLE, PolicyError, check, parse_at, strategy_key

API = "/api/user-config"
RISK_DENIAL_API = API + "/replay-denial"
NOTICES = {"draft": "草案已保存。", "effective": "该版本已生效。", "withdrawn": "生效版本已撤回。"}


def parse_query(raw, allowed):
    try:
        pairs = parse_qs(raw, keep_blank_values=True, strict_parsing=True, max_num_fields=24,
                         encoding="utf-8", errors="strict")
    except (ValueError, UnicodeError) as error:
        raise PolicyError("INVALID_QUERY", 400) from error
    check(set(pairs) <= set(allowed) and all(len(values) == 1 for values in pairs.values()), "INVALID_QUERY", 400)
    return {key: values[0] for key, values in pairs.items()}


def unique_json(raw):
    def as_object(pairs):
        result = dict(pairs)
        check(len(result) == len(pairs), "DUPLICATE_JSON_FIELDS", 400)
        return result

    try:
        payload = json.loads(raw, object_pairs_hook=as_object)
    except (json.JSONDecodeError, UnicodeError) as error:
        raise PolicyError("INVALID_JSON", 400) from error
    check(isinstance(payload, dict), "INVALID_JSON", 400)
    return payload


class UserConfigRoutes:
    def __init__(self, *args, policy_store, csrf, policy_template, **kwargs):
        self.store = policy_store
        self.csrf = csrf
        self.policy_template = policy_template
        super().__init__(*args, **kwargs)

    @property
    def authority(self):
        return f"127.0.0.1:{self.server.server_port}"

    def secure_base(self):
        check(self.headers.get_all("Host") == [self.authority], "INVALID_HOST", 400)

    def error_json(self, error):
        self.send_json(error.status, {"error": error.code, "fields": error.fields})

    def page(self, state, status=200, **values):
        self.send_body(status, "text/html", render(self.policy_template, state, self.csrf, **values).encode())

    def do_GET(self):
        url = urlsplit(self.path)
        path = url.path
        if path not in (PAGE, API, API + "/effective", RISK_DENIAL_API):
            return super().do_GET()
        try:
            self.secure_base()
            if path == RISK_DENIAL_API:
                from .replay import read_risk_denial

                query = parse_query(url.query, {"strategy", "decision_id", "at"})
                scope = strategy_key(query.get("strategy"))
                decision_id = query.get("decision_id", "")
                check(re.fullmatch(r"[0-9a-f]{64}", decision_id), "INVALID_REPLAY_DECISION_ID", 400)
                at = parse_at(query["at"]) if "at" in query else None
                entry = read_risk_denial(self.store, scope, decision_id, at)
                if entry is None:
                    return self.send_json(404, {"error": "REPLAY_DECISION_UNAVAILABLE"})
                return self.send_json(200, {"decision": entry})
            allowed = {"strategy", "changed"} if path == PAGE else {"strategy", "at"}
            query = parse_query(url.query, allowed)
            if path == API + "/effective":
                check("strategy" in query, "STRATEGY_SCOPE_REQUIRED", 400)
            scope = strategy_key(query.get("strategy", "combined"))
            state = self.store.state(scope, query.get("at"))
            if path == PAGE:
                newest = state["versions"][-1] if state["versions"] else None
                changed = newest and newest["config_id"] == query.get("changed")
                return self.page(state, notice=NOTICES.get(newest["status"]) if changed else None)
            if path == API:
                return self.send_json(200, {**state, "csrf_token": self.csrf})
            available = state["effective"]
            if not available:
                return self.send_json(404, {"status": state["effective_status"], "strategy": scope, "configuration": None})
            if available["currency"] != "USD":
                return self.send_json(422, {"status": "SIMULATION_CURRENCY_UNSUPPORTED",
                                            "currency": available["currency"], "configuration": None})
            self.send_json(200, {"status": "effective", "configuration": available})
        except PolicyError as error:
            self.error_json(error)
        except (ValueError, sqlite3.Error, OSError):
            self.send_json(503, {"error": "CONFIG_STORE_UNAVAILABLE"})

    def post_body(self, is_page):
        check(self.headers.get_all("Origin") == ["http://" + self.authority], "INVALID_ORIGIN", 403)
        check(not self.headers.get_all("Transfer-Encoding"), "TRANSFER_ENCODING_UNSUPPORTED", 400)
        lengths = self.headers.get_all("Content-Length") or []
        check(len(lengths) == 1 and re.fullmatch(r"[0-9]{1,5}", lengths[0]), "INVALID_CONTENT_LENGTH", 400)
        count = int(lengths[0])
        check(0 < count <= 16384, "REQUEST_TOO_LARGE", 413)
        expected_type = "application/x-www-form-urlencoded" if is_page else "application/json"
        check(self.headers.get_content_type() == expected_type, "UNSUPPORTED_CONTENT_TYPE", 415)
        raw = self.rfile.read(count)
        check(len(raw) == count, "INCOMPLETE_REQUEST_BODY", 400)
        common = {"action", "strategy", "expected_revision", "draft_id", "draft_sha256", "active_id", "confirmed"}
        if is_page:
            try:
                body = parse_query(raw.decode(), common | set(EDITABLE) | {"csrf"})
            except UnicodeError as error:
                raise PolicyError("INVALID_FORM", 400) from error
            token = body.pop("csrf", "")
            body["confirmed"] = body.get("confirmed") == "1"
            settings = {key: body.pop(key) for key in EDITABLE if key in body}
            if settings:
                body["settings"] = settings
        else:
            body = unique_json(raw)
            tokens = self.headers.get_all("X-Portal-CSRF") or []
            token = tokens[0] if len(tokens) == 1 else ""
        check(isinstance(token, str) and token.isascii() and compare_digest(token, self.csrf), "INVALID_CSRF", 403)
        allowed_by_action = {"draft": {"settings"}, "activate": {"draft_id", "draft_sha256", "confirmed"},
                             "withdraw": {"active_id", "confirmed"}}
        action = body.get("action")
        check(isinstance(action, str) and action in allowed_by_action, "UNKNOWN_ACTION", 400)
        if is_page and action == "draft":
            body.pop("confirmed", None)
            body.setdefault("settings", {})
        required = {"action", "strategy", "expected_revision"}
        check(set(body) == required | allowed_by_action[action], "INVALID_OPERATION_FIELDS", 400)
        return body

    def do_POST(self):
        url = urlsplit(self.path)
        is_page = url.path == PAGE
        if url.path not in (PAGE, API):
            return super().do_POST()
        body = None
        try:
            self.secure_base()
            check(not url.query, "ROUTE_NOT_FOUND", 404)
            body = self.post_body(is_page)
            action, scope = body["action"], strategy_key(body["strategy"])
            result = self.store.mutate(action, scope, body["expected_revision"], "html_form" if is_page else "local_api",
                                       settings=body.get("settings"), draft_id=body.get("draft_id"),
                                       draft_hash=body.get("draft_sha256"), active_id=body.get("active_id"),
                                       confirmed=body.get("confirmed"))
            if is_page:
                return self.send_body(303, "text/plain", b"", PAGE + "?" + urlencode({"strategy": scope, "changed": result["config_id"]}))
            self.send_json(201, result)
        except PolicyError as error:
            if is_page and body and body.get("strategy") in {"value", "short_term", "combined"}:
                try:
                    state = self.store.state(body["strategy"])
                    supplied = body.get("settings") if error.code != "STALE_REVISION" else None
                    return self.page(state, status=error.status, error=error, supplied=supplied)
                except (ValueError, sqlite3.Error, OSError):
                    return self.send_json(503, {"error": "CONFIG_STORE_UNAVAILABLE"})
            self.error_json(error)
        except (ValueError, sqlite3.Error, OSError):
            self.send_json(503, {"error": "CONFIG_STORE_UNAVAILABLE"})

