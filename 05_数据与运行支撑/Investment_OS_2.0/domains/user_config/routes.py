"""Serve the Portal's versioned local simulation policy forms."""
from hmac import compare_digest
import json
import re
import sqlite3
from urllib.parse import parse_qs, urlencode, urlsplit

from . import opening_draft, tiger_config
from .page import PAGE, render
from .store import EDITABLE, STRATEGIES, PolicyError, check, parse_at, strategy_key

API = "/api/user-config"
RISK_DENIAL_API = API + "/replay-denial"
OPENING_DRAFT_API = API + "/opening-draft"
FIRST_DECISION_API = API + "/first-decision"
PAPER_READINESS_API = API + "/paper-readiness"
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
    def __init__(self, *args, policy_store, csrf, policy_template, tiger_index=None, **kwargs):
        self.store = policy_store
        self.csrf = csrf
        self.policy_template = policy_template
        self.tiger_index = tiger_index
        super().__init__(*args, **kwargs)

    @property
    def authority(self):
        return f"127.0.0.1:{self.server.server_port}"

    def secure_base(self):
        check(self.headers.get_all("Host") == [self.authority], "INVALID_HOST", 400)

    def error_json(self, error):
        self.send_json(error.status, {"error": error.code, "fields": error.fields})

    def page(self, state, status=200, *, changed=None, **values):
        scope = state["strategy"]
        show_opening = scope in opening_draft.SCOPES
        draft = opening_draft.read(self.store, scope) if show_opening else None
        arrangement = None
        if draft:
            try:
                from . import first_decision
                arrangement = first_decision.inspect(self.store, scope)
            except (ValueError, TypeError, KeyError, OSError, sqlite3.Error):
                arrangement = {"status": "unavailable"}
        if draft and draft["draft_id"] == changed:
            values["notice"] = "首跑模拟草案已保存。"
        if arrangement and arrangement.get("schedule") and arrangement["schedule"]["schedule_id"] == changed:
            values["notice"] = "首次决策时间已保存，待运行批准。"
        self.send_body(status, "text/html", render(self.policy_template, state, self.csrf, opening=draft,
                                                  first_decision=arrangement,
                                                  show_opening=show_opening, **values).encode())

    def do_GET(self):
        url = urlsplit(self.path)
        path = url.path
        if path == tiger_config.PAGE:
            return self.tiger_get(url)
        if path not in (PAGE, API, API + "/effective", RISK_DENIAL_API, OPENING_DRAFT_API,
                        FIRST_DECISION_API, PAPER_READINESS_API):
            return super().do_GET()
        try:
            self.secure_base()
            if path in (OPENING_DRAFT_API, FIRST_DECISION_API, PAPER_READINESS_API):
                fields = parse_query(url.query, {"strategy"})
                scope = strategy_key(fields.get("strategy"))
                check(scope in opening_draft.SCOPES, "OPENING_DRAFT_STOCK_SCOPE_REQUIRED", 400)
                if path == PAPER_READINESS_API:
                    from .current_readiness import snapshot

                    return self.send_json(200, snapshot(self.store, self.state_dir, scope))
                if path == FIRST_DECISION_API:
                    from . import first_decision
                    return self.send_json(200, {"strategy": scope, **first_decision.inspect(self.store, scope)})
                return self.send_json(200, {"strategy": scope, "draft": opening_draft.read(self.store, scope)})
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
                return self.page(state, changed=query.get("changed"), notice=NOTICES.get(newest["status"]) if changed else None)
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
        except (ValueError, TypeError, KeyError, sqlite3.Error, OSError):
            self.send_json(503, {"error": "CONFIG_STORE_UNAVAILABLE"})

    def read_post_body(self, is_page):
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
        return raw

    def check_csrf(self, token):
        check(isinstance(token, str) and token.isascii() and compare_digest(token, self.csrf), "INVALID_CSRF", 403)

    def post_body(self, is_page):
        raw = self.read_post_body(is_page)
        opening_fields = {"opening_strategy_id", "initial_cash", "fee_bps", "expected_opening_draft"}
        schedule_fields = {"draft_id", "draft_sha256", "calendar_sha256", "expected_schedule_revision", "first_decision_at"}
        common = ({"action", "strategy", "expected_revision", "draft_id", "draft_sha256", "active_id", "confirmed"}
                  | opening_fields | schedule_fields)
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
        self.check_csrf(token)
        allowed_by_action = {"draft": {"settings"}, "activate": {"draft_id", "draft_sha256", "confirmed"},
                             "withdraw": {"active_id", "confirmed"}, "opening_draft": opening_fields,
                             "opening_draft_new_window": opening_fields, "first_decision": schedule_fields}
        action = body.get("action")
        check(isinstance(action, str) and action in allowed_by_action, "UNKNOWN_ACTION", 400)
        if is_page and action == "draft":
            body.pop("confirmed", None)
            body.setdefault("settings", {})
        if is_page and action in ("opening_draft", "opening_draft_new_window", "first_decision"):
            body.pop("confirmed", None)
        required = {"action", "strategy", "expected_revision"}
        check(set(body) == required | allowed_by_action[action], "INVALID_OPERATION_FIELDS", 400)
        return body

    def do_POST(self):
        url = urlsplit(self.path)
        if url.path == tiger_config.PAGE:
            return self.tiger_post(url)
        if url.path == PAPER_READINESS_API:
            return self.send_body(405, "application/json", b'{"error":"READ_ONLY"}', allow="GET, HEAD")
        is_page = url.path == PAGE
        if url.path not in (PAGE, API):
            return super().do_POST()
        body = None
        try:
            self.secure_base()
            check(not url.query, "ROUTE_NOT_FOUND", 404)
            body = self.post_body(is_page)
            action, scope = body["action"], strategy_key(body["strategy"])
            if action in ("opening_draft", "opening_draft_new_window"):
                result = opening_draft.save(self.store, scope, body["expected_revision"], body["expected_opening_draft"],
                                            opening_strategy_id=body["opening_strategy_id"],
                                            initial_cash=body["initial_cash"], fee_bps=body["fee_bps"],
                                            new_window=action == "opening_draft_new_window")
                identifier = result["draft_id"]
            elif action == "first_decision":
                from . import first_decision
                check(scope in opening_draft.SCOPES, "OPENING_DRAFT_STOCK_SCOPE_REQUIRED", 400)
                result = first_decision.save(self.store, scope, body["expected_revision"], draft_id=body["draft_id"],
                                             draft_sha256=body["draft_sha256"], calendar_sha256=body["calendar_sha256"],
                                             expected_schedule_revision=body["expected_schedule_revision"],
                                             first_decision_at=body["first_decision_at"])
                identifier = result["schedule_id"]
            else:
                result = self.store.mutate(action, scope, body["expected_revision"], "html_form" if is_page else "local_api",
                                           settings=body.get("settings"), draft_id=body.get("draft_id"),
                                           draft_hash=body.get("draft_sha256"), active_id=body.get("active_id"),
                                           confirmed=body.get("confirmed"))
                identifier = result["config_id"]
            if is_page:
                return self.send_body(303, "text/plain", b"", PAGE + "?" + urlencode({"strategy": scope, "changed": identifier}))
            self.send_json(201, result)
        except PolicyError as error:
            if is_page and body and body.get("strategy") in STRATEGIES:
                try:
                    state = self.store.state(body["strategy"])
                    supplied = body.get("settings") if error.code != "STALE_REVISION" else None
                    return self.page(state, status=error.status, error=error, supplied=supplied)
                except (ValueError, sqlite3.Error, OSError):
                    return self.send_json(503, {"error": "CONFIG_STORE_UNAVAILABLE"})
            self.error_json(error)
        except (ValueError, TypeError, KeyError, sqlite3.Error, OSError):
            self.send_json(503, {"error": "CONFIG_STORE_UNAVAILABLE"})

    def do_HEAD(self):
        if urlsplit(self.path).path == PAPER_READINESS_API:
            return self.do_GET()
        if urlsplit(self.path).path == tiger_config.PAGE:
            return self.do_GET()
        return super().do_HEAD()

    def tiger_page(self, state, status=200, **values):
        body = tiger_config.render(self.tiger_index, state, self.csrf, **values).encode()
        self.send_body(status, "text/html", body)

    def tiger_get(self, url):
        try:
            self.secure_base()
            query = parse_query(url.query, {"changed"})
            state = tiger_config.read_state(tiger_config.profile_path(self.state_dir))
            notice = None
            if state["revision"] and query.get("changed") == state["revision"]:
                notice = "saved" if state["draft"] else "applied"
            return self.tiger_page(state, notice=notice)
        except PolicyError as error:
            self.error_json(error)
        except (OSError, ValueError, KeyError, TypeError):
            self.send_json(503, {"error": "TIGER_CONFIG_UNAVAILABLE"})

    def tiger_post(self, url):
        try:
            self.secure_base()
            check(not url.query, "ROUTE_NOT_FOUND", 404)
            raw = self.read_post_body(is_page=True)
            try:
                body = parse_query(raw.decode(), tiger_config.FIELDS | {"csrf", "action", "revision"})
            except UnicodeError as error:
                raise PolicyError("INVALID_FORM", 400) from error
            self.check_csrf(body.pop("csrf", ""))
            revision = tiger_config.mutate(self.state_dir, body)
            return self.send_body(303, "text/plain", b"", tiger_config.PAGE + "?" + urlencode({"changed": revision}))
        except PolicyError as error:
            if error.status not in (409, 422):
                return self.error_json(error)
            try:
                state = tiger_config.read_state(tiger_config.profile_path(self.state_dir))
                return self.tiger_page(state, status=error.status, error=error)
            except (OSError, ValueError, KeyError, TypeError):
                return self.send_json(503, {"error": "TIGER_CONFIG_UNAVAILABLE"})
        except (OSError, ValueError, KeyError, TypeError):
            self.send_json(503, {"error": "TIGER_CONFIG_UNAVAILABLE"})

