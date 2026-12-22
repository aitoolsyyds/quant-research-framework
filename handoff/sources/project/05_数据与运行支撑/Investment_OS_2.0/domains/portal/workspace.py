"""D00-09. One read-only projection per authenticated, pinned run.

The host checks original artifacts, supplies the independent control.digest
of the normalized snapshot, grants (read, export), and an offset clock.
Never accept these from the HTTP request. No store, connector or worker here.

Snapshot = BINDING fields + effective config + pages {page: [flat records]}
and optional gaps {page: [reason codes]}, started_at, expires_at. Omission means missing,
[] means observed empty. Each record has record_id, source_ref, available_at.
personal comes only from the bound config. The host supplies separately
verified revision pointers, verification time and ClickUp maintenance state
at read time. None of them can replace the adopted report or change its pin.
"""

from copy import deepcopy
from hashlib import sha256
import json
import re

from domains.control.contracts import _hash, _time, digest
from .execution import MISSING, SOURCE_KEYS, STRATEGY_KEYS, TRACE_KEYS


PAGES = ("overview", "personal", "opportunities", "research", "macro", "factors",
         "quant", "portfolio", "risk", "execution", "holdings", "performance",
         "evolution", "data", "infrastructure")
BINDING = tuple(("run_id source_run_id account_id strategy_id mode scope currency config_id config_sha256 "
                 "ledger_id ledger_snapshot_sha256 source_ledger_sha256 event_upper_seq report_id "
                 "valuation_at_utc published_at source_ref").split())
_SETTINGS = ("budget risk_preference max_order_qty max_positions max_position_pct max_gross_exposure_pct "
             "max_drawdown_pct limit_action drawdown_action effective_at expires_at").split()
# Explicit projection, never export an arbitrary packet, raw settings or task environment.
_RESEARCH = ("path decision buy_price_cap card_id counter_evidence invalidation_rule route horizon "
             "decision_at first_visible_at origin_strategy_id policy_version rule_version receipt_id receipt_sha256")
_BATCH = ("factor_id batch_id coverage data_version program_version score_sha256 received_at "
          "published_at_source period used_by withdrawn_at missing_reason verification")
_STUDY = ("experiment_id hypothesis origin_strategy_id baseline candidate sample evidence_kind "
          "comparison_sha256 validation_sha256 missing_reason result")
_FIELDS = {
    "overview": "nav cash settled_cash frozen_cash available_cash fees net_return_pct holdings_count fills_count",
    "opportunities": _RESEARCH + " price price_condition target_id score_sha256 research_received_at",
    "research": _RESEARCH + " valuation",
    "macro": ("sector industry event impact context_id context_kind as_of context_sha256 result_sha256 "
              "origin_strategy_id card_id card_sha256 decision_at document_id revision_id locator "
              "received_at read_at published_at_source question scope_detail mechanism confounders "
              "unknowns item_type finding metric period value unit source_currency role counter_evidence "
              "invalidation_rule"),
    "factors": _BATCH + " component_id definition definition_sha256 parameters frequency score "
               "adoption effectiveness direction horizon window unit",
    "quant": _STUDY + " parameters benchmark_ref period disputed_count baseline_correct candidate_correct "
             "known_count correct_delta",
    "portfolio": "rank score score_batch_id target_id action target_qty weight cash_weight constraint",
    "risk": "target_id decision limit trigger_value action max_order_qty max_positions max_position_pct "
            "max_gross_exposure_pct max_drawdown_pct peak_position_pct receipt_sha256 origin_strategy_id "
            "policy_sha256 limit_action drawdown_action",
    "execution": "target_id decision_run_id decision_sha256 order_sha256 missing_reason "
                 "intent_id order_id fill_id side state quantity requested_quantity "
                 "filled_quantity cancelled_quantity notional fee price event_seq event_at event_ledger_id "
                 + " ".join(TRACE_KEYS),
    "holdings": "quantity mark cost cash frozen_cash settled_cash available_cash nav pnl event_seq event_at event_ledger_id",
    "performance": "opening_nav closing_nav fees net_return_pct max_drawdown_pct return_basis "
                   "market_benchmark_id equal_weight_benchmark_id start_at end_at nav nav_cents fees_cents",
    "evolution": _STUDY + " adoption holdout_period counter_evidence net_bps fee_cents risk_bps selection_bps",
    "data": _BATCH + " snapshot_id purpose rule_version pool_sha256 calendar_sha256 inputs_known_at universe_version",
    "infrastructure": "tool task_id artifact_ref issue dependency exit_code program_version artifact_count",
}
_COMMON = set(("record_id source_ref source_sha256 evidence_ref evidence_ids available_at "
               "instrument_id security_id symbol version status reason label valid_until").split())
_SECRET = re.compile(r"(?i)\b(?:bearer|basic)\s+|(?:token|key|password|secret|authorization|cookie|signature)"
                     r"\s*[:=]|://[^/\s]*@|-----BEGIN .*PRIVATE KEY")


class WorkspaceError(ValueError):
    def __init__(self, code, status, last_verified_at=None):
        super().__init__(code)
        self.code = code
        self.status = status
        self.last_verified_at = last_verified_at


def _check(ok, code="WORKSPACE_SOURCE_MISMATCH", status=409):
    if not ok:
        raise WorkspaceError(code, status)


def _text(value):
    _check(type(value) is str and value and value == value.strip() and value.isprintable()
           and not _SECRET.search(value), "INVALID_DISPLAY_FIELD")
    return value


def _sequence(value):
    _check(type(value) is int and value >= 0, "INVALID_EVENT_SEQUENCE")
    return value


def _matches(row, binding, keys):
    for key in keys:
        if key in row:
            _check(type(row[key]) is type(binding[key]) and row[key] == binding[key],
                   "RECORD_BINDING_MISMATCH")


def _settings(config, binding, published):
    _check(type(config) is dict and config.get("status") == "effective", "CONFIG_NOT_EFFECTIVE")
    for key in ("account_id", "config_id", "strategy_id", "currency"):
        _check(config.get(key) == binding[key], "CONFIG_BINDING_MISMATCH")
    if binding["mode"] in ("trial", "paper_simulation", "actual_planning"):
        _matches(config, binding, ("mode",))
    # PortalHistory.document uses ASCII escapes, unlike control.contracts.digest.
    checksum = binding["config_sha256"]
    if digest(config) != checksum:
        legacy = json.dumps(config, sort_keys=True, separators=(",", ":"), allow_nan=False)
        _check(sha256(legacy.encode()).hexdigest() == checksum, "CONFIG_CHECKSUM_MISMATCH")
    effective = _time(config["effective_at"])
    started = _time(binding["started_at"]) if "started_at" in binding else published
    _check(effective <= started <= published and _time(config.get("saved_at", config["effective_at"])) <= effective,
           "CONFIG_TIME_MISMATCH")
    if config.get("expires_at") is not None:
        expiry = _time(config["expires_at"])
        _check(effective < expiry and ("started_at" not in binding or started < expiry), "CONFIG_TIME_MISMATCH")
    budget = _text(config["budget"])
    _check(re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", budget) and budget.strip("0."), "INVALID_BUDGET")
    fields = {k: config[k] for k in _SETTINGS if config.get(k) is not None}
    for k, value in fields.items():
        if k == "max_positions":
            _check(type(value) is int and value >= 0)
        else:
            _text(value)
    return dict(fields, record_id=config["config_id"], status="effective", currency=config["currency"],
                available_at=config["effective_at"], source_ref=binding["source_ref"], source_sha256=checksum)


def _records(page, rows, binding, published):
    _check(type(rows) is list, "INVALID_PAGE")
    fields = _COMMON.union(_FIELDS[page].split())
    seen = set()
    result = []
    valuation = _time(binding["valuation_at_utc"])
    decisions = {}
    fills = set()
    for row in rows:
        _check(type(row) is dict)
        _matches(row, binding, binding.keys() - {"source_ref"})
        _check(row.get("source_ledger_id", binding["ledger_id"]) == binding["ledger_id"]
               and row.get("snapshot_digest", binding["ledger_snapshot_sha256"]) == binding["ledger_snapshot_sha256"],
               "LEDGER_BINDING_MISMATCH")
        identifier = _text(row["record_id"])
        _check(identifier not in seen, "DUPLICATE_RECORD")
        seen.add(identifier)
        _text(row["source_ref"])
        available = _time(row["available_at"])
        _check(available <= published, "RECORD_NOT_AVAILABLE")
        if page in ("execution", "holdings") and ("event_at" in row or "fill_id" in row or "seq" in row):
            _check("event_seq" in row, "EVENT_SEQUENCE_REQUIRED")
        if "event_seq" in row:
            seq = _sequence(row["event_seq"])
            _check(seq <= binding["event_upper_seq"] and _sequence(row.get("seq", seq)) == seq,
                   "EVENT_AFTER_CUTOFF")
        if "event_at" in row:
            _check(_time(row["event_at"]) <= min(available, valuation), "EVENT_AFTER_CUTOFF")
        if row.get("valid_until") is not None:
            _time(row["valid_until"])
        item = {k: v for k, v in row.items() if k in fields}
        # An order can be visible before its first fill. The same decision
        # must back every row, including a cancellation with no fills.
        if page == "execution" and any(k in item for k in ("order_id", "fill_id") + SOURCE_KEYS + TRACE_KEYS):
            order_id = _text(item.get("order_id"))
            if "fill_id" in item:
                fill_id = _text(item["fill_id"])
                _check(fill_id not in fills, "DISPLAY_DUPLICATE_FILL")
                fills.add(fill_id)
            if any(k in item for k in ("decision_run_id", "decision_sha256", "order_sha256")):
                _check(all(k in item for k in SOURCE_KEYS), "DISPLAY_INCOMPLETE_DECISION")
                _text(item["decision_run_id"])
                _text(item["target_id"])
                _check(item.get("missing_reason") != MISSING, "DISPLAY_ORIGIN_CONFLICT")
                if binding["source_ref"] == "combined-account/1" or any(k in item for k in TRACE_KEYS):
                    _check(all(k in item for k in STRATEGY_KEYS), "DISPLAY_INCOMPLETE_STRATEGY")
                    _text(item["origin_strategy_id"])
                    _check(item["route"] in ("research", "joint", "quant"), "DISPLAY_STRATEGY_ROUTE")
            else:
                _check(not any(k in item for k in TRACE_KEYS), "DISPLAY_UNVERIFIED_STRATEGY")
                # A daily target alone cannot identify the order's original decision.
                item.pop("target_id", None)
                if not item.get("missing_reason"):
                    item["missing_reason"] = MISSING
            refs = tuple(item.get(k) for k in SOURCE_KEYS + TRACE_KEYS)
            _check(decisions.setdefault(order_id, refs) == refs, "DISPLAY_SPLIT_DECISION")
        for key, value in item.items():
            if key in ("evidence_ids", "counter_evidence"):
                _check(type(value) is list)
                for ref in value:
                    _text(ref)
            elif key.endswith("_sha256"):
                _hash(value)
            elif key in ("start_at", "end_at"):
                _check(_time(value) <= min(available, valuation), "RECORD_NOT_AVAILABLE")
            elif key == "missing_reason" and value is not None:
                _text(value)
            elif value is not None and type(value) not in (int, bool):
                _text(value)
        result.append(item)
    return result


def _corrections(rows, binding, now):
    """Ordered pointers only. Corrections are not normal page records."""
    _check(type(rows) in (list, tuple))
    prior = binding["report_id"]
    seen = {prior}
    seq, at = binding["event_upper_seq"], _time(binding["published_at"])
    visible = []
    for row in rows:
        _check(type(row) is dict)
        stamp = _time(row["available_at"])
        if stamp > now:
            continue
        _check({"run_id", "account_id", "config_id"} <= row.keys(), "CORRECTION_BINDING_MISMATCH")
        _matches(row, binding, ("run_id", "account_id", "config_id", "config_sha256", "strategy_id",
                                "source_run_id", "currency", "scope", "mode", "valuation_at_utc"))
        report = _text(row["report_id"])
        _check(row["supersedes"] == prior and report not in seen and stamp > at
               and _sequence(row["event_upper_seq"]) >= seq, "CORRECTION_CHAIN_MISMATCH")
        _hash(row["ledger_snapshot_sha256"])
        _text(row["ledger_id"])
        _text(row["source_ref"])
        visible.append({key: row[key] for key in ("report_id", "supersedes", "ledger_id",
                        "ledger_snapshot_sha256", "event_upper_seq", "available_at", "source_ref")})
        prior, seq, at = report, row["event_upper_seq"], stamp
        seen.add(prior)
    return visible


def _maintenance(state, now):
    if state is None:
        return None
    _check(type(state) is dict and state["status"] in ("paused", "pending_sync", "rate_limited", "synced"))
    task_id = _text(state["task_id"])
    _check(re.fullmatch(r"[A-Za-z0-9_-]+", task_id))
    result = dict(task_id=task_id, task_url="https://example.invalid/private-resource" + task_id,
                  status=state["status"], last_verified_at=state.get("last_verified_at"))
    if result["last_verified_at"] is not None:
        _check(_time(result["last_verified_at"]) <= now, "FUTURE_VERIFICATION")
    if state["status"] in ("rate_limited", "pending_sync"):
        # Only the host can save the pending record. Don't claim one without evidence.
        ref = state.get("pending_ref")
        result.update(status="pending_sync", reason=state["status"],
                      pending_ref=_text(ref) if ref is not None else None)
    elif state["status"] == "synced":
        _check(result["last_verified_at"] is not None, "MISSING_READBACK")
        result["readback_ref"] = _text(state["readback_ref"])
    return result


class Workspace:
    """Validate once. Query and export return detached JSON values, never actions."""

    def __init__(self, snapshot, *, run_id, account_id, expected_sha256, now, permissions,
                 last_verified_at=None, corrections=(), clickup=None, service_available=True):
        if type(permissions) not in (set, frozenset, tuple, list) or "read" not in permissions:
            raise WorkspaceError("READ_FORBIDDEN", 403)
        self._can_export = "export" in permissions
        try:
            self._now = _time(now)
            _text(run_id)
            _text(account_id)
        except ValueError as exc:
            raise WorkspaceError("INVALID_QUERY", 400) from exc
        try:
            if last_verified_at is not None:
                _check(_time(last_verified_at) <= self._now, "FUTURE_VERIFICATION")
            if service_available is not True:
                raise WorkspaceError("WORKSPACE_SOURCE_UNAVAILABLE", 503, last_verified_at)
            if snapshot is None:
                raise WorkspaceError("RUN_NOT_FOUND", 404, last_verified_at)
            snapshot = deepcopy(snapshot)
            _check(type(snapshot) is dict and digest(snapshot) == expected_sha256, "SNAPSHOT_MISMATCH")
            self._load(snapshot, run_id, account_id, last_verified_at)
            self._header = dict(binding=self._binding, snapshot_sha256=expected_sha256,
                                last_verified_at=last_verified_at, read_only=True,
                                corrections=_corrections(corrections, self._binding, self._now))
            self._clickup = _maintenance(clickup, self._now)
        except WorkspaceError:
            raise
        except (KeyError, TypeError, ValueError, RecursionError) as exc:
            raise WorkspaceError("WORKSPACE_SOURCE_MISMATCH", 409) from exc

    def _load(self, snapshot, run_id, account_id, verified):
        self._binding = b = {k: snapshot[k] for k in BINDING}
        if "started_at" in snapshot:
            b["started_at"] = snapshot["started_at"]
        _check(b["run_id"] == run_id and b["account_id"] == account_id, "RUN_BINDING_MISMATCH")
        _check(b["mode"] in ("historical_replay", "current_paper", "isolated_control", "trial",
                             "paper_simulation", "actual_planning"), "UNSUPPORTED_MODE")
        _check(snapshot.get("status", "available") == "available", "SOURCE_NOT_READY")
        for key, value in b.items():
            if key.endswith("_sha256"):
                _hash(value)
            elif key == "event_upper_seq":
                _sequence(value)
            else:
                _text(value)
        published = _time(b["published_at"])
        _check(_time(b["valuation_at_utc"]) <= published, "PUBLICATION_TIME_MISMATCH")
        if published > self._now:
            raise WorkspaceError("RUN_NOT_VISIBLE", 404)
        _check(verified is None or published <= _time(verified), "VERIFICATION_BEFORE_PUBLICATION")
        expires = snapshot.get("expires_at")
        self._expired = expires is not None and _time(expires) <= self._now
        pages = snapshot["pages"]
        gaps = snapshot.get("gaps", {})
        _check(type(pages) is dict and pages.keys() <= _FIELDS.keys(), "INVALID_PAGE")
        _check(type(gaps) is dict and gaps.keys() <= set(PAGES), "INVALID_GAPS")
        self._gaps = {}
        for page, reasons in gaps.items():
            _check(type(reasons) is list, "INVALID_GAPS")
            self._gaps[page] = [_text(reason) for reason in reasons]
        self._pages = {key: _records(key, rows, b, published) for key, rows in pages.items()}
        settings = _settings(snapshot["config"], b, published)
        self._pages["personal"] = [settings]
        for name in ("risk_preference", "max_order_qty", "max_positions"):
            if name not in settings and "MISSING_" + name.upper() not in self._gaps.get("personal", []):
                self._gaps.setdefault("personal", []).append("MISSING_" + name.upper())

    def query(self, page, *, filters=None, record_id=None):
        _check(page in PAGES, "INVALID_PAGE", 400)
        filters = {} if filters is None else filters
        fields = _SETTINGS if page == "personal" else _FIELDS[page].split()
        _check(type(filters) is dict and filters.keys() <= _COMMON.union(fields) - {"evidence_ids", "counter_evidence"}
               and all(type(v) is int or (type(v) is str and v and v.strip() == v and v.isprintable())
                       for v in filters.values()), "INVALID_FILTER", 400)
        if record_id is not None:
            _check(type(record_id) is str and record_id.strip() == record_id and record_id,
                   "INVALID_RECORD_ID", 400)
        items = self._pages.get(page)
        gaps = list(self._gaps.get(page, ()))
        if items is None:
            gaps = gaps or ["SOURCE_NOT_PROVIDED"]
        else:
            items = [row for row in items if (record_id is None or row["record_id"] == record_id)
                     and all(type(row.get(k)) is type(v) and row[k] == v for k, v in filters.items())]
            for item in items:
                if item.get("missing_reason") and item["missing_reason"] not in gaps:
                    gaps.append(item["missing_reason"])
        if self._header["last_verified_at"] is None:
            gaps.append("VERIFICATION_TIME_UNKNOWN")
        expired = self._expired or any(
            row.get("valid_until") and _time(row["valid_until"]) <= self._now for row in items or ())
        if page == "personal" and items and items[0].get("expires_at"):
            expired |= _time(items[0]["expires_at"]) <= self._now
        if items is None:
            status, reason = "gap", gaps[0]
        elif expired:
            status, reason = "expired", "VALIDITY_ENDED"
        elif gaps:
            status, reason = "partial", gaps[0]
        elif not items:
            status, reason = "empty", "NO_MATCH" if record_id or filters else "NO_RECORDS"
        else:
            status, reason = "available", None
        result = dict(self._header, page=page, status=status, reason=reason, items=items, gaps=gaps)
        if page == "infrastructure":
            result["clickup"] = self._clickup
        return deepcopy(result)

    def export(self, page=None, *, filters=None, record_id=None):
        _check(self._can_export, "EXPORT_FORBIDDEN", 403)
        if page is not None:
            return self.query(page, filters=filters, record_id=record_id)
        _check(filters is None and record_id is None, "PAGE_REQUIRED", 400)
        return dict(deepcopy(self._header), pages={key: self.query(key) for key in PAGES})
