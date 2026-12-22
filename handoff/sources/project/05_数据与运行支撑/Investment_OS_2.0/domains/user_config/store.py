"""Separate research configuration and legacy simulation-only PortalHistory."""
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
import re
import sys
from uuid import uuid4

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[2] / "项目地图/V1.2并行分派/portal"))
from history import PortalHistory
from performance import document, instant, timestamp


ACCOUNT = "V12-LOCAL-SIMULATION"
MODE = "paper_simulation"
SCHEMA = "v12-simulation-policies-1"
STRATEGIES = {"value": "中长期价值", "short_term": "短期机会", "combined": "合并组合", "etf": "ETF 历史模拟",
              "cash_option": "现金结算期权历史模拟", "physical_option": "实物结算期权历史模拟"}
CURRENCIES = ("USD", "AUD", "CNY", "HKD", "EUR", "GBP", "JPY", "CAD", "CHF", "SGD", "NZD")
ACTIONS = {"block_new": "拒绝新增", "pause_and_review": "暂停新增并人工复核"}
EDITABLE = {
    "budget": "计划资金",
    "currency": "币种",
    "risk_preference": "风险偏好",
    "max_order_qty": "单笔数量上限",
    "max_positions": "最多持仓数",
    "max_position_pct": "单标的占净值上限（%）",
    "max_gross_exposure_pct": "总敞口上限（%）",
    "max_drawdown_pct": "最大回撤阈值（%）",
    "limit_action": "限额触发后的动作",
    "drawdown_action": "回撤触发后的动作",
    "expires_at": "失效时间",
}
REQUIRED = tuple(key for key in EDITABLE if key != "expires_at")
DECIMAL = re.compile(r"[0-9]{1,14}(?:\.[0-9]{1,6})?\Z")
INTEGER = re.compile(r"[0-9]{1,6}\Z")


@dataclass
class PolicyError(ValueError):
    code: str
    status: int = 422
    fields: tuple = ()

    def __str__(self):
        return self.code


def check(ok, code, status=422, fields=()):
    if not ok:
        raise PolicyError(code, status, tuple(fields))


def strategy_key(value):
    check(isinstance(value, str) and value in STRATEGIES, "INVALID_STRATEGY_SCOPE", 400)
    return value


def parse_at(value):
    try:
        return timestamp(value)
    except (ValueError, TypeError, OverflowError) as error:
        raise PolicyError("INVALID_TIME", 400) from error


def clean_settings(incoming):
    check(isinstance(incoming, dict) and set(incoming) <= set(EDITABLE), "UNKNOWN_SETTINGS", 400)
    result = {}
    for key in EDITABLE:
        value = incoming.get(key)
        check(value is None or isinstance(value, str) or (key == "max_positions" and type(value) is int),
              "INVALID_FIELD", fields=(key,))
        value = str(value).strip() if value is not None else ""
        if not value:
            result[key] = None
            continue
        if key in {"budget", "max_order_qty", "max_position_pct", "max_gross_exposure_pct", "max_drawdown_pct"}:
            check(DECIMAL.fullmatch(value), "INVALID_NUMBER", fields=(key,))
            number = Decimal(value)
            check(key != "budget" or number > 0, "BUDGET_MUST_BE_POSITIVE", fields=(key,))
            check(key not in {"max_position_pct", "max_drawdown_pct"} or number <= 100,
                  "PERCENTAGE_OUT_OF_RANGE", fields=(key,))
            value = format(number.normalize(), "f")
        elif key == "max_positions":
            check(INTEGER.fullmatch(value), "INVALID_NUMBER", fields=(key,))
            value = int(value)
        elif key == "currency":
            check(value in CURRENCIES, "UNSUPPORTED_PLANNING_CURRENCY", fields=(key,))
        elif key in {"limit_action", "drawdown_action"}:
            check(value in ACTIONS, "UNKNOWN_ACTION", fields=(key,))
        elif key == "risk_preference":
            check(len(value) <= 400, "PREFERENCE_TOO_LONG", fields=(key,))
        else:
            try:
                value = parse_at(value)
            except PolicyError as error:
                raise PolicyError(error.code, fields=(key,)) from error
        result[key] = value
    return result


def missing_settings(settings):
    return tuple(key for key in REQUIRED if settings.get(key) is None)


class SimulationPolicies(PortalHistory):
    """Per-scope compare-and-write plus the native checksummed history table."""

    def initialize(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if self.path.exists():
            with self.transaction() as db:
                is_native = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='portal_records'").fetchone()
                check(is_native, "NOT_A_USER_CONFIG_STORE", 409)
                marker = self.read_record(db, "namespace", SCHEMA, required=False)
                check(marker == {"schema": SCHEMA, "account_id": ACCOUNT, "mode": MODE},
                      "NOT_A_USER_CONFIG_STORE", 409)
            return
        with self.transaction(write=True) as db:
            self.put(db, "namespace", SCHEMA, ACCOUNT, {"schema": SCHEMA, "account_id": ACCOUNT, "mode": MODE})

    @staticmethod
    def decision(versions, strategy, at):
        candidates = [row for row in versions if row["strategy_id"] == strategy and row.get("mode") == MODE
                      and row["status"] in {"effective", "withdrawn"}
                      and instant(row["saved_at"]) <= instant(row["effective_at"]) <= at]
        if not candidates:
            return "missing", None
        latest = max(candidates, key=lambda row: instant(row["effective_at"]))
        if latest["status"] == "withdrawn":
            return "withdrawn", None
        if latest.get("expires_at") and instant(latest["expires_at"]) <= at:
            return "expired", None
        return "effective", latest

    @staticmethod
    def effective_at(configs, strategy_id, at):
        return SimulationPolicies.decision(configs, strategy_id, at)[1]

    @staticmethod
    def _verify_history(versions):
        """Replay the scope's transitions using only earlier revisions."""
        head = previous = pending = active = None

        def valid(condition):
            check(condition, "POLICY_HISTORY_INVALID", 409)

        try:
            for row in versions:
                saved = instant(row["saved_at"])
                valid(row["previous_revision"] == head and (previous is None or previous < saved))
                head, previous = row["config_id"], saved
                if row["status"] == "draft":
                    valid(row["effective_at"] is None)
                    pending = row
                    continue

                confirmation = row["confirmation"]
                valid(confirmation["at"] == row["effective_at"] == row["saved_at"])
                valid(isinstance(confirmation["surface"], str) and confirmation["surface"].strip())
                if active and active["expires_at"] and instant(active["expires_at"]) <= saved:
                    active = None
                valid(row["supersedes"] == (active["config_id"] if active else None))
                if row["status"] == "withdrawn":
                    valid(active is not None)
                    active = None
                    continue

                valid(row["status"] == "effective" and pending is not None)
                valid(row["draft_id"] == pending["config_id"] and not missing_settings(pending))
                valid(confirmation["draft_sha256"] == document(pending)[1])
                valid(all(type(row[k]) is type(pending[k]) and row[k] == pending[k] for k in EDITABLE))
                valid(not row["expires_at"] or instant(row["expires_at"]) > saved)
                active, pending = row, None
        except (KeyError, TypeError, ValueError, OverflowError) as error:
            raise PolicyError("POLICY_HISTORY_INVALID", 409) from error

    def scope_records(self, db, scope):
        strategy_key(scope)
        marker = self.read_record(db, "namespace", SCHEMA)
        check(marker == {"schema": SCHEMA, "account_id": ACCOUNT, "mode": MODE},
              "NOT_A_USER_CONFIG_STORE", 409)
        versions = []
        for identifier, owner in db.execute("SELECT id, owner FROM portal_records WHERE kind='config'"):
            row = self.read_record(db, "config", identifier)
            check(isinstance(row, dict) and owner == row.get("account_id") == ACCOUNT
                  and row.get("config_id") == identifier and row.get("mode") == MODE
                  and row.get("strategy_id") in STRATEGIES, "POLICY_HISTORY_INVALID", 409)
            if row["strategy_id"] == scope:
                versions.append(row)
        versions.sort(key=lambda row: instant(row["saved_at"]))
        self._verify_history(versions)
        return versions

    @staticmethod
    def state_for(versions, scope, as_of):
        at = instant(as_of)
        visible = [row for row in versions if instant(row["saved_at"]) <= at]
        current_status, active = SimulationPolicies.decision(visible, scope, at)
        newest = visible[-1]["config_id"] if visible else ""
        last_draft = next((row for row in reversed(visible) if row["status"] == "draft"), None)
        pending = last_draft if last_draft and not any(
            row.get("draft_id") == last_draft["config_id"] for row in visible if row["status"] == "effective") else None
        return {"account_id": ACCOUNT, "mode": MODE, "strategy": scope, "at": as_of, "revision": newest,
                "effective_status": current_status, "effective": active,
                "draft": pending, "latest_draft": last_draft, "versions": visible}

    def state(self, scope, at=None):
        strategy_key(scope)
        with self.transaction() as db:
            return self.state_for(self.scope_records(db, scope), scope, self.now() if at is None else parse_at(at))

    def mutate(self, action, scope, expected, surface, *, settings=None, draft_id=None, draft_hash=None, active_id=None,
               confirmed=False):
        strategy_key(scope)
        check(isinstance(expected, str), "EXPECTED_REVISION_REQUIRED", 400)
        check(action in {"draft", "activate", "withdraw"}, "UNKNOWN_ACTION", 400)
        check(action == "draft" or confirmed is True, "EXPLICIT_CONFIRMATION_REQUIRED", 409)
        details = clean_settings(settings) if action == "draft" else None
        with self.transaction(write=True) as db:
            versions = self.scope_records(db, scope)
            now = self.now()
            state = self.state_for(versions, scope, now)
            head = versions[-1]["config_id"] if versions else ""
            check(head == expected, "STALE_REVISION", 409)
            check(not versions or instant(now) > instant(versions[-1]["saved_at"]), "CLOCK_NOT_ADVANCED", 409)
            identifier = "policy-" + uuid4().hex
            common = {"config_id": identifier, "account_id": ACCOUNT, "strategy_id": scope, "mode": MODE,
                      "saved_at": now, "previous_revision": head or None}
            if action == "draft":
                result = {**common, **details, "status": "draft", "effective_at": None}
            elif action == "activate":
                draft, active = state["draft"], state["effective"]
                check(draft and draft["config_id"] == draft_id and document(draft)[1] == draft_hash,
                      "DRAFT_BINDING_CHANGED", 409)
                missing = missing_settings(draft)
                check(not missing, "REQUIRED_FIELDS_MISSING", fields=missing)
                check(not draft["expires_at"] or instant(draft["expires_at"]) > instant(now), "EXPIRY_MUST_BE_FUTURE",
                      fields=("expires_at",))
                result = {**draft, **common, "status": "effective", "effective_at": now,
                          "draft_id": draft_id, "supersedes": active["config_id"] if active else None,
                          "confirmation": {"surface": surface, "at": now, "draft_sha256": draft_hash}}
            else:
                active = state["effective"]
                check(active and active["config_id"] == active_id, "ACTIVE_BINDING_CHANGED", 409)
                result = {**common, "status": "withdrawn", "effective_at": now, "supersedes": active_id,
                          "confirmation": {"surface": surface, "at": now}}
            self._verify_history([*versions, result])
            self.put(db, "config", identifier, ACCOUNT, result)
        return result


def research_policy(db, portfolio_id, *, account_id, strategy_id, instrument_id, path, as_of, read_at):
    """Host lookup. Simulation settings never serve as a research authorization."""
    from domains.investment import policy
    from domains.control.tasks import _stamp
    cfg = policy.policy_at(db, portfolio_id, as_of=as_of, read_at=read_at)["configuration"]
    if not cfg or (cfg["account_id"], cfg["strategy_id"], cfg["currency"]) != (account_id, strategy_id, "USD"):
        return None
    refs = [ref for ref in cfg["goals"] if ref[:2] == [instrument_id, path]]
    if len(refs) != 1:
        return None
    goals = policy.goals_at(db, portfolio_id, instrument_id, as_of)
    goal = next((g for g in goals if g["path"] == path), None)
    if (not goal or [goal["revision"], goal["sha256"]] != refs[0][2:]
            or goal["conflicts"] or goal["missing"] or goal["currency"] != cfg["currency"]):
        return None
    expiry = min(_stamp(t) for t in [goal["valid_until"], cfg["expires_at"]] if t)
    if _stamp(as_of) >= expiry:
        return None
    return dict(status="effective", account_id=account_id, strategy_id=strategy_id,
                instrument_id=instrument_id, path=path, portfolio_id=portfolio_id, currency=cfg["currency"],
                policy_version=cfg["sha256"], mode=cfg["mode"], first_visible_at=cfg["first_visible_at"],
                effective_at=cfg["effective_at"], valid_until=expiry,
                confirmation_ref=cfg["confirmation_ref"], goal_version=goal["sha256"])
