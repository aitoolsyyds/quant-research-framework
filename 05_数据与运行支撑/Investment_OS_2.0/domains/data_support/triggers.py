"""D12 policy for AUTO-01. Only plans paused work. No timers, network or delivery.

The host supplies verified sessions, the effective policy, source observations
and receipt lookups. Mutations share the caller's control transaction.
"""
from dataclasses import asdict, dataclass
from datetime import datetime
from hashlib import sha256
import json
import re
from zoneinfo import ZoneInfo

from domains.control import tasks
from .universe import market_session


def _id(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}", value):
        raise ValueError("invalid trigger identifier")
    return value


def _hash(value):
    return sha256(tasks._json(value).encode("ascii")).hexdigest()


@dataclass(frozen=True)
class Rule:
    strategy: str
    version: str
    valid_from: str
    valid_to: str
    sources: tuple[str, ...]
    securities: tuple[str, ...]
    kinds: tuple[str, ...]
    calendar: str
    channel: str = "portal"


def install(db):
    tasks.install(db)
    db.execute("""CREATE TABLE IF NOT EXISTS support_plans (
        id TEXT PRIMARY KEY, body TEXT NOT NULL, digest TEXT NOT NULL, at TEXT NOT NULL,
        family TEXT NOT NULL, revision INTEGER NOT NULL, UNIQUE(family,revision))""")
    db.execute("""CREATE TABLE IF NOT EXISTS support_receipts (
        receipt_id TEXT PRIMARY KEY, plan TEXT NOT NULL REFERENCES support_plans(id),
        step TEXT NOT NULL, outcome TEXT NOT NULL, at TEXT NOT NULL, digest TEXT NOT NULL, recorded_at TEXT)""")
    if "recorded_at" not in {row[1] for row in db.execute("PRAGMA table_info(support_receipts)")}:
        db.execute("ALTER TABLE support_receipts ADD COLUMN recorded_at TEXT")


def _verify_receipt(plan, ref, step, outcome, at, recorded_at, digest):
    parts = [plan, ref, step, outcome, at]
    if recorded_at is not None:
        if tasks._stamp(recorded_at) < tasks._stamp(at):
            raise ValueError("receipt drift")
        parts.append(recorded_at)
    if _hash(parts) != digest:
        raise ValueError("receipt drift")


def _require_current(db, family, clock):
    """Never answer a past retry with newer state or infer when a legacy receipt arrived."""
    rows = db.execute("""SELECT p.id,p.at,r.receipt_id,r.step,r.outcome,r.at,r.recorded_at,r.digest
                         FROM support_plans p LEFT JOIN support_receipts r ON p.id=r.plan
                         WHERE p.family=?""", (family,))
    for plan, created, ref, step, outcome, at, recorded, digest in rows:
        if tasks._stamp(created) > clock:
            raise ValueError("future plan")
        if ref is not None:
            _verify_receipt(plan, ref, step, outcome, at, recorded, digest)
            if recorded is None:
                raise ValueError("unknown receipt time")
            if tasks._stamp(recorded) > clock:
                raise ValueError("future receipt")


def _config(rule):
    cfg = asdict(rule)
    for k in ("sources", "securities", "kinds"):
        cfg[k] = sorted({_id(v) for v in cfg[k]})
    for k in ("strategy", "version", "calendar"):
        _id(cfg[k])
    if rule.channel != "portal":
        raise PermissionError("delivery channel not enabled")
    return cfg


def _session(period, event, close_pair, cutoff):
    if period == "critical":
        return None
    if period not in ("daily", "weekly", "monthly"):
        raise ValueError("unsupported trigger")
    # Consecutive sessions are supplied by the verified market calendar.
    close, following = [tasks._stamp(v) for v in close_pair]
    market = ZoneInfo("America/New_York")
    day, nxt = [datetime.fromisoformat(v).astimezone(market).date() for v in (close, following)]
    if nxt <= day:
        raise ValueError("invalid session sequence")
    if event["event_id"] != day.isoformat() or close > cutoff:
        return "not_due"
    if period == "weekly" and day.isocalendar()[:2] == nxt.isocalendar()[:2]:
        return "not_due"
    if period == "monthly" and (day.year, day.month) == (nxt.year, nxt.month):
        return "not_due"
    return None


def register_session(db, rule, event, *, now, calendars, market, source_online, budget_status, ready_at):
    """Bind a daily/weekly/monthly observation to consecutive known sessions."""
    if event["kind"] not in ("daily", "weekly", "monthly"):
        raise ValueError("calendar trigger required")
    releases = list(calendars)
    closes = []
    for following in (False, True):
        result = market_session(releases, market, event["event_id"], as_of=now,
                                version=rule.calendar, next_session=following)
        if result["status"] != "open":
            return dict(status="not_due" if result["status"] == "closed" else "calendar_pending",
                        reason=result["reason"])
        closes.append(result["session"]["close_utc"])
    return register(db, rule, event, now=now, close_pair=closes, source_online=source_online,
                    budget_status=budget_status, ready_at=ready_at)


def register(db, rule, event, *, now, close_pair=None, source_online, budget_status, ready_at):
    """Return a durable review plan or an explicit reason for withholding it."""
    if not db.in_transaction:
        raise RuntimeError("control transaction required")
    cfg = _config(rule)
    clock = tasks._stamp(now, utc_only=True)
    if not tasks._stamp(rule.valid_from) <= clock < tasks._stamp(rule.valid_to):
        return {"status": "inactive"}
    if set(event) != {"source", "security_id", "kind", "event_id", "revision", "available_at",
                     "evidence_sha256", "finding", "prior_judgment", "open_targets", "filled"}:
        raise ValueError("event fields")
    source, security, kind, key = [_id(event[k]) for k in ("source", "security_id", "kind", "event_id")]
    if source not in rule.sources or security not in rule.securities or kind not in rule.kinds:
        raise PermissionError("outside policy")
    revision = event["revision"]
    if type(revision) is not int or not 1 <= revision < 2**63:
        raise ValueError("revision")
    tasks._hash(event["evidence_sha256"], "evidence")
    if source_online is not True:
        return {"status": "observation_interrupted"}
    if budget_status != "within_budget":
        return {"status": "budget_hold"}
    if tasks._stamp(event["available_at"]) > clock or ready_at is None or tasks._stamp(ready_at) > clock:
        return {"status": "data_pending"}
    if _session(kind, event, close_pair, clock):
        return {"status": "not_due"}
    finding = event["finding"]
    if finding not in {"opportunity", "conflict", "invalidated", "review"}:
        raise ValueError("unknown finding")
    prior = event["prior_judgment"]
    if prior is not None:
        _id(prior)
    if finding == "invalidated" and not prior:
        raise ValueError("prior judgment required")
    for name in ("open_targets", "filled"):
        values = event[name]
        if type(values) is not list or len({_id(v) for v in values}) != len(values):
            raise ValueError(name)
    if set(event["filled"]) & set(event["open_targets"]):
        raise ValueError("target simultaneously open and filled")
    # The same source event cannot acquire a new alert by changing its payload.
    identity = [rule.strategy, source, security, kind, key]
    _require_current(db, _hash(identity), clock)
    plan_id = _hash([*identity, revision])
    existing = db.execute("SELECT digest FROM support_plans WHERE id=?", (plan_id,)).fetchone()
    invalidate = finding == "invalidated"
    body = dict(event=event, config=cfg, scope="review_only",
                decision={"opportunity": "research", "conflict": "uncertain",
                          "invalidated": "withdraw", "review": "reassess"}[finding],
                cancel_targets=event["open_targets"] if invalidate else [],
                review_fills=event["filled"] if invalidate else [],
                issues=["evidence_conflict"] if finding == "conflict" else [],
                steps=["discover", "review", "portal"], scheduled=False)
    if existing:
        if existing[0] != _hash(body):
            raise ValueError("event or rule drift")
        return status(db, plan_id)
    newer = db.execute("SELECT 1 FROM support_plans WHERE family=? AND revision>?",
                       (_hash(identity), revision)).fetchone()
    if newer:
        raise ValueError("stale revision")
    task = dict(task_id=plan_id, category="review", business_key=plan_id, goal=kind,
                scope="review_only", config_version=rule.version, config_sha256=_hash(cfg),
                input_refs=["event"], input_sha256=_hash(event), params={"channel": rule.channel},
                paused=True)
    registered = tasks.handle(db, "submit", task, now=clock)
    if registered["status"] != "paused" or registered["replayed"]:
        raise RuntimeError("control identity already in use")
    db.execute("INSERT INTO support_plans VALUES(?,?,?,?,?,?)",
               (plan_id, tasks._json(body), _hash(body), clock, _hash(identity), revision))
    return status(db, plan_id)


def status(db, plan_id):
    row = db.execute("SELECT body,digest,at,family,revision FROM support_plans WHERE id=?", (_id(plan_id),)).fetchone()
    if row is None:
        raise KeyError("unknown plan")
    body = tasks._checked(row[0], row[1])
    event = body["event"]
    identity = [body["config"]["strategy"], event["source"], event["security_id"], event["kind"], event["event_id"]]
    if (_hash(identity) != row[3] or event["revision"] != row[4]
            or _hash([*identity, row[4]]) != plan_id):
        raise ValueError("plan identity drift")
    steps = body["steps"]
    history = []
    index = 0
    unknown = False
    for ref, step, outcome, at, digest, recorded in db.execute("""SELECT receipt_id,step,outcome,at,digest,recorded_at FROM
            support_receipts WHERE plan=? ORDER BY rowid""", (plan_id,)):
        _verify_receipt(plan_id, ref, step, outcome, at, recorded, digest)
        if index >= len(steps) or step != steps[index]:
            raise ValueError("receipt drift")
        history.append(dict(receipt_id=ref, step=step, outcome=outcome, at=at, recorded_at=recorded))
        unknown = outcome == "unknown"
        index += outcome == "confirmed"
    done = index == len(steps)
    newer = db.execute("SELECT id FROM support_plans WHERE family=? AND revision>? ORDER BY revision DESC LIMIT 1",
                       (row[3], row[4])).fetchone()
    return dict(body, plan_id=plan_id, created_at=row[2], history=history,
                superseded_by=newer[0] if newer else None,
                next_step=None if done or unknown or newer else steps[index],
                status="query_original" if unknown else "superseded" if newer else "confirmed" if done else "pending")


def observe(db, plan_id, ref, *, verifier, now):
    """Record an independently verified status, never call a delivery service."""
    if not db.in_transaction:
        raise RuntimeError("control transaction required")
    clock = tasks._stamp(now, utc_only=True)
    family = db.execute("SELECT family FROM support_plans WHERE id=?", (_id(plan_id),)).fetchone()
    if family is None:
        raise KeyError("unknown plan")
    _require_current(db, family[0], clock)
    before = status(db, plan_id)
    evidence = verifier(_id(ref))
    if (type(evidence) is not dict or set(evidence) != {"plan_id", "step", "outcome", "at"}
            or evidence["plan_id"] != plan_id):
        raise PermissionError("unverified receipt")
    step, result = evidence["step"], evidence["outcome"]
    at = tasks._stamp(evidence["at"])
    if not before["created_at"] <= at <= clock:
        raise ValueError("invalid receipt time")
    existing = db.execute("SELECT digest,recorded_at FROM support_receipts WHERE receipt_id=?", (ref,)).fetchone()
    if existing:
        if existing[0] != _hash([plan_id, ref, step, result, at, existing[1]]):
            raise ValueError("receipt drift")
        return before
    prior = before["history"]
    if prior and at < prior[-1]["at"]:
        raise ValueError("stale receipt")
    expected = prior[-1]["step"] if before["status"] == "query_original" else before["next_step"]
    if not expected or step != expected or result not in {"confirmed", "unknown", "not_applied"}:
        raise ValueError("step not eligible")
    digest = _hash([plan_id, ref, step, result, at, clock])
    db.execute("""INSERT INTO support_receipts(receipt_id,plan,step,outcome,at,digest,recorded_at)
                  VALUES(?,?,?,?,?,?,?)""", (ref, plan_id, step, result, at, digest, clock))
    return status(db, plan_id)


def _scope(valid):
    if not valid:
        raise ValueError("review source scope mismatch")


def _restore_input(request, recovery):
    from .storage import IsolatedStore
    home, index, target = recovery
    _scope(type(home) is type(target) is IsolatedStore and home is not target)
    ref = index["reference"]
    _scope(ref["name"] == request["object_id"] and ref["version"] == str(request["revision"])
           and ref["input_version"] == request["sha256"] and ref["writer"] == request["account"])
    try:
        result = home.restore(index, target)
        if not result["ok"]:
            raise ValueError("backup verification failed")
    except FileExistsError:
        # restore checks the independent copy and index before attempting its exclusive write.
        if target.lookup(ref["name"], ref["version"], ref["input_version"]) != ref:
            raise ValueError("different recovery target") from None
    return target.read(ref)


def _filing_signal(store, sid, key, at, data):
    from domains.investment.intake import Intake
    from domains.control.contracts import _fields
    _fields(data, {"event_id", "revision_id"})
    _scope(type(store) is Intake)
    report = store.verified_events_by_announcement(at, known_as_of=at, security_id=sid)
    rows = [r for r in report["events"] if r["family_id"] == key and r["security_id"] == sid]
    if len(rows) != 1 or any(r["family_id"] == key for r in report["gaps"]):
        raise PermissionError("filing not verified")
    row = rows[0]
    _scope(all(row[k] == v for k, v in data.items()))
    return ("opportunity" if row["reason"] == "new_event" else "review"), dict(revision=row["revision_id"])


def _watch_signal(db, sid, key, at, data):
    from domains.investment import judgment
    from domains.control.contracts import _fields
    _fields(data, {"version", "triggers", "links"})
    state = judgment.monitor(db, key, at=at, online=True, triggers=data["triggers"])
    _scope(state["instrument_id"] == sid and type(data["version"]) is int and state["version"] == data["version"])
    if state["status"] in {"withdrawn", "expired", "invalidated"}:
        impacts = judgment.impact(db, key, at=at, links=data["links"])
        _scope(len(impacts) == len(data["links"]))
        return "invalidated", dict(status=state["status"], impacts=impacts)
    return "review", dict(status=state["status"])


def _target_signal(sid, key, at, strategy, data):
    from domains.quant import targets
    from domains.control.contracts import _fields
    _fields(data, {"packet", "expected", "records"})
    expected = data["expected"]
    _scope(expected["decision_id"] == key and expected["strategy_id"] == strategy
           and tasks._stamp(expected["decision_at"]) <= at)

    def read(kind, ref, instrument):
        item = data["records"].get(instrument, {}).get(kind)
        if item and tasks._stamp(item["as_of" if kind == "book" else "at"]) > at:
            raise ValueError("future target evidence")
        return item

    report = targets.reconcile(data["packet"], expected=expected, read=read)
    rows = [r for r in report["rows"] if r["instrument_id"] == sid]
    _scope(len(rows) == 1 and report["execution_eligible"] is False)
    row = rows[0]
    complete = report["evidence_complete"]
    return ("review" if complete else "conflict"), dict(
        complete=complete, actual=row.get("actual"), unfilled=row.get("unfilled"))


def _signal(db, rule, request, data, intake):
    from domains.control.contracts import _fields, digest
    source, sid, key = (request[k] for k in ("source", "security_id", "object_id"))
    at = tasks._stamp(request["as_of"])
    if source == "S02-02":
        return _filing_signal(intake, sid, key, at, data)
    if source == "S02-16":
        return _watch_signal(db, sid, key, at, data)
    if source == "F03-07":
        from domains.quant.evaluation import review_handoff
        _scope("batch" in data and not data.keys() - {"batch", "labels", "holdout", "evidence"})
        batch = data["batch"]
        _scope(batch["batch_id"] == key and any(r["instrument_id"] == sid for r in batch["rows"]))
        report = review_handoff(**data, as_of=at)
        summary = dict(disposition=report["disposition"], scored=report["coverage"]["scored"],
                       label_gaps=len(report["label_gaps"]),
                       checks={k: v["status"] for k, v in report["checks"].items()})
        return ("review" if report["disposition"] == "all_checks_evidenced" else "conflict"), summary
    if source == "S04-14":
        return _target_signal(sid, key, at, rule.strategy, data)
    if source == "X11":
        from domains.execution.ledger import reconcile
        _fields(data, {"opening", "events", "snapshot", "authority", "marks"})
        _scope(data["opening"]["account_id"] == sid and data["authority"]["source_ref"] == key)
        pins = dict(history_digest=digest([data["opening"], data["events"]]),
                    authority_digest=digest(data["authority"]), marks_digest=digest(data["marks"]))
        result = reconcile(**data, checked_at=at, trusted=pins)
        state = result["status"]
        return ("review" if state == "reconciled" else "conflict"), dict(
            status=state, differences=len(result["differences"]))
    if source == "R09":
        from domains.execution.exposure import assess_faults
        _fields(data, {"health", "account"})
        _scope(data["account"]["account_id"] == sid and data["health"]["source_ref"] == key)
        result = assess_faults(**data, trusted={k: digest(v) for k, v in data.items()}, as_of=at)
        return ("conflict" if result["pause_new"] else "review"), dict(issues=result["issues"])
    if source == "S07-06":
        from domains.performance.returns import analyze_returns
        _fields(data, {"series", "convention"})
        _scope(data["series"]["account_id"] == sid and data["series"]["run_id"] == key)
        result = analyze_returns(**data, trusted={k: digest(v) for k, v in data.items()}, as_of=at)
        return "review", dict(periods=result["count"], cumulative_net_return=result["cumulative_net_return"])
    raise ValueError("unsupported review source")


def review_trigger(db, rule, request, *, decision_id, revision, now, online, load, intake=None,
                   recovery=None, calendars=None, market=None):
    """Host-only review of pinned evidence. No timers, network, orders or notifications."""
    from domains.control.contracts import _fields, digest
    from .pipeline import _authorize, _free_budget

    if not db.in_transaction:
        raise RuntimeError("control transaction required")
    _fields(request, {"source", "security_id", "object_id", "revision", "kind", "as_of", "ready_at",
                      "sha256", "account", "provider", "task_id", "resource_id"})
    request = dict(request)
    clock = tasks._stamp(now, utc_only=True)
    cfg = _config(rule)
    version = digest([cfg, request])
    key = _id(request["object_id"])
    tasks._hash(request["sha256"], "review bundle")
    if not tasks._stamp(rule.valid_from) <= clock < tasks._stamp(rule.valid_to):
        return {"status": "inactive"}
    if (request["source"] not in rule.sources or request["security_id"] not in rule.securities
            or request["kind"] not in rule.kinds):
        raise PermissionError("outside policy")
    if request["source"] not in {"S02-02", "S02-16", "F03-07", "S04-14", "X11", "R09", "S07-06"}:
        raise ValueError("unsupported review source")
    if request["kind"] not in {"critical", "daily", "weekly", "monthly"}:
        raise ValueError("unsupported trigger")
    if type(request["revision"]) is not int or not 1 <= request["revision"] < 2**63:
        raise ValueError("invalid revision")
    at = tasks._stamp(request["as_of"])
    if request["ready_at"] is None or not at <= tasks._stamp(request["ready_at"]) <= clock:
        return {"status": "data_pending"}

    def permitted():
        _authorize(db, decision_id, revision, request["account"], "review.plan", key, version, now)
        try:
            _free_budget(db, request, now)
        except PermissionError as error:
            if str(error) in {"quota_exhausted", "insufficient", "unknown", "missing"}:
                return False
            raise
        return True

    if not permitted():
        return {"status": "budget_hold"}
    if online is not True:
        return {"status": "observation_interrupted"}
    data = load(key) if recovery is None else _restore_input(request, recovery)
    if type(data) is not dict or digest(data) != request["sha256"]:
        raise ValueError("review evidence digest mismatch")
    if not permitted():
        return {"status": "budget_hold"}
    db.execute("SAVEPOINT reviewed_event")
    try:
        finding, summary = _signal(db, rule, request, data, intake)
        impacts = summary.get("impacts", [])
        kind = request["kind"]
        event_id = key if kind == "critical" else datetime.fromisoformat(at).astimezone(
            ZoneInfo("America/New_York")).date().isoformat()
        event = dict(source=request["source"], security_id=request["security_id"], kind=kind,
                     event_id=event_id, revision=request["revision"], available_at=request["ready_at"],
                     evidence_sha256=digest([version, summary]), finding=finding,
                     prior_judgment=key if request["source"] == "S02-16" else None,
                     open_targets=[r["id"] for r in impacts if r["action"] != "retain_and_reassess"],
                     filled=[r["id"] for r in impacts if r["action"] == "retain_and_reassess"])
        if digest(data) != request["sha256"] or not permitted():
            raise PermissionError("review basis changed")
        options = dict(now=now, source_online=True, budget_status="within_budget", ready_at=request["ready_at"])
        if kind == "critical":
            result = register(db, rule, event, **options)
        else:
            if not calendars or not market:
                raise ValueError("verified calendar required")
            result = register_session(db, rule, event, calendars=calendars, market=market, **options)
        if "plan_id" not in result:
            db.execute("ROLLBACK TO reviewed_event")
            return result
        return dict(result, summary=summary)
    except BaseException:
        db.execute("ROLLBACK TO reviewed_event")
        raise
    finally:
        db.execute("RELEASE reviewed_event")
