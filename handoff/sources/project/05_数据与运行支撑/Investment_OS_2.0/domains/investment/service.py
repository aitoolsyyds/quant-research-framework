"""Research host adapters. Use the caller's transaction and trusted receipt resolvers.

All handoffs are local, non-executable references. A received packet by itself
is never authorization to use a previous judgment or to generate a target.
"""
import json
import sqlite3
from contextlib import contextmanager
from copy import deepcopy
from datetime import date, datetime, timedelta
from decimal import Context, Decimal, ROUND_FLOOR, localcontext
from zoneinfo import ZoneInfo

from domains.control import contracts
from domains.control.tasks import _stamp
from domains.data_support import pipeline, releases
from domains.data_support.point_in_time import normalize_statement_amount
from domains.data_support.sources import ReadScope
from domains.data_support.universe import market_session
from domains.opportunities.store import research_decision
from domains.user_config.store import research_policy
from . import adoption, context, feedback, intake, judgment, policy, valuation, views


def install(db):
    if db.row_factory is not sqlite3.Row:
        raise ValueError("use sqlite3.Row on the host connection")
    for module in (contracts, policy, intake, views, adoption, context, judgment, feedback):
        module.install(db)


def evidence_reader(inbox, *, instrument_id, at, read_at, extract):
    """Resolve only current, authorized excerpts. extract is a host-verified typed annotation."""
    if _stamp(read_at) < _stamp(at):
        raise ValueError("read before cutoff")

    def resolve(key):
        current = inbox.verified_events_by_announcement(
            at, known_as_of=read_at, security_id=instrument_id)["events"]
        if not any(key in r["evidence_ids"] for r in current):
            return None
        rec = inbox.evidence(key)
        src = rec["source"]
        if not rec["quote"] or rec["status"] != "verified":
            return None
        fields = extract(key, rec["quote_sha256"])
        if not fields or set(fields) - {"kind", "amount", "unit", "currency", "period", "scope", "field"}:
            return None
        return dict(fields, id=key, instrument_id=instrument_id, verified=True,
                    source_version=src["source_sha256"], excerpt=rec["quote"],
                    locator=f'{src["document_id"]}/{src["page"]}/{src["location"]}',
                    available_at=max(_stamp(src["processed_at"]), _stamp(src["available_at"])))
    return resolve


class ResearchEvidence:
    """Connect host-authorized intake to research, never to execution.

    The trusted catalog maps stable located items to (subject, family, role).
    It includes companion announcements, independent of the user's selection.
    project(item, evidence_id, quote_sha256) returns a checked source kind and
    typed facts from that exact excerpt, or None. Neither lookup is a request field.
    """

    def __init__(self, inbox, *, instrument_id, at, read_at, catalog, project, mode="replay"):
        if mode not in ("research", "replay") or _stamp(read_at) < _stamp(at):
            raise ValueError("invalid research cutoff")
        self.inbox, self.instrument_id = inbox, context._text(instrument_id)
        self.at, self.read_at, self.mode = at, read_at, mode
        self.catalog, self.project = catalog, project

    @contextmanager
    def _checked(self, lookup):
        """Recheck source bindings after consumption, before returning or freezing."""
        db = self.inbox.db
        seen = {}

        def read(key):
            if key not in seen:
                seen[key] = deepcopy(lookup(key))
            return deepcopy(seen[key])

        db.execute("SAVEPOINT inv_research_sources")
        try:
            yield read
            for key, prior in seen.items():
                if context._body(lookup(key)) != context._body(prior):
                    raise PermissionError("research evidence changed during review")
        except BaseException:
            db.execute("ROLLBACK TO inv_research_sources")
            raise
        finally:
            db.execute("RELEASE inv_research_sources")

    def _revision(self, item, event):
        # Identical deliveries count once. Never substitute one locator for
        # another: the host binds each extraction to its own original span.
        choices = []
        for key in sorted(event["evidence_ids"]):
            record = self.inbox.evidence(key)
            src = record["source"]
            if not record.get("quote") or record["status"] != "verified":
                continue
            projected = self.project(item, key, record["quote_sha256"])
            if projected is None:
                continue
            kind, data = projected
            if data.get("instrument_id", src["security_id"]) != src["security_id"]:
                raise ValueError("annotation subject conflict")
            clocks = src.get("source_clocks", src)
            choices.append(dict(id=item, receipt_id=src["receipt_id"], revision_id=src["revision_id"],
                previous_revision_id=src["previous_revision"], document_id=src["document_id"] or event["family_id"],
                source=src["address"], source_kind=kind, locator=f'{src["page"]}/{src["location"]}',
                sha256=src["source_sha256"], excerpt=record["quote"], data=context._canonical(data),
                published_at=clocks["published_at"], available_at=clocks["available_at"],
                received_at=clocks["received_at"], read_at=clocks["processed_at"]))
        if not choices:
            return None
        if len({context._body([r["source_kind"], r["data"], r["excerpt"]]) for r in choices}) != 1:
            raise ValueError("conflicting annotations for one located revision")
        return min(choices, key=lambda r: (_stamp(r["read_at"]), r["receipt_id"]))

    @contextmanager
    def _sources(self, role, benchmark_id=None, observations=()):
        catalog = deepcopy(self.catalog())
        histories = {}

        def lookup(item):
            binding = catalog.get(item)
            if binding is None:
                return []
            subject, family, kind = binding
            if role == "event" and item in observations:
                if kind != "observation":
                    raise ValueError("expected an observation, not a research event")
                if subject not in (self.instrument_id, benchmark_id):
                    return []
            elif kind != role or subject != self.instrument_id:
                return []
            if subject not in histories:
                histories[subject] = self.inbox.revision_chains(
                    subject, as_of=self.at, read_at=self.read_at, mode=self.mode)
            if family not in histories[subject]:
                return None
            rows = histories[subject][family] or ()
            chain = [self._revision(item, event) for event in rows]
            return [] if None in chain else chain

        with self._checked(lookup) as resolve:
            yield resolve, catalog
            histories.clear()
            if catalog != self.catalog():
                raise PermissionError("research index changed during review")

    def macro(self, question, pins, *, paths=(), impact_scope=(), unknowns=()):
        with self._sources("macro") as (resolve, _):
            return context.macro_context(question, pins, resolve=resolve, as_of=self.at, mode=self.mode,
                                         paths=paths, impact_scope=impact_scope, unknowns=unknowns)

    def industry(self, industry, pins, *, valid_until, paths=()):
        with self._sources("industry") as (resolve, _):
            return context.industry_context(industry, pins, resolve=resolve, as_of=self.at, mode=self.mode,
                                            valid_until=valid_until, paths=paths)

    def company(self, pins, *, hypotheses=()):
        with self._sources("company") as (resolve, _):
            return context.company_context(self.instrument_id, pins, resolve=resolve, as_of=self.at,
                                           mode=self.mode, hypotheses=hypotheses)

    def event(self, snapshot_id, primary_id, *, windows, benchmark_id, observations=(), paths=()):
        if not self.inbox.db.in_transaction:
            raise ValueError("caller transaction required")
        observations = tuple(observations)
        measured = {item for item, _ in observations}
        if primary_id in measured:
            raise ValueError("primary event used as an observation")
        with self._sources("event", benchmark_id, measured) as (resolve, catalog):
            related, incomplete = [], False
            primary = catalog.get(primary_id)
            included = {primary[1]} if primary and primary[2] == "event" else set()
            for key, (subject, family, role) in sorted(catalog.items()):
                if role != "event" or subject != self.instrument_id or family in included:
                    continue
                rows = resolve(key)
                if rows is None:
                    continue
                if not rows:
                    incomplete = True
                    continue
                included.add(family)
                related.append(key)
            return context.event_context(self.inbox.db, snapshot_id, primary_id, instrument_id=self.instrument_id,
                resolve=resolve, as_of=self.at, mode=self.mode, windows=windows, benchmark_id=benchmark_id,
                related=related, observations=observations, paths=paths, unverified_companions=incomplete)

    def reason(self, claim, *, extract):
        if self.mode != "replay" or claim["instrument_id"] != self.instrument_id:
            raise ValueError("judgment requires same-subject replay")
        lookup = evidence_reader(self.inbox, instrument_id=self.instrument_id, at=self.at,
                                 read_at=self.read_at, extract=extract)
        with self._checked(lookup) as resolve:
            return judgment.reasoning(claim, resolve=resolve, at=self.at)


def _filing(inbox, security, document, at, usage, read_at):
    if not isinstance(document, str) or not document.strip() or not isinstance(security, str) or not security.strip():
        raise valuation.Gap("missing_filing_identity")
    if usage == "replay":
        events = inbox.verified_events_by_announcement(at, known_as_of=read_at, security_id=security)["events"]
    elif usage == "historical_research":
        # Public availability governs retrospective research. Never substitute an
        # earlier revision when the visible one has not yet been processed.
        events = inbox.history(at, security_id=security)
    else:
        raise valuation.Gap("unknown_usage")
    current = [e for e in events if e["document_id"] == document and e["current"]
               and e["status"] == "verified" and e["event_type"] == "earnings"]
    if len(current) != 1 or current[0]["processed_at"] > read_at:
        raise valuation.Gap("filing_not_available")
    record = inbox.evidence(current[0]["evidence_id"])
    if not record.get("quote"):
        raise valuation.Gap("missing_filing_excerpt")
    return record


def _statement_cells(record, layout):
    """Offsets are relative to the licensed excerpt, never to a mutable web page."""
    src, quote = record["source"], record["quote"]
    keys = {"currency", "unit", "basis", "dimension", "fiscalperiod", "start",
            "reportperiod", "kind", "spans"}
    if not isinstance(layout, dict) or set(layout) != keys or not isinstance(layout["spans"], dict):
        raise valuation.Gap("invalid_statement_layout")
    period = valuation.Period(layout["start"], layout["reportperiod"], layout["kind"])
    if (layout["dimension"], period.kind) not in (("ARY", "annual"), ("ARQ", "quarter")):
        raise valuation.Gap("inconsistent_fiscal_period")
    if layout["basis"] != "reported":
        raise valuation.Gap("statement_not_reported")
    cells, used = {}, set()
    for field, span in layout["spans"].items():
        if (not isinstance(span, (list, tuple)) or len(span) != 2
                or any(type(n) is not int for n in span) or not 0 <= span[0] < span[1] <= len(quote)):
            raise valuation.Gap("invalid_filing_span")
        start, end = span
        if ((start, end) in used or start and not quote[start-1].isspace()
                or end < len(quote) and not quote[end].isspace()):
            raise valuation.Gap("ambiguous_filing_span")
        used.add((start, end))
        token = quote[start:end]
        if field == "disclosed_margin_pct":
            value, unit, currency, scale = token, "percent", "-", "percent"
        else:
            fact = normalize_statement_amount(dict(layout, field=field, value=token))
            if not fact["usable"]:
                raise valuation.Gap(fact["reason"])
            value, unit, currency = fact["value"], fact["unit"], fact["currency"]
            scale = f'{layout["unit"]}*10^{fact["conversion"]["power10"]}'
        location = (f'{src["document_id"]}/{src["page"]}/{src["location"]}'
                    f'/{src["source_sha256"]}/{record["evidence_id"]}'
                    f'/{src["start"]+start}:{src["start"]+end}/{layout["fiscalperiod"]}/{scale}')
        cells[field] = valuation.Cell(
            src["security_id"], "statement", field, value, currency, unit, period, "reported",
            record["evidence_id"], src["revision_id"], location, src["available_at"],
            src["processed_at"], origin=src["document_id"])
    return cells


def evaluate_filing(inbox, *, instrument_id, document_id, at, read_at, usage, extract,
                    stage="S02-08", read_other=None, scenario=None, forecast_method=None,
                    valuation_method=None):
    """Recompute from a licensed filing and a trusted, independently indexed layout.

    extract(evidence_id, quote_sha256) resolves metadata and complete numeric
    spans only. Neither raw values nor a requested revision are caller inputs.
    read_other resolves non-statement groups on the same host snapshot.
    """
    def select():
        return _filing(inbox, instrument_id, document_id, cutoff, usage, seen)

    def cells_for(record):
        return _statement_cells(record, extract(record["evidence_id"], record["quote_sha256"]))

    def read(security, group, field, *clocks):
        if group == "statement":
            return cells[field]
        if read_other is None:
            raise KeyError(group)
        return read_other(security, group, field, *clocks)

    try:
        cutoff, seen = valuation._time(at), valuation._time(read_at)
        if seen < cutoff:
            raise valuation.Gap("read_before_cutoff")
        record = select()
        cells = cells_for(record)
        result = valuation.evaluate(stage, read_cell=read, security_id=instrument_id, as_of=at,
                                    read_at=read_at, usage=usage, scenario=scenario,
                                    forecast_method=forecast_method, valuation_method=valuation_method)
        current = select()
        if current != record or cells_for(current) != cells or select() != record:
            raise valuation.Gap("filing_changed_during_review")
        return result
    except (PermissionError, KeyError, valuation.Gap) as exc:
        reason = str(exc) if isinstance(exc, valuation.Gap) else (
            "filing_permission_denied" if isinstance(exc, PermissionError) else "missing_filing_index")
        return dict(stage=stage, security_id=instrument_id, as_of=at, read_at=read_at, usage=usage,
                    status="unavailable", reason=reason, facts={})


def valuation_terms(result, controls, *, scenario, at, read_at):
    """Combine a recomputed value with separately reviewed risk controls, never a model's price."""
    if (result.get("status") != "calculated" or result.get("stage") != "S02-10"
            or result["security_id"] != controls["instrument_id"]
            or _stamp(result["as_of"]) > _stamp(at) or _stamp(result["read_at"]) > _stamp(read_at)
            or _stamp(result["read_at"]) > _stamp(at) or _stamp(read_at) < _stamp(at) or controls["currency"] != result["valuation"]["currency"]
            or controls["basis"] != "raw" or not result.get("facts")):
        raise ValueError("valuation scope or time")
    if (controls.get("inputs_digest") != contracts.digest(result["facts"])
            or controls.get("quote_digest") != contracts.digest(result["facts"]["market/price"])):
        raise ValueError("stale valuation inputs or price observation")
    # Only source cells are pinned. Rebuild the derived values before using a price limit.
    def read_cell(security, group, field, cutoff, usage, read_at):
        cell = result["facts"][f"{group}/{field}"]
        return valuation.Cell(**(cell | {"period": valuation.Period(**cell["period"])}))

    try:
        rebuilt = valuation.evaluate("S02-10", read_cell=read_cell, security_id=controls["instrument_id"],
                                     as_of=result["as_of"], read_at=result["read_at"], usage=result["usage"],
                                     scenario=result["forecast"]["scenario"],
                                     forecast_method=result["forecast"]["method"],
                                     valuation_method=result["valuation"]["method"])
    except (KeyError, TypeError) as exc:
        raise ValueError("incomplete valuation") from exc
    if contracts.digest(rebuilt) != contracts.digest(result) or scenario not in ("low", "base", "high"):
        raise ValueError("valuation does not match reviewed inputs")
    value = rebuilt["valuation"]
    with localcontext(Context(prec=160)):
        cap = Decimal(value["value_per_share"][scenario]).quantize(Decimal("0.01"), rounding=ROUND_FLOOR)
    if not cap.is_finite() or cap <= 0 or Decimal(controls["quote"]) != Decimal(value["price"]):
        raise ValueError("price or cap mismatch")
    return dict(controls, valuation_cap=str(cap), valuation_ref=contracts.digest([result, scenario]))


def eligible(db, portfolio_id, identifier, *, at, read_at, resolve, review_terms,
             combined=False, score_ref=None, verify_score=None):
    if _stamp(read_at) < _stamp(at):
        raise ValueError("read before cutoff")
    item = judgment.current(db, identifier, at=at)
    if not item or item["state"] != "candidate":
        return dict(eligible=False, reason=item["state"] if item else "not_visible")
    card = item["card"]
    config = research_policy(db, portfolio_id, as_of=at, read_at=read_at, **{
        k: card[k] for k in ("instrument_id", "strategy_id", "account_id", "path")})
    if contracts.digest(review_terms(identifier, item["version"], card["decision_at"])) != card["terms_digest"]:
        return dict(eligible=False, reason="terms_changed")
    return judgment.handoff(db, identifier, at=at, resolve=resolve, policy=config, combined=combined,
                            score_ref=score_ref, verify_score=verify_score)


def transfer(db, portfolio_id, identifier, *, run_id, transfer_id, receipt_id, at, read_at, **host):
    if not db.in_transaction:
        raise ValueError("caller transaction required")
    result = eligible(db, portfolio_id, identifier, at=at, read_at=read_at, **host)
    if not result["eligible"]:
        return result
    data = {k: result["card"][k] for k in contracts.OBJECTS["ResearchCard"][1].split()}
    data.update({k: result["card"][k] for k in
                 ("judgment_id", "policy_version", "rule_version", "account_id", "gaps")})
    data.update(judgment_version=result["version"], first_visible_at=result["visible_at"],
                card_digest=result["sha256"])
    if result["score_ref"] is not None:
        data.update({k: result[k] for k in ("score_ref", "score_version", "score_digest")})
    payload = dict(run_id=run_id, transfer_id=transfer_id, as_of=at, schema_version=contracts.VERSION,
                   source_ref=identifier, object_type="ResearchCard", sender="01", receiver="02", data=data)
    # A conflicting receipt must not leave a new, unpaired send in the caller's transaction.
    db.execute("SAVEPOINT investment_transfer")
    try:
        packet = contracts.handle(db, "send", payload, now=read_at)["packet"]
        receipt = contracts.handle(db, "receive", dict(transfer_id=transfer_id, receiver="02",
                                   receipt_id=receipt_id, packet=packet), now=read_at)
    except BaseException:
        if db.in_transaction:
            db.execute("ROLLBACK TO investment_transfer")
            db.execute("RELEASE investment_transfer")
        raise
    db.execute("RELEASE investment_transfer")
    return dict(result, packet=packet, receipt=receipt, eligible=receipt["status"] == "received")


def register_study(db, portfolio_id, identifier, *, run_id, experiment_version, at, read_at, **host):
    result = eligible(db, portfolio_id, identifier, at=at, read_at=read_at, **host)
    if not result["eligible"]:
        return result
    def lookup(kind, key, *, as_of, read_at):
        if kind == "reviewed_card" and key == identifier:
            return judgment.current(db, key, at=as_of)
    return feedback.submit(db, run_id=run_id, card_id=identifier, version=result["version"],
                           experiment_version=experiment_version, as_of=at, read_at=read_at, resolve=lookup)


def read_close(packet, batches, dataset, scope, *, plan, licenses, now, expected_sha256, instrument_id):
    """05 -> 01. Revalidate identity and batch provenance, never turn split close into an order price."""
    if (plan["versions"]["transform"] != "split-close-v1"
            or plan["eligibility"].get(instrument_id) != "eligible"):
        raise ValueError("scope mismatch")
    independent = pipeline.prepare_close(batches, dataset, scope, plan=plan, licenses=licenses, now=now)
    if independent != packet:
        raise ValueError("changed snapshot")
    check = pipeline.check_delivery(packet, batches, receiver="01", expected_sha256=expected_sha256,
                                    plan=plan, licenses=licenses, now=now)
    if not check["accepted"]:
        raise ValueError(check["reason"])
    records = json.loads(packet)["records"]
    rows = [row for row in records if row["security_id"] == instrument_id]
    if len(rows) != 1:
        raise ValueError("ambiguous observation")
    row = rows[0]
    return dict(instrument_id=instrument_id, basis="split", available_at=row["available_at"],
                first_readable_at=max(map(_stamp, (row["available_at"], row["ingested_at"], row["processed_at"]))),
                price=row["values"]["price"], source_sha256=expected_sha256, as_of=plan["as_of"],
                purpose=plan["purpose"], mode=plan["mode"], execution_eligible=False)


def _research_sessions(calendars, first, last, at, replay):
    """Do not infer a holiday, weekend or closing hour from a missing price."""
    start, end = date.fromisoformat(first), date.fromisoformat(last)
    if (first != start.isoformat() or last != end.isoformat() or end < start
            or end > datetime.fromisoformat(at).astimezone(ZoneInfo("America/New_York")).date()):
        raise ValueError("invalid market window")
    sessions = {}
    for offset in range((end-start).days + 1):
        day = (start + timedelta(days=offset)).isoformat()
        result = market_session(calendars, "XNAS", day, as_of=at, replay=replay)
        if result["status"] == "unknown" or result["timezone"] != "America/New_York":
            raise ValueError("unverified market calendar")
        if result["status"] == "open":
            close = _stamp(result["session"]["close_utc"])
            if close > at:
                raise ValueError("session not closed")
            sessions[day] = dict(close=close, source=result["source"], version=result["version"])
    if len(sessions) < 2:
        raise ValueError("two trading sessions required")
    return sessions


def _current_batch(delivery, asset, at, seen, replay):
    # A correction may have arrived after the daily cutoff but before the
    # requested review. Never silently fall back to the earlier daily value.
    row, = (x for x in json.loads(delivery["packet"])["records"] if x["security_id"] == asset)
    batch, = row["batch_ids"]
    batches = delivery["batches"]
    _, receipt = batches.read_with_receipt(batch, purpose="research", as_of=seen)
    history = batches.revision_history(ReadScope(**receipt["scope"]),
        receipt["publication"]["document_id"], available_by=at)
    if replay:
        history = [r for r in history if _stamp(r["acquired_at"]) <= at]
    if not history or history[-1] != receipt:
        raise ValueError("superseded daily price")
    return row


def _market_point(delivery, pin, asset, day, close, purpose, mode, at, seen):
    if delivery is None or delivery.get("status") is None:
        return None, "missing_delivery_or_status"
    status, plan = delivery["status"], delivery["plan"]
    if (contracts.digest(status) != pin["status"] or status["snapshot_sha256"] != pin["close"]
            or status["instrument_id"] != asset or status["session"] != day):
        raise ValueError("session evidence mismatch")
    if (plan["purpose"] != purpose or plan["mode"] != mode or delivery["scope"]["market"] != "XNAS"
            or delivery["scope"]["asset_types"] != ["common_stock"]):
        raise ValueError("market scope mismatch")
    daily = _stamp(plan["as_of"])
    if datetime.fromisoformat(daily).astimezone(ZoneInfo("America/New_York")).date().isoformat() != day:
        raise ValueError("wrong daily snapshot")
    if daily > at:
        return None, "late_snapshot"
    point = read_close(delivery["packet"], delivery["batches"], delivery["dataset"], delivery["scope"],
                       plan=plan, licenses=delivery["licenses"], now=seen, instrument_id=asset,
                       expected_sha256=pin["close"])
    row = _current_batch(delivery, asset, at, seen, mode == "replay")
    observed, published, received, ready = (_stamp(status[k]) for k in
        ("observed_at", "available_at", "received_at", "processed_at"))
    if (not close <= observed <= _stamp(row["published_at"]) <= daily
            or not observed <= published <= received <= ready):
        raise ValueError("inconsistent market clocks")
    available = max(published, _stamp(point["available_at"]))
    readable = max(ready, point["first_readable_at"])
    if available > at or readable > seen or mode == "replay" and readable > at:
        return None, "status_not_ready"
    if status.get("suspended") is not False:
        return None, "suspended_or_unknown"
    if not judgment._money(point["price"]["value"]):
        return None, "unsupported_price_precision"
    return dict(**point["price"], observed_at=observed, available_at=available,
                received_at=max(received, _stamp(row["ingested_at"])), read_at=readable,
                source=intake._text(status["source_ref"]), locator=day + "/" + pin["close"] + "/" + pin["status"],
                sha256=contracts.digest(pin), revision_id=intake._text(status["version"])), None


def _market_window(scope, assets, first, last, at, seen, resolve_day):
    mode = scope["mode"]
    if mode not in ("historical", "replay") or not isinstance(scope["asset_ids"], (list,tuple)):
        raise ValueError("invalid market authorization")
    if assets[0] not in scope["asset_ids"]:
        raise PermissionError("instrument outside scope")
    sessions = _research_sessions(scope["calendars"], first, last, at, mode == "replay")
    series, trend_rows, gaps = {}, [], []
    for asset in assets:
        if asset not in scope["asset_ids"]:
            continue
        points = []
        for day, session in sessions.items():
            pin = scope["pins"].get(asset, {}).get(day)
            if pin is None:
                gaps.append([asset, day, "missing_pin"])
                continue
            point, gap = _market_point(resolve_day(asset, day, at, seen), pin, asset, day,
                                       session["close"], scope["purpose"], mode, at, seen)
            if gap:
                gaps.append([asset, day, gap])
                continue
            points.append(point)
            if asset == assets[0]:
                trend_rows.append(dict(instrument_id=asset, session=day, close=point["value"],
                    basis="split", currency=point["currency"], observed_at=point["observed_at"],
                    available_at=point["available_at"], first_readable_at=point["read_at"],
                    suspended=False, verified=True, source_ref=point["sha256"]))
        if len(points) == len(sessions):
            series[asset] = dict(frequency="daily", observations=points)
    trend = judgment.trend(trend_rows, instrument=assets[0], at=at, sessions=list(sessions),
                           closes={d:s["close"] for d,s in sessions.items()}, rule_version=scope["rule_version"])
    pin = contracts.digest([scope["scope_id"], scope["purpose"], mode, sessions, series, gaps, trend])
    packet = dict(id="market/" + pin, sha256=pin, version=scope["rule_version"], series=series)
    return packet, trend, gaps, next(iter(sessions.values()))["close"]


def _market_grant_active(scope, seen):
    """Check the current read grant independently of the historical cutoff and packet licenses."""
    required = {"scope_id", "purpose", "mode", "rule_version", "min_samples", "asset_ids", "calendars", "pins"}
    optional = {"valid_from", "valid_until", "revoked", "revoked_at", "withdrawn_at",
                "disposition", "status", "licensed", "eligible"}
    return (type(scope) is dict and required <= scope.keys() <= required | optional
            and releases._allows_read(scope)
            and ("valid_from" not in scope or _stamp(scope["valid_from"]) <= seen)
            and ("valid_until" not in scope or seen < _stamp(scope["valid_until"])))


def review_market(inbox, *, request_id, question, subject, path, scope_id, related,
                  first_day, last_day, at, read_at, resolve_scope, resolve_day):
    """D09-13 -> S02-01/12/17. Read-only market inputs, caller-owned transaction.

    resolve_scope(id, cutoff, read_time) supplies the current research grant,
    exchange calendar and independent daily snapshot and trading-status pins.
    resolve_day(asset, day, cutoff, read_time) supplies the authorized packet,
    batch readers and status evidence. Neither resolver is a request field.
    """
    db = inbox.db
    cutoff, seen = _stamp(at), _stamp(read_at)
    if not db.in_transaction or seen < cutoff:
        raise ValueError("research transaction and ordered clocks required")
    db.execute("SAVEPOINT research_market")
    try:
        task = inbox.submit(request_id, question, subject=subject, path=path, as_of=cutoff, origin="system")
        asset = task["scope"]["security_id"]
        result = dict(task=task, market=None, trend=None, gaps=[], execution_eligible=False)
        if asset is not None:
            assets = [asset] + [k for k in intake._fields(related) if k != asset]

            def grant():
                scope = resolve_scope(scope_id, cutoff, seen)
                if (not _market_grant_active(scope, seen) or scope["scope_id"] != scope_id
                        or inbox.identify(subject, cutoff) != asset):
                    raise PermissionError("research scope or security changed")
                return deepcopy(scope)

            auth = grant()
            window = (assets, first_day, last_day, cutoff, seen, resolve_day)
            packet, trend, gaps, start = _market_window(auth, *window)
            market = context.market_context(db, task["research_id"], packet["id"], scope_id=scope_id,
                asset_ids=assets, window=(start, cutoff), as_of=cutoff, min_samples=auth["min_samples"],
                resolve_market=lambda *_: packet, resolve_scope=lambda *_: auth["asset_ids"],
                mode="replay" if auth["mode"] == "replay" else "research")
            if grant() != auth or _market_window(auth, *window)[0] != packet or grant() != auth:
                raise ValueError("market delivery changed during review")
            result.update(market=market, trend=trend, gaps=gaps)
    except BaseException:
        if db.in_transaction:
            db.execute("ROLLBACK TO research_market")
            db.execute("RELEASE research_market")
        raise
    db.execute("RELEASE research_market")
    return result


class CitedViews:
    """Trusted research host for D09-17 → S02-03 → S01-05.

    The host authenticates the search context and independently binds each receipt
    to the original bytes, extracted text, physical page offset, index and approved
    search. The intake resolver controls retention, including reference-only use.
    Rebuild this reader with the actual check time for each request.
    """

    def __init__(self, inbox, *, access, context, now, resolve_pin, read_original):
        self.inbox, self.access, self.context = inbox, access, context
        self.now = _stamp(now)
        self.resolve_pin, self.read_original = resolve_pin, read_original

    def _match(self, src, cutoff):
        receipt = src["receipt_id"]
        pin = deepcopy(self.resolve_pin(receipt, cutoff, self.now))
        if (not pin or pin["receipt_id"] != receipt or pin["text_sha256"] != src["source_sha256"]
                or type(pin["page_start"]) is not int or not 0 <= pin["page_start"] <= src["start"]
                or src["processed_at"] > cutoff or cutoff > self.now):
            raise PermissionError("no matching research permission")
        # Ask for the effective version. Pinning the old revision in the request
        # would allow a valid historical match to conceal a subsequent revision.
        query = dict(paper_id=src["source_id"], as_of=cutoff, page=src["page"],
                     query=pin["query"], top_k=3)
        if pin["table"] is not None:
            query["table"] = pin["table"]
        result = self.access.search(query, context=self.context, now=self.now)
        if (result["status"] != "matches" or result["consumer"] != "01"
                or result["source_id"] != src["source_id"] or result["revision_id"] != src["revision_id"]
                or result["source_sha256"] != pin["document_sha256"]
                or result["index_sha256"] != pin["index_sha256"]
                or _stamp(result["available_at"]) != max(src["available_at"], src["received_at"])):
            raise PermissionError("no current index binding")
        matches = [hit for hit in result["hits"] if not hit["redacted"]
                   and hit["page"] == src["page"] and hit["table"] == pin["table"]
                   and hit["locator"] == src["location"]
                   and hit["exact_text_offset"] + pin["page_start"] == src["start"]
                   and len(hit["excerpt"]) == src["end"] - src["start"]
                   and intake._sha(hit["excerpt"]) == src["excerpt_sha256"]]
        if (len(matches) != 1 or pin != self.resolve_pin(receipt, cutoff, self.now)
                or self.inbox._lookup(receipt) != src):
            raise PermissionError("unverified citation or changed permission")
        return pin, matches[0]

    @staticmethod
    def _binding(task, src, pin, hit):
        return dict(source="intake/" + task["research_id"], version=contracts.digest([src, pin, hit]),
                    locator=intake._id(src["receipt_id"], "verified"),
                    fact_id=contracts.digest([src["document_id"] or src["source_id"], src["revision_id"],
                                              src["page"], src["start"], src["end"], src["excerpt_sha256"]]),
                    available_at=max(src["available_at"], src["received_at"]), read_at=src["processed_at"])

    @staticmethod
    def _card(record):
        return "view/" + contracts.digest(record)

    def resolve(self, db, record, ref, cutoff):
        """Resolve an opaque reference only in its original task, version and account."""
        if db is not self.inbox.db or not ref["source"].startswith("intake/") or cutoff > self.now:
            return None
        research_id, eid = ref["source"][7:], ref["locator"]
        try:
            task = self.inbox.task(research_id)
            scope = task["scope"]
            if (record["available_at"] != scope["as_of"] or not scope["security_id"]
                    or self.inbox.identify(scope["subject"], scope["as_of"]) != scope["security_id"]
                    or record["instrument_id"] != scope["security_id"]):
                return None
            card = self._card(record)
            link = intake._read(db, "links", intake._id(research_id, card, eid))
            stored = self.inbox.evidence(eid)
            src = stored["source"]
            if (link != dict(research_id=research_id, card_id=card, evidence_id=eid,
                             event_id=stored["event_id"], linked_at=record["recorded_at"], fields=[])
                    or stored["status"] != "verified" or src["security_id"] != record["instrument_id"]
                    or stored["quote_sha256"] != src["excerpt_sha256"]
                    or src["processed_at"] > scope["as_of"]):
                return None
            events = self.inbox.verified_events_by_announcement(cutoff, known_as_of=self.now,
                                                                security_id=src["security_id"])
            if not any(eid in event["evidence_ids"] for event in events["events"]):
                return None
            pin, hit = self._match(src, cutoff)
            if ref != self._binding(task, src, pin, hit):
                return None
        except (PermissionError, KeyError):
            return None
        return dict(ref, source=src["source_id"], version=src["revision_id"], locator=hit["locator"])

    def register(self, research_id, receipt_id, view_id, version, *, instrument_id, **note):
        """Commit no transaction here. Keep a missing-original receipt, never a preview as evidence."""
        from hashlib import sha256

        db = self.inbox.db
        if not db.in_transaction:
            raise ValueError("caller transaction required")
        task = self.inbox.task(research_id)
        scope = task["scope"]
        at = scope["as_of"]
        src = self.inbox._lookup(receipt_id)
        if (instrument_id != scope["security_id"] or instrument_id != src["security_id"]
                or self.inbox.identify(scope["subject"], at) != instrument_id):
            raise PermissionError("research identity mismatch")
        views._checks("view", view_id, version)
        saved = db.execute("SELECT version,recorded_at FROM inv_views_records WHERE kind='view' "
                           "AND record_id=? ORDER BY version DESC LIMIT 1", (view_id,)).fetchone()
        if saved and (saved[0] > version or saved[1] > self.now):
            raise ValueError("superseded or future opinion")
        retry = saved is not None and saved[0] == version
        recorded = saved[1] if retry else self.now
        pin, hit = self._match(src, at)
        original = self.read_original(receipt_id, self.now)
        text = None
        if original is not None:
            raw, text = original
            if (type(raw) is not bytes or sha256(raw).hexdigest() != pin["document_sha256"]
                    or type(text) is not str or intake._sha(text) != pin["text_sha256"]
                    or text[src["start"]:src["end"]] != hit["excerpt"]):
                raise ValueError("original or extraction changed")
        elif retry:
            raise PermissionError("cannot verify previous registration")
        if self._match(src, at) != (pin, hit):
            raise PermissionError("changed during read")
        db.execute("SAVEPOINT register_cited_view")
        try:
            frozen = self.inbox.freeze(receipt_id, text)
            eid = frozen["evidence_id"]
            if text is None:
                result = dict(status="missing_original", evidence_id=eid)
            else:
                ref = self._binding(task, src, pin, hit)
                views.register_view(db, view_id, version, instrument_id=instrument_id, **note,
                                    evidence=[ref], available_at=at, recorded_at=recorded)
                row = db.execute("SELECT kind,record_id,version,available_at,recorded_at,payload "
                                 "FROM inv_views_records WHERE kind='view' AND record_id=? AND version=?",
                                 (view_id, version)).fetchone()
                record = views._record(row)
                if not retry:
                    self.inbox.cite(research_id, eid, linked_at=recorded, card_id=self._card(record))
                result = views._view_at(record, self.now, "replay", db, self)
                if result["status"] == "evidence_unverified":
                    raise PermissionError("current citation unavailable")
                result["evidence_id"] = eid
            if self._match(src, at) != (pin, hit):
                raise PermissionError("changed during submission")
        except BaseException:
            if db.in_transaction:
                db.execute("ROLLBACK TO register_cited_view")
                db.execute("RELEASE register_cited_view")
            raise
        db.execute("RELEASE register_cited_view")
        return result


class _MissingComparison(Exception):
    """A missing input remains a coverage gap, never a zero return."""


def _comparison_time(record):
    return max(_stamp(record[k]) for k in ("available_at", "published_at", "received_at",
               "ingested_at", "processed_at", "first_readable_at", "first_visible_at") if k in record)


class _PeriodCheck:
    """Bind the three reports to independent decision and valuation sources.

    The host, not a report, supplies the frozen plan at decision time and a
    separately authenticated publication at review time. The latter binds
    report, verified target and valuation to one run per arm. Read only.
    """

    def __init__(self, period, read, db, at, now):
        self.period, self.read, self.db = period, read, db
        self.decision, self.end = _stamp(period["decision_at"]), _stamp(period["end_at"])
        self.at, self.now = at, now

    def source(self, kind, ref, cutoff):
        row = self.read(kind, ref, as_of=cutoff, read_at=self.now)
        if row is None:
            raise _MissingComparison(kind)
        return row

    def _cards(self, plan):
        from domains.quant.service import research_snapshot

        def cited(key):
            return self.source("judgment_source", key, self.decision)["value"]

        def terms(identifier, version, formed):
            row = self.source("judgment_terms", identifier, self.decision)
            if (type(row["version"]) is not int or row["version"] != version
                    or _stamp(row["decision_at"]) != _stamp(formed)):
                raise ValueError("wrong judgment terms")
            return row["value"]

        roster = self.source("research_coverage", self.period["research_ref"], self.decision)
        universe = self.source("universe", self.period["universe_ref"], self.decision)
        if (contracts.digest(roster) != plan["research_sha256"]
                or contracts.digest(universe) != plan["universe_sha256"]):
            raise ValueError("decision roster revised")
        reviewed = research_snapshot(
            self.db, portfolio_id=plan["portfolio_id"], references=roster["receipts"],
            as_of=self.decision, read_at=self.now, source_ref=self.period["research_ref"],
            resolve=cited, review_terms=terms,
        )
        cards = {card["instrument_id"]: card for card in reviewed["cards"]}
        if (len(cards) != len(reviewed["cards"]) or set(cards) != set(roster["members"])
                or not set(cards) <= set(universe["eligible"])
                or any(any(card[k] != plan[k] for k in ("account_id", "strategy_id", "path"))
                       for card in cards.values())):
            raise ValueError("unverified judgment roster")
        return cards

    def _target(self, arm, plan, pins, entry, cards, scores, score_expiry):
        from domains.quant.targets import verify

        record = plan["decisions"][arm]
        expected = record["expected"]
        packet = self.source("period_target", expected["decision_id"], self.decision)["packet"]
        target = verify(packet, expected)
        if (target["sha256"] != record["target_sha256"] or target["sha256"] != pins["target_sha256"]
                or expected["route"] != arm or expected["currency"] != self.period["currency"]
                or _stamp(expected["decision_at"]) != self.decision
                or _stamp(expected["earliest_execution_at"]) >= self.end
                or expected["universe_sha256"] != plan["snapshot_sha256"]
                or any(expected[k] != plan[k] for k in ("account_id", "mode", "strategy_id",
                                                         "config_id", "position_id", "data_snapshot"))
                or (arm != "research" and (record["score_sha256"] != self.period["score_sha256"]
                                           or _stamp(expected["valid_until"]) > score_expiry))):
            raise ValueError("target decision mismatch")
        selected = set()
        for leg, position in zip(expected["legs"], target["quantities"], strict=True):
            sid = leg["instrument_id"]
            if leg["action"] != "set_target" or not position["target_qty"]:
                continue
            selected.add(sid)
            if arm != "research" and sid not in scores:
                raise ValueError("selection without a score")
            if arm != "quant":
                card = cards.get(sid)
                if (not card or leg["judgment_ref"] != card["card_digest"]
                        or leg["buy_price_cap"] != card["buy_price_cap"]
                        or _stamp(card["valid_until"]) < _stamp(expected["valid_until"])):
                    raise ValueError("target judgment mismatch")
        if sorted(selected) != entry["selected"] or sorted(record["sample"]) != entry["sample"]:
            raise ValueError("selection does not match target or sample")
        return expected

    def _returns(self, expected, plan, pins, report, market, market_pin):
        from domains.performance.returns import analyze_returns, compare_benchmark

        run = expected["decision_id"]
        row = self.source("period_valuation", run, self.at)
        series = row["series"]
        basis = dict(run_id=run, strategy_ids=[expected["strategy_id"]], currency=expected["currency"],
                     fee_ref=self.period["cost_ref"], eligibility_ref=self.period["universe_ref"],
                     benchmark_ref=self.period["benchmark_ref"])
        basis.update({k: plan[k] for k in ("account_id", "mode", "config_id", "position_id",
                                           "scope", "valuation_basis", "cost_policy")})
        if (any(series.get(k) != v for k, v in basis.items())
                or series.get("execution_eligible") is not False
                or _stamp(series["checked_at"]) > _stamp(row["available_at"])
                or _comparison_time(row) > _stamp(report["available_at"])
                or _stamp(series["as_of"]) != self.end):
            raise ValueError("valuation scope or clock mismatch")
        trusted = dict(series=pins["series_sha256"], benchmark=market_pin)
        # Only the cumulative net figure is used. No annualization is inferred.
        result = analyze_returns(series, convention=None, trusted=trusted, as_of=self.at)
        if Decimal(expected["nav"]) * 100 != series["points"][0]["nav_cents"]:
            raise ValueError("opening wealth does not match valuation")
        if "positions" in series["points"][0]:
            quantities = {sid: pos["qty"] for sid, pos in series["points"][0]["positions"].items()}
            if quantities != expected["holdings"]:
                raise ValueError("opening holdings do not match valuation")
        if _stamp(result["start_at"]) != self.decision:
            raise ValueError("valuation start mismatch")
        comparison = compare_benchmark(series, market, kind=market["kind"], trusted=trusted, as_of=self.at)
        if comparison["status"] != "comparable":
            raise ValueError("benchmark evidence incomplete")
        net, index = result["cumulative_net_return"], comparison["cumulative_benchmark_return"]
        with localcontext(Context(prec=100)):
            unit = 100 if self.period["return_unit"] == "percent" else 1
            if Decimal(net) * unit != feedback._fixed(report["net_return"]):
                raise ValueError("net return does not match valuation")
            if Decimal(index) * unit != feedback._fixed(report["benchmark_return"]):
                raise ValueError("benchmark return mismatch")
        return dict(target_sha256=pins["target_sha256"], series_sha256=pins["series_sha256"],
                    report_sha256=pins["report_sha256"], fees_cents=result["fees_cents"],
                    net_return=net, benchmark_return=index, return_unit="fraction")

    def verify(self, comparison, scores, score_expiry):
        if self.db is None:
            raise _MissingComparison("judgment_register")
        key = self.period["period_id"]
        plan = self.source("comparison_plan", key, self.decision)
        published = self.source("comparison_publication", key, self.at)
        if (plan["period_sha256"] != contracts.digest(self.period)
                or plan["mode"] != "actual_planning" or plan["scope"] != "nasdaq_common"
                or set(plan["decisions"]) != set(feedback.ARMS)
                or len({a["expected"]["decision_id"] for a in plan["decisions"].values()}) != 3
                or published["plan_sha256"] != contracts.digest(plan)
                or set(published["results"]) != set(feedback.ARMS)):
            raise ValueError("unbound comparison plan or publication")
        cards = self._cards(plan)
        market = self.source("period_benchmark", self.period["benchmark_ref"], self.at)
        benchmark = market["benchmark"]
        if any(_stamp(row["available_at"]) > _stamp(market["available_at"])
               for row in [benchmark, *benchmark["periods"]] if "available_at" in row):
            raise ValueError("late benchmark input")
        arms = {}
        opening = None
        for arm in feedback.ARMS:
            report = self.source("period_result", self.period["result_refs"][arm], self.at)
            pins = published["results"][arm]
            if (_comparison_time(report) > _stamp(published["available_at"])
                    or _comparison_time(market) > _stamp(report["available_at"])):
                raise ValueError("invalid result publication order")
            if contracts.digest(report) != pins["report_sha256"]:
                raise ValueError("period report changed")
            target = self._target(arm, plan, pins, comparison["arms"][arm], cards, scores, score_expiry)
            portfolio = (Decimal(target["nav"]), target["holdings"])
            if opening is not None and portfolio != opening:
                raise ValueError("opening portfolios differ")
            opening = portfolio
            arms[arm] = self._returns(target, plan, pins, report, benchmark,
                                      published["benchmark_sha256"])
        return dict(plan_sha256=published["plan_sha256"], publication_sha256=contracts.digest(published),
                    cards={sid: card["card_digest"] for sid, card in cards.items()}, arms=arms)


class ResearchReview:
    """Read frozen F03 results through the host's independently authenticated resolver.

    The resolver checks the active account, rights and immutable source version
    at read_at. Protocols are registered before the test, independently of the
    result publisher. Only the host may supply the frozen comparison specification.
    No experiment, policy update, score generation or order is started here.
    """

    def __init__(self, resolve, *, at, read_at, research_db=None):
        self.at, self.now = feedback._clocks(at, read_at)
        self.resolve = resolve
        self.research_db = research_db

    @contextmanager
    def _snapshot(self, db=None, *, read_only=False):
        observed = {}
        changes = db.total_changes if read_only and db is not None else None

        def read(kind, ref, *, as_of, read_at):
            if read_at != self.now or as_of > self.at or not feedback._text(ref):
                raise ValueError("invalid review scope")
            key = (kind, ref, as_of)
            if key not in observed:
                observed[key] = deepcopy(self.resolve(kind, ref, as_of=as_of, read_at=read_at))
            row = observed[key]
            if row is None:
                return None
            if kind != "reviewed_card":
                if row.get("source_ref") != ref:
                    raise ValueError("wrong review reference")
                if not judgment._readable(row, as_of):
                    return None
            return deepcopy(row)

        if db is not None:
            if not db.in_transaction:
                raise ValueError("caller transaction required")
            db.execute("SAVEPOINT investment_review")
        try:
            yield read
            for (kind, ref, at), prior in observed.items():
                current = self.resolve(kind, ref, as_of=at, read_at=self.now)
                if contracts.digest(prior) != contracts.digest(current):
                    raise PermissionError("review evidence changed during use")
            if changes is not None and db.total_changes != changes:
                raise PermissionError("judgment register changed during use")
        except BaseException:
            if db is not None and db.in_transaction:
                db.execute("ROLLBACK TO investment_review")
                db.execute("RELEASE investment_review")
            raise
        if db is not None:
            db.execute("RELEASE investment_review")

    def _required(self, read, kind, ref, cutoff=None):
        row = read(kind, ref, as_of=cutoff or self.at, read_at=self.now)
        if row is None:
            raise PermissionError("review source unavailable: " + kind)
        return row

    def _review(self, read, finding):
        from domains.quant.evaluation import review_holdout

        inputs = self._required(read, "validation_inputs", finding["inputs_ref"])
        reviewed = _stamp(inputs["reviewed_at"])
        if (not reviewed <= _stamp(inputs["available_at"])
                or not judgment._readable(inputs, _stamp(finding["available_at"]))):
            raise ValueError("validation chronology conflict")
        # The actual lock time comes from the registry, never from the result.
        protocol = self._required(read, "validation_protocol", inputs["protocol_ref"])
        split = protocol["split"]
        frozen = _stamp(split["frozen_at"])
        locked = self._required(read, "validation_protocol", inputs["protocol_ref"], frozen)
        if contracts.digest(locked) != contracts.digest(protocol):
            raise ValueError("split revised after freeze")
        periods = inputs["periods"]
        if not periods or not all(row["run_id"] == protocol["run_id"] for row in periods):
            raise ValueError("mixed validation runs")
        result = review_holdout(periods, split, inputs["attempts"], as_of=inputs["reviewed_at"])
        if result["sha256"] != finding["holdout_sha256"]:
            raise ValueError("unbound validation finding")
        return protocol, result, periods

    def assess(self, db, assessment_id, *, policy_ref, report_ref, validation_ref):
        """S01-13. Reconstruct the attempt log. The four judgments must come from the independent review."""
        with self._snapshot(db) as read:
            item = self._required(read, "factor_validation", validation_ref)
            protocol, result, _ = self._review(read, item)
            split = protocol["split"]
            plan = self._required(read, "factor_plan", item["plan_ref"], _stamp(split["frozen_at"]))
            if (protocol["factor_plan_sha256"] != contracts.digest(plan)
                    or plan["protocol_ref"] != protocol["source_ref"]
                    or protocol["report_ref"] != report_ref or item["run_ref"] != result["run_id"]
                    or not _stamp(split["frozen_at"]) <= _stamp(item["started_at"]) <= _stamp(split["fit_at"])
                    or any(_stamp(x["at"]) < _stamp(item["started_at"]) for x in result["attempts"])):
                raise ValueError("wrong predeclared factor comparison")
            current = self._required(read, "factor_plan", item["plan_ref"])
            if contracts.digest(current) != contracts.digest(plan):
                raise ValueError("factor plan changed since freeze")
            attempts = dict.fromkeys(split["trial_ids"], "incomplete")
            for trial in result["attempts"]:
                attempts[trial["trial_id"]] = "failed" if trial.get("failure") is not None else "completed"
            complete = (set(attempts) == set(split["trial_ids"]) and "incomplete" not in attempts.values()
                        and split["log_complete"] is True)
            item.update(holdout="independent_untouched" if result["status"] == "held_out" else "exploratory",
                        attempts=attempts, manifest_complete=complete, evaluated_attempt_ref=split["test_trial_id"])

            def lookup(kind, ref, **clocks):
                if (kind, ref) == ("factor_validation", validation_ref):
                    return item
                if (kind, ref) == ("factor_report", report_ref):
                    return read(kind, ref, as_of=_stamp(item["started_at"]), read_at=self.now)
                return read(kind, ref, **clocks)

            return adoption.assess_factor(db, assessment_id, policy_ref=policy_ref, report_ref=report_ref,
                                          validation_ref=validation_ref, as_of=self.at, read_at=self.now,
                                          resolve=lookup)

    def attach(self, db, request_id, result_ref):
        """S02-19. Keep failed results and mismatches without endorsing a different experiment."""
        with self._snapshot(db) as read:
            req = feedback._stored(db, "inv_feedback_requests", request_id)
            if not req or req["as_of"] > self.at or req["read_at"] > self.now:
                raise ValueError("unknown request at cutoff")
            card = self._required(read, "reviewed_card", req["card_id"])
            if (card.get("state") == "withdrawn" or card["card"].get("withdrawn")
                    or type(card.get("version")) is not int
                    or card["version"] != req["card_version"] or card["judgment_id"] != req["card_id"]
                    or feedback._digest(card["card"]) != req["card_digest"]
                    or not judgment._readable(card, self.at, "visible_at")):
                raise PermissionError("original research card unavailable")
            item = self._required(read, "experiment_result", result_ref)
            protocol, result, periods = self._review(read, item)
            plan, split = req["plan"], result["plan"]
            gaps = []
            identity = {k: req[k] for k in ("request_id", "instrument_id", "card_digest",
                                             "experiment_version", "plan_sha256")}
            if (protocol.get("question") != identity or req["read_at"] > _stamp(split["frozen_at"])
                    or item["experiment_id"] != result["run_id"]):
                gaps.append("protocol_question")
            if (plan["measure"] != result["primary_metric"]
                    or _stamp(plan["start"]) != _stamp(split["test_start"])
                    or _stamp(plan["end"]) != _stamp(split["test_end"])):
                gaps.append("tested_window_or_measure")
            if result["status"] != "held_out":
                gaps.append("holdout")
            tested = {row["evidence"] for row in result["test"]}
            if not tested or any(not any(x["instrument_id"] == req["instrument_id"] for x in row["samples"])
                                 for row in periods if row["sha256"] in tested):
                gaps.append("subject_not_observed")
            return feedback.attach(db, request_id, result_ref, as_of=self.at, read_at=self.now,
                                   resolve=read, review_gaps=gaps)

    def compare(self, period):
        """S02-20. Read scores at the decision. Never use later label coverage as the scored roster."""
        from domains.quant.evaluation import review_handoff
        from domains.quant.factors import read_scores

        period = deepcopy(period)
        decision = _stamp(period["decision_at"])
        db = self.research_db
        with self._snapshot(db, read_only=True) as read:
            token = period["score_ref"]
            delivery = read("score_delivery", token, as_of=decision, read_at=self.now) if token else None
            scores = review = None
            if delivery is not None:
                batch = delivery["batch"]
                rows = read_scores(batch, at=decision, expected_sha256=period["score_sha256"])
                if (delivery["period_id"] != period["period_id"]
                        or delivery["universe_ref"] != period["universe_ref"]
                        or _stamp(delivery["decision_at"]) != decision
                        or batch["pool_digest"] != period["pool_sha256"]
                        or not _stamp(batch["inputs_known_at"]) <= _stamp(batch["as_of"])
                        <= _stamp(delivery["available_at"]) <= decision):
                    raise ValueError("wrong score delivery")
                review = review_handoff(batch, as_of=period["decision_at"],
                                        evidence=delivery.get("evidence", ()))
                scores = dict(source_ref=token, period_id=period["period_id"], decision_at=decision,
                              universe_ref=period["universe_ref"], available_at=delivery["available_at"],
                              members=[row["instrument_id"] for row in rows if row["score"] is not None])

            def lookup(kind, ref, **clocks):
                if kind == "score_batch":
                    return scores
                row = read(kind, ref, **clocks)
                if row and delivery is not None:
                    if kind == "universe":
                        coverage = batch["coverage"]
                        if (row["pool_sha256"] != period["pool_sha256"]
                                or set(row["eligible"]) != set(batch["members"])
                                or set(row["ineligible"]) != set(batch["exclusions"])
                                or len(row["unknown"]) != coverage["unknown"]
                                or len(row["candidate_ids"]) != coverage["candidate_total"]
                                or row["candidate_set_complete"] is not coverage["candidate_set_complete"]):
                            raise ValueError("wrong decision roster")
                    if (kind == "period_result" and row["arm"] in ("quant", "joint")
                            and row.get("score_sha256") != period["score_sha256"]):
                        raise ValueError("result belongs to another score batch")
                return row

            comparison = feedback.compare_period(period, as_of=self.at, read_at=self.now, resolve=lookup,
                                                 score_limits=review["limits"] if review else ())
            evidence = None
            if comparison["status"] == "comparable_common_sample":
                try:
                    verifier = _PeriodCheck(period, read, db, self.at, self.now)
                    evidence = verifier.verify(comparison, set(scores["members"]), _stamp(batch["valid_until"]))
                except (KeyError, TypeError, IndexError, AttributeError) as exc:
                    raise ValueError("incomplete comparison evidence") from exc
                except _MissingComparison as missing:
                    comparison["status"] = "not_comparable"
                    comparison["limitations"].append("missing_" + str(missing))
            if evidence is None:
                for entry in comparison["arms"].values():
                    entry.pop("net_return", None)
                    entry.pop("benchmark_return", None)
                comparison["differences"] = {k: {"status": "not_computable"}
                                              for k in comparison["differences"]}
            return dict(comparison, score_review=review, evidence=evidence, execution_eligible=False)
