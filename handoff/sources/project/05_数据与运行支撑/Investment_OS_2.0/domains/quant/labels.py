"""F03-04. Ex-post USD economic wealth only. No fills or portfolio state.

The host supplies a verified schedule of permissible instants and D09 records
keyed by permanent ID, one version per complete valuation interval. The first
eligible instant is fixed before looking at quotes. Missing prices never move it.
"""
from datetime import timedelta
from decimal import Decimal, localcontext

from domains.control.contracts import _fields, _text, digest
from domains.data_support import point_in_time as pit
from .factors import _CONTEXT, _header, _seal, _snapshot, read_scores


def _interval(batch, plan):
    signal = pit._time(batch["as_of"])
    _text(plan.get("source_ref"))
    _text(plan.get("policy_id"))
    if (plan.get("verified") is not True or pit._time(plan.get("available_at")) > signal
            or plan.get("horizon") != batch["definition"]["horizon"]):
        raise ValueError("missing or inconsistent predeclared label plan")
    delay = plan.get("delay_seconds")
    if type(delay) is not int or delay < 0:
        raise ValueError("invalid delay")
    entries = plan.get("allowed_entries")
    if type(entries) is not list:
        raise ValueError("missing session schedule")
    times = [pit._time(t) for t in entries]
    if times != sorted(set(times)):
        raise ValueError("duplicate or unordered entry")
    try:
        earliest = signal + timedelta(seconds=delay)
    except OverflowError as exc:
        raise ValueError("invalid delay") from exc
    for i, instant in enumerate(times):
        if instant > signal and instant >= earliest:
            if instant >= pit._time(batch["valid_until"]) or instant >= pit._time(plan.get("exit_at")):
                raise ValueError("expired or inverted label interval")
            return entries[i], plan["exit_at"]
    raise ValueError("no allowed entry strictly after signal")


def _wealth(data, plan, entry, exit_at, sid):
    """Unit-share valuation from raw quotes plus ordered, non-reinvested claims."""
    _fields(data, "basis currency policy_id entry_at exit_at entry_price exit_price events events_complete".split())
    if (data["basis"] != "raw" or data["currency"] != "USD" or data["policy_id"] != plan["policy_id"]
            or pit._time(data["entry_at"]) != pit._time(entry) or pit._time(data["exit_at"]) != pit._time(exit_at)):
        raise ValueError("quote basis, policy or planned interval mismatch")
    if data["entry_price"] is None:
        return "missing_entry_quote", None
    start = pit._number(data["entry_price"])
    if start <= 0:
        raise ValueError("invalid entry quote")
    if data["events_complete"] is not True:
        return "action_unresolved", None
    if type(data["events"]) is not list:
        raise ValueError("missing action history")
    shares, claims, terminal = Decimal(1), Decimal(0), None
    seen, ordered = set(), {}
    for event in data["events"]:
        if event.get("security_id") != sid:
            raise ValueError("action belongs to another or unknown security")
        event_id = _text(event.get("event_id"))
        _text(event.get("source_ref"))
        when = pit._time(event.get("effective_at"))
        sequence = event.get("sequence")
        if (type(sequence) is not int or sequence < 0 or (when, sequence) in ordered or event_id in seen
                or not pit._time(entry) < when <= pit._time(exit_at)):
            raise ValueError("duplicate, ambiguous or out-of-interval action")
        seen.add(event_id)
        ordered[when, sequence] = event
    for key in sorted(ordered):
        event = ordered[key]
        kind = event.get("type")
        if terminal is not None:
            raise ValueError("action after terminal event")
        if kind == "split":
            ratio = pit._number(event.get("ratio"))
            if ratio <= 0:
                raise ValueError("invalid split")
            shares *= ratio
        elif kind in ("dividend", "delist"):
            if event.get("currency") != "USD":
                raise ValueError("inconsistent action currency")
            if event.get("amount") is None:
                return ("delisted_unresolved" if kind == "delist" else "action_unresolved"), None
            amount = pit._number(event["amount"])
            if amount < 0:
                raise ValueError("negative distribution")
            if kind == "dividend":
                _text(event.get("entitlement_ref"))
                quantity = pit._number(event.get("entitled_shares"))
                if quantity < 0:
                    raise ValueError("invalid entitlement")
                claims += quantity * amount
            else:
                terminal = shares * amount
        else:
            return "action_unresolved", None
    if terminal is not None:
        if data["exit_price"] is not None:
            raise ValueError("terminal value conflicts with exit quote")
        end = terminal + claims
    else:
        if data["exit_price"] is None:
            return "missing_exit_quote", None
        quote = pit._number(data["exit_price"])
        if quote <= 0:
            raise ValueError("invalid exit quote")
        end = shares * quote + claims
    return "valid", dict(entry_wealth=str(start), exit_wealth=str(end),
                         forward_return=str(end / start - 1), actions=[ordered[k] for k in sorted(ordered)])


def build_labels(batch, plan, valuations, *, as_of):
    """Produce one separate status row per eligible instrument, including unscored names.

    Supplied D09 available_at covers the valuation and ALL underlying actions.
    A delist amount is residual USD per then outstanding share. Dividend
    entitlements are evidenced quantities per initial share. No implicit zeros.
    """
    read_scores(batch, at=batch["as_of"], expected_sha256=batch["sha256"])
    instant = pit._time(as_of)
    if instant < pit._time(batch["as_of"]):
        raise ValueError("label review before signal")
    entry, exit_at = _interval(batch, plan)
    chosen, gaps, snapshot = _snapshot(valuations, batch["members"], as_of, batch["replay"])
    rows = {}
    for sid in batch["members"]:
        row = dict(entry_at=entry, exit_at=exit_at, label_known_at=None, forward_return=None,
                   evidence_ref=None, status="missing_valuation", reasons=gaps.get(sid, []))
        record = chosen.get(sid)
        if pit._time(exit_at) > instant:
            row["status"] = "not_matured"
        elif record:
            clocks = [record[k] for k in ("available_at", "revised_at", "processed_at", "effective_from")
                      if k in record]
            known = max(clocks, key=pit._time)
            if pit._time(record["published_at"]) < pit._time(exit_at):
                raise ValueError("valuation published before interval end")
            with localcontext(_CONTEXT):
                status, result = _wealth(record["data"], plan, entry, exit_at, sid)
            row.update(status=status, label_known_at=known, evidence_ref=record["evidence_ref"],
                       revision=record["revision"])
            if result:
                row.update(result)
        rows[sid] = row
    return _seal(kind="labels", **_header(batch, as_of), batch_digest=batch["sha256"],
                 signal_available_at=batch["as_of"], plan_digest=digest(plan), policy_id=plan["policy_id"],
                 horizon=plan["horizon"], source_snapshot=snapshot, entry_at=entry, exit_at=exit_at,
                 return_unit="decimal", currency="USD", rows=rows,
                 coverage=dict(expected=len(rows), valid=sum(r["status"] == "valid" for r in rows.values())))
