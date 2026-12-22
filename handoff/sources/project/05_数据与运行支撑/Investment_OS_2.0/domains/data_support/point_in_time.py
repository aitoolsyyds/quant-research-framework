"""D09-08..10. Pure functions over decoded JSON. No source readers or clocks.

A version has a stable key, monotonically increasing integer revision, data,
effective_from, optional exclusive effective_to, published_at, available_at,
optional revised_at, verified=True and evidence_ref. Replay also needs
received_at and processed_at. All timestamps require an explicit UTC offset.
Verification is an upstream attestation, never inferred from a vendor date.

For legacy adapters the reader attaches partition_sha256 from the immutable
source to the raw row. Independent proof supplies the same digest, clock and
evidence fields, exact source_ref, security_id, currency and unit. Price proof
also specifies adjustment and actions. Its cell_sha256 is the SHA-256 of UTF-8
_json([kind, field, raw_row, proof_without_cell_sha256]), including the original
values and clocks before conversion. Kinds are price_grid, gp_history and
t7_financial. Both digests are lowercase hex. The caller authenticates proof
and checks partition bytes upstream. Only consume rows selected by as_of.
"""
from copy import deepcopy
from datetime import UTC, date, datetime
from decimal import Decimal
from hashlib import sha256
import json
import re


_UNITS = {"currency": 0, "元": 0, "千元": 3, "万元": 4, "百万元": 6, "亿元": 8}
# Explicitly supported reporting currencies. Unknown codes stay out of merges.
_CURRENCIES = frozenset("""
    USD CAD CNY HKD TWD EUR GBP JPY KRW INR AUD NZD SGD CHF DKK SEK NOK ILS
    BRL MXN ARS CLP COP PEN ZAR AED SAR IDR MYR PHP THB VND TRY PLN CZK HUF
""".split())
_FIELDS = {"gp": "gross_profit", "assets": "assets", "revenue": "revenue",
           "cor": "cost_of_revenue"}
_PRICES = {"closeadj": "full", "closeunadj": "raw", "close": "split",
           "high": "split", "low": "split", "open": "split"}
_USES = {"full": ("total_return",), "split": ("price_return",),
         "raw": ("execution", "ledger")}
_CLOCKS = ("published_at", "available_at", "revised_at", "effective_from",
           "effective_to", "received_at", "processed_at")


def _require(condition, reason):
    if not condition:
        raise ValueError(reason)


def _text(value):
    return isinstance(value, str) and bool(value) and value.strip() == value and value.isprintable()


def _time(value):
    _require(_text(value) and not value.endswith("-00:00") and re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
        r"(?:\.[0-9]{1,6})?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])", value),
        "invalid_timestamp")
    try:
        return datetime.fromisoformat(value).astimezone(UTC)
    except (ValueError, OverflowError) as exc:
        raise ValueError("invalid_timestamp") from exc


def _day(value):
    _require(_text(value) and re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value),
             "invalid_date")
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise ValueError("invalid_date") from exc


def _currency(value):
    _require(_text(value) and value in _CURRENCIES, "unknown_currency")
    return value


def _number(value):
    token = str(value)
    _require(type(value) in (int, float, str) and len(token) <= 256 and re.fullmatch(
        r"-?[0-9]+(?:\.[0-9]+)?(?:[Ee][+-]?[0-9]{1,3})?", token), "invalid_number")
    return Decimal(token)


def normalize_financial(row, target_unit="元"):
    """Scale a monetary fact exactly within one currency. No FX or period merge."""
    return _normalize_money(row, target_unit, _FIELDS)


_STATEMENT_AMOUNTS = {k: k for k in (
    "revenue", "operating_profit", "one_off_operating_gain", "recurring_operating_costs")}


def normalize_statement_amount(row):
    """Use the shared scaling rules without extending the feed's field dictionary."""
    return _normalize_money(row, "currency", _STATEMENT_AMOUNTS)


def _normalize_money(row, target_unit, fields):
    try:
        field = row.get("field")
        _require(_text(field), "unknown_field")
        field = fields.get(field, field)
        _require(field in fields.values(), "unknown_field")
        currency = _currency(row.get("currency"))
        _day(row.get("reportperiod"))
        dim, period = row.get("dimension"), row.get("fiscalperiod")
        _require(dim in ("ARY", "ARQ", "ART") and _text(period) and re.fullmatch(
            r"[0-9]{4}-" + ("FY" if dim == "ARY" else "Q[1-4]"), period), "unknown_period")
        unit = row.get("unit")
        _require(_text(unit) and unit in _UNITS and _text(target_unit)
                 and target_unit in _UNITS, "unknown_unit")
        power = _UNITS[unit] - _UNITS[target_unit]
        value = _number(row.get("value"))
        _require(field != "assets" or value >= 0, "negative_assets")
        # Shift the exponent directly to avoid rounding in the ambient decimal context.
        sign, digits, exponent = value.as_tuple()
        amount = format(Decimal((sign, digits, exponent + power)), "f")
        if "." in amount:
            amount = amount.rstrip("0").rstrip(".")
        return dict(usable=True, field=field, currency=currency, dimension=dim,
                    reportperiod=row["reportperiod"], fiscalperiod=period,
                    original_value=row["value"], value=amount if value else "0", unit=target_unit,
                    conversion={"from": unit, "to": target_unit, "power10": power})
    except ValueError as exc:
        return dict(usable=False, reason=str(exc))


def price_semantics(row):
    """Classify a documented price. Actions are separate ledger events, never reapplied."""
    try:
        field, basis = row.get("field"), row.get("adjustment")
        _require(_text(field) and _text(basis) and _PRICES.get(field) == basis,
                 "unverified_adjustment")
        _require(_number(row.get("value")) > 0, "nonpositive_price")
        currency = _currency(row.get("currency"))
        actions = row.get("actions")
        _require(isinstance(actions, list), "unknown_actions")
        seen = set()
        for event in actions:
            _require(isinstance(event, dict), "invalid_action")
            identifier, kind = event.get("event_id"), event.get("type")
            _require(_text(identifier) and identifier not in seen, "ambiguous_action")
            seen.add(identifier)
            _time(event.get("effective_at"))
            if kind in ("split", "reverse_split"):
                _require(_number(event.get("ratio")) > 0, "invalid_split")
            elif kind == "dividend":
                _require(_number(event.get("amount")) >= 0 and
                         event.get("currency", currency) == currency, "invalid_dividend")
            else:
                _require(kind == "exit", "unknown_action")
        return dict(usable=True, field=field, value=str(row["value"]), currency=currency,
                    adjustment=basis, uses=list(_USES[basis]), actions=deepcopy(actions))
    except ValueError as exc:
        return dict(usable=False, reason=str(exc), uses=[])


def _effective(row, instant=None):
    start = _time(row.get("effective_from"))
    end = _time(row["effective_to"]) if row.get("effective_to") is not None else None
    _require(end is None or start < end, "invalid_interval")
    return instant is None or (start <= instant and (end is None or instant < end))


def _known(row, instant=None, replay=False):
    """A revision can be known even when its corrected interval excludes the cutoff."""
    if "revised_at" in row:
        revised = _time(row["revised_at"])
        if instant is not None and revised > instant:
            return False
    published, available = _time(row.get("published_at")), _time(row.get("available_at"))
    _require(published <= available, "availability_before_publication")
    if instant is not None and available > instant:
        return False
    if replay:
        # An unrecorded, out-of-period version is irrelevant to replay. Never
        # suppress a completed correction or a contradiction in recorded clocks.
        if row.get("received_at") is None or row.get("processed_at") is None:
            if not _effective(row, instant):
                return False
        received = _time(row.get("received_at"))
        if received > instant:
            return False
        processed = _time(row.get("processed_at"))
        _require(received <= processed, "processing_before_receipt")
        return processed <= instant
    return True


def _verified(row):
    _require(row.get("verified") is True and _text(row.get("evidence_ref")), "unverified_source")
    _require(type(row.get("revision")) is int and row["revision"] >= 0, "invalid_revision")


def _json(obj):
    return json.dumps(obj, sort_keys=True, allow_nan=False, separators=(",", ":"))


def _digest(obj):
    return sha256(_json(obj).encode("utf-8")).hexdigest()


def _is_digest(value):
    return isinstance(value, str) and re.fullmatch("[0-9a-f]{64}", value) is not None


def _check_cell(kind, field, raw, proof):
    """Compare the original observation with the independently attested cell."""
    partition = raw.get("partition_sha256")
    _require(_is_digest(partition) and _is_digest(proof.get("partition_sha256")),
             "invalid_partition_sha256")
    _require(partition == proof["partition_sha256"], "partition_mismatch")
    attestation = proof.copy()
    expected = attestation.pop("cell_sha256", None)
    _require(_is_digest(expected), "invalid_cell_sha256")
    _require(_digest([kind, field, raw, attestation]) == expected, "cell_mismatch")


def _check_adapted(row):
    """Detect edits between adaptation and selection, including after JSON transport."""
    data = row["data"]
    # Pre-binding adapter output has the same keys and locator but no digests.
    legacy = "source_ref" in data and row["key"].startswith(('["price",', '["financial",'))
    if not legacy and "adapted_sha256" not in row and "cell_sha256" not in row:
        return
    payload = row.copy()
    expected = payload.pop("adapted_sha256", None)
    _require(_is_digest(expected) and _is_digest(payload.get("cell_sha256"))
             and _is_digest(data.get("partition_sha256")), "missing_cell_binding")
    _require(_digest(payload) == expected, "adapted_version_mismatch")


def as_of(records, cutoff, mode="research"):
    """Select one visible revision per key. Known invalid latest facts block fallback.

    The content hash covers the selected rows, mode and UTC cutoff only. Gaps
    are diagnostic and never include a future value or a future source locator.
    """
    _require(mode in ("research", "replay"), "invalid_mode")
    instant = _time(cutoff)
    replay = mode == "replay"
    candidates, gaps = {}, {}
    for row in records:
        key = row.get("key")
        _require(_text(key), "invalid_key")
        try:
            if not _known(row, instant, replay):
                continue
            _verified(row)
            bucket = candidates.setdefault(key, {})
            bucket.setdefault(row["revision"], []).append(row)
        except ValueError as exc:
            gaps.setdefault(key, set()).add(str(exc))

    visible = []
    for key, versions in sorted(candidates.items()):
        latest = versions[max(versions)]
        if key in gaps:
            continue
        if len(latest) != 1:
            gaps[key] = {"ambiguous_revision"}
            continue
        row = latest[0]
        data = row.get("data")
        if (row.get("usable", True) is not True or not isinstance(data, dict)
                or not data or data.get("usable", True) is not True):
            gaps[key] = {"unusable_data"}
            continue
        try:
            _check_adapted(row)
            if not _effective(row, instant):
                continue
        except ValueError as exc:
            gaps[key] = {str(exc)}
            continue
        fields = ["key", "revision", "evidence_ref", "published_at", "available_at",
                  "effective_from", "revised_at", "data"]
        if replay:
            fields.extend(("received_at", "processed_at"))
        visible.append({k: deepcopy(row[k]) for k in fields if k in row})

    snapshot = dict(cutoff=instant.isoformat(), mode=mode, rows=visible)
    snapshot["snapshot_id"] = _digest(snapshot)
    snapshot["gaps"] = [dict(key=k, reasons=sorted(v), strict_history=False)
                        for k, v in sorted(gaps.items())]
    return snapshot


def _adapt(key, sid, source, data, proof, *, kind, field, raw):
    """Bind a cell to an independent attestation, keeping held rows inspectable."""
    proof = proof if isinstance(proof, dict) else {}
    version = {k: proof[k] for k in (*_CLOCKS, "revision", "verified", "evidence_ref")
               if k in proof}
    version.update(key=key, data=dict(data, security_id=sid, source_ref=deepcopy(source)))
    try:
        _require(data.get("usable") is True, data.get("reason", "invalid_source"))
        _require(_text(sid) and re.fullmatch("SHARADAR:[1-9][0-9]*", sid), "invalid_security")
        _verified(version)
        _require(sid == proof.get("security_id") and _json(source) == _json(proof.get("source_ref")),
                 "source_mismatch")
        _require(data["currency"] == proof.get("currency") and data["unit"] == proof.get("unit"),
                 "unverified_currency_or_unit")
        _check_cell(kind, field, raw, proof)
        _known(version)
        _effective(version)
        observation = data.get("date", data.get("filing_date"))
        available = _time(version["available_at"])
        _require(_day(observation) <= available.date(), "future_observation")
        for event in data.get("actions", []):
            _require(_time(event["effective_at"]) <= available, "future_adjustment")
        version["data"]["partition_sha256"] = raw["partition_sha256"]
        version["cell_sha256"] = proof["cell_sha256"]
        version["usable"] = True
        version["adapted_sha256"] = _digest(version)
    except ValueError as exc:
        version.update(usable=False, reason=str(exc))
        version["data"]["usable"] = False
        if "uses" in version["data"]:
            version["data"]["uses"] = []
    return version


def _financial(record, source, proof, valid, *, kind, raw):
    field = record.get("field")
    sid = record.get("security_id")
    key = _json(["financial", sid, record.get("dimension"), record.get("reportperiod"), field])
    data = normalize_financial(record, "currency")
    if data["usable"]:
        try:
            _require(valid, "invalid_financial_source")
            _require(_number(record.get("source_value")) == _number(data["original_value"]),
                     "source_value_mismatch")
            _require(_day(record.get("filing_date")) >= _day(data["reportperiod"]),
                     "filing_before_period_end")
            data.update(filing_date=record["filing_date"], source_value=record.get("source_value"))
        except ValueError as exc:
            data = dict(usable=False, reason=str(exc))
    return _adapt(key, sid, source, data, proof, kind=kind, field=field, raw=raw)


def adapt_t7_financial(record, proof=None):
    """One T7FinancialReader.read results[].records[] fact. Ignore its modeled clock."""
    source = record.get("source_ref")
    expected = dict(ticker=record.get("ticker"), dimension=record.get("dimension"),
                    date=record.get("filing_date"), reportperiod=record.get("reportperiod"))
    valid = (record.get("status") == "valid_native_fact" and record.get("qualifiers") == []
             and record.get("unit") == "currency" and _text(record.get("ticker"))
             and isinstance(source, dict) and source.get("source_key") == expected
             and source.get("source_column") == record.get("field")
             and source.get("original_fiscalperiod") == record.get("fiscalperiod"))
    return _financial(record, source, proof, valid, kind="t7_financial", raw=record)


def adapt_gp_history(row, field, proof=None):
    """One ARQ/ARY history input cell, not the modeled ratio or branch output."""
    ordinal = row.get("ordinal")
    valid = (type(ordinal) is int and ordinal >= 0 and row.get("same_day_tie") is False
             and row.get("dimension") in ("ARY", "ARQ") and "release_state" not in row
             and _text(field) and field in _FIELDS)
    value = row.get(field) if valid else None
    record = dict(row, field=field, unit="currency", value=value, source_value=value,
                  filing_date=row.get("date"))
    return _financial(record, dict(ordinal=ordinal, field=field), proof, valid,
                      kind="gp_history", raw=row)


def adapt_price_grid(row, field, proof=None):
    """One price_grid partition row. A zero locator is valid, -1 denotes absence."""
    proof = proof if isinstance(proof, dict) else {}
    locator, mask = row.get("source_row_id"), row.get("field_issue_mask")
    permaticker = row.get("permaticker")
    sid = f"SHARADAR:{permaticker}" if type(permaticker) is int else None
    source = dict(source_row_id=locator, field=field)
    key = _json(["price", sid, row.get("date"), field])
    data = price_semantics(dict(field=field, value=row.get(field) if _text(field) else None,
                                currency=row.get("currency", proof.get("currency")),
                                adjustment=proof.get("adjustment"),
                                actions=proof.get("actions")))
    if type(locator) is not int or locator < 0 or type(mask) is not int or mask != 0:
        data = dict(usable=False, reason="missing_or_flagged_quote", uses=[])
    elif data["usable"]:
        data.update(date=row.get("date"), unit=data["currency"] + "/share")
    return _adapt(key, sid, source, data, proof, kind="price_grid", field=field, raw=row)
