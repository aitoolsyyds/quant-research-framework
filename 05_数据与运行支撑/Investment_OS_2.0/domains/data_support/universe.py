"""Point-in-time security, exchange calendar and eligibility queries on JSON data."""

from collections import defaultdict
from copy import deepcopy
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from hashlib import sha256
import json
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


def _timestamp(value):
    if not isinstance(value, str) or "T" not in value:
        raise ValueError("expected ISO timestamp with UTC offset")
    parsed = datetime.fromisoformat(value)
    if parsed.utcoffset() is None:
        raise ValueError("expected ISO timestamp with UTC offset")
    return parsed


def _date(value):
    parsed = date.fromisoformat(value)
    if value != parsed.isoformat():
        raise ValueError("expected ISO calendar date (YYYY-MM-DD)")
    return parsed


def _text(value, field):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} must be a nonempty string")
    return value


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _visible_at(row, cutoff, replay):
    value = row.get("available_at")
    if value is None:
        return None
    available = _timestamp(value)
    if available > cutoff:
        return None
    if replay:
        if row.get("received_at") is None or row.get("processed_at") is None:
            return None
        received = _timestamp(row["received_at"])
        if received > cutoff:
            return None
        processed = _timestamp(row["processed_at"])
        if processed < received:
            raise ValueError("processed_at precedes received_at")
        if processed > cutoff:
            return None
    return available


def _latest(records, cutoff, replay, key_fields):
    # Select the revision before evaluating its effective interval.
    latest = {}
    for record in records:
        available = _visible_at(record, cutoff, replay)
        if available is None:
            continue
        key = tuple(_text(record[field], field) for field in key_fields)
        _text(record["version"], "version")
        if key not in latest or latest[key][0] < available:
            latest[key] = (available, {})
        if latest[key][0] == available:
            visible = record if replay else {
                k: v for k, v in record.items() if k not in {"received_at", "processed_at"}
            }
            latest[key][1][_json(visible)] = visible
    return [(key, [rows[k] for k in sorted(rows)]) for key, (_, rows) in sorted(latest.items())]


def _effective(row, at):
    start = _timestamp(row["valid_from"])
    end_value = row.get("valid_to")
    end = _timestamp(end_value) if end_value is not None else None
    if end is not None and end <= start:
        raise ValueError("valid_to must be later than valid_from")
    return start <= at and (end is None or at < end)


def _option_terms(option):
    underlying = _text(option["underlying_id"], "underlying_id")
    expiry = _date(option["expiry"])
    right = option["right"]
    if right not in {"call", "put"}:
        raise ValueError("option right must be call or put")
    try:
        strike = Decimal(str(option["strike"]))
        multiplier = Decimal(str(option["multiplier"]))
    except InvalidOperation as exc:
        raise ValueError("invalid option strike or multiplier") from exc
    if not (strike.is_finite() and multiplier.is_finite() and strike >= 0 and multiplier > 0):
        raise ValueError("invalid option strike or multiplier")
    return underlying, expiry, right, strike, multiplier


def security_master(records, at, *, replay=False):
    """Return effective mapping records and issues at one offset-aware timestamp.

    JSON rows require source, record_id, version, available_at, valid_from,
    security_id, source_id, symbol, market and asset_type. Revisions retain the
    same (source, record_id). valid_to is exclusive and may be null. Rows may
    include name, share_class and corporate_action. Option rows supply option
    terms (underlying_id, expiry, right, strike, multiplier). A rename links
    through the supplied security_id. Replay also requires received_at and
    processed_at, both at or before at.
    """
    cutoff = _timestamp(at)
    rows = []
    issues = []
    keys = defaultdict(set)
    instruments = defaultdict(set)
    for (source, record_id), revisions in _latest(records, cutoff, replay, ("source", "record_id")):
        active = [row for row in revisions if _effective(row, cutoff)]
        if not active:
            continue
        if len(revisions) > 1:
            issues.append({"code": "revision_conflict", "source": source, "record_id": record_id,
                           "alternatives": active})
            continue
        row = active[0]
        security_id = _text(row["security_id"], "security_id")
        source_id = _text(row["source_id"], "source_id")
        symbol = _text(row["symbol"], "symbol")
        market = _text(row["market"], "market")
        asset_type = _text(row["asset_type"], "asset_type")
        terms = _option_terms(row["option"]) if asset_type == "option" else None
        share_class = row.get("share_class")
        if share_class is not None:
            _text(share_class, "share_class")
        instruments[security_id].add((asset_type, share_class, terms))
        keys["source_id_conflict", source, source_id].add(security_id)
        keys["symbol_conflict", market, symbol].add(security_id)
        rows.append(row)
    for (code, namespace, value), identities in sorted(keys.items()):
        if len(identities) > 1:
            issues.append({"code": code, "key": [namespace, value], "security_ids": sorted(identities)})
    for security_id, definitions in sorted(instruments.items()):
        # Vendors may omit share_class; conflicting explicit classes are different evidence.
        if len({(kind, terms) for kind, _, terms in definitions}) > 1 or len({
            share for _, share, _ in definitions if share is not None
        }) > 1:
            issues.append({"code": "instrument_conflict", "security_ids": [security_id]})
    return deepcopy({"at": cutoff.isoformat(), "records": rows, "issues": issues})


def resolve_security(records, at, *, source=None, source_id=None, symbol=None, market=None, replay=False):
    """Resolve a source-scoped ID or a symbol with optional source and market filters."""
    if source_id is not None and source is None:
        raise ValueError("source_id requires source")
    if source_id is None and symbol is None:
        raise ValueError("provide source_id or symbol")
    filters = {k: _text(v, k) for k, v in {
        "source": source, "source_id": source_id, "symbol": symbol, "market": market
    }.items() if v is not None}
    master = security_master(records, at, replay=replay)

    def matches(row):
        return all(row.get(k) == v for k, v in filters.items())

    rows = [row for row in master["records"] if matches(row)]
    identities = sorted({row["security_id"] for row in rows})
    issues = [
        issue for issue in master["issues"]
        if (issue["code"] == "revision_conflict" and any(matches(row) for row in issue["alternatives"]))
        or (issue["code"] == "instrument_conflict" and issue["security_ids"][0] in identities)
        or (issue["code"] == "source_id_conflict" and issue["key"] == [source, source_id])
    ]
    if issues:
        status, reason = "unknown", issues[0]["code"]
    elif len(identities) > 1:
        status, reason = "unknown", "ambiguous_mapping"
    elif identities:
        status, reason = "resolved", None
    else:
        status, reason = "unknown", "no_visible_mapping"
    return {"status": status, "reason": reason, "at": master["at"],
            "security_id": identities[0] if status == "resolved" else None,
            "candidate_ids": identities, "records": rows, "issues": issues}


def _session_clock(value, day, zone):
    stamp = _timestamp(value)
    # Convert the stated instant back to local time. Attaching tzinfo directly
    # would also accept wall times skipped by the spring transition.
    if stamp.date() != day or stamp.astimezone(zone).utcoffset() != stamp.utcoffset():
        raise ValueError(f"session clock {value} inconsistent with {zone} on {day}")
    return stamp


def market_session(releases, market, session_date, *, as_of, version=None, next_session=False, replay=False):
    """Look up an exact market's session or the next session after a local date.

    Each JSON release is a full revision for market, with version, source,
    available_at, timezone, inclusive coverage_start/coverage_end, sessions
    and optional closed_dates. An absent day is unknown. A session row has
    date, offset-aware open/close (exchange local time) and half_day (bool).
    Both offsets must match the declared IANA zone. Replay requires received_at and
    processed_at. Pin version to query a specific historical release.
    """
    cutoff = _timestamp(as_of)
    requested = _date(session_date)
    _text(market, "market")
    if version is not None:
        _text(version, "version")
    result = {"market": market, "as_of": cutoff.isoformat(), "requested_date": session_date,
              "version": version, "status": "unknown", "session": None}
    candidates = [
        row for row in releases
        if row["market"] == market and (version is None or row["version"] == version)
    ]
    latest = _latest(candidates, cutoff, replay, ("market",))
    if not latest:
        return dict(result, reason="no_visible_calendar")
    _, revisions = latest[0]
    if len(revisions) != 1:
        return dict(result, reason="calendar_revision_conflict")
    release = revisions[0]
    # A version pin must be immutable even when another payload arrived later.
    same_version = _latest(
        (row for row in candidates if row["version"] == release["version"]),
        cutoff, replay, ("available_at",),
    )
    if sum(len(rows) for _, rows in same_version) != 1:
        return dict(result, reason="calendar_version_conflict")
    source = _text(release["source"], "source")
    zone = _text(release.get("timezone"), "timezone")
    try:
        local_zone = ZoneInfo(zone)
    except ZoneInfoNotFoundError as exc:
        raise ValueError(f"unknown calendar timezone: {zone}") from exc
    start, end = _date(release["coverage_start"]), _date(release["coverage_end"])
    if start > end:
        raise ValueError("invalid calendar coverage")
    result.update(version=release["version"], source=source, timezone=zone,
                  available_at=release["available_at"],
                  coverage_start=start.isoformat(), coverage_end=end.isoformat())
    first_day = requested.toordinal() + int(next_session)
    if not start.toordinal() <= first_day <= end.toordinal():
        return dict(result, reason="outside_calendar_coverage")

    closed = {_date(value) for value in release.get("closed_dates", [])}
    if any(not start <= day <= end for day in closed):
        raise ValueError("closed date outside calendar coverage")
    sessions = {}
    for row in release["sessions"]:
        day = _date(row["date"])
        opening = _session_clock(row["open"], day, local_zone)
        closing = _session_clock(row["close"], day, local_zone)
        if not start <= day <= end or day in sessions or day in closed:
            raise ValueError("session outside coverage or conflicting session date")
        if closing <= opening or type(row["half_day"]) is not bool:
            raise ValueError("invalid session clock or half_day")
        sessions[day] = {"date": day.isoformat(), "open": opening.isoformat(), "close": closing.isoformat(),
                         "open_utc": opening.astimezone(timezone.utc).isoformat(),
                         "close_utc": closing.astimezone(timezone.utc).isoformat(),
                         "half_day": row["half_day"]}
    last_day = end.toordinal() if next_session else first_day
    for ordinal in range(first_day, last_day + 1):
        day = date.fromordinal(ordinal)
        if day in sessions:
            return dict(result, status="open", reason=None, session=sessions[day])
        if day not in closed:
            return dict(result, reason="calendar_gap", gap_date=day.isoformat())
        if not next_session:
            return dict(result, status="closed", reason="no_scheduled_session")
    return dict(result, reason="next_session_outside_calendar_coverage")


def _roc_keys(rows, label):
    if rows is None:
        raise ValueError(f"missing ROC {label}")
    keyed = {}
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError(f"invalid ROC {label} row")
        sid = _text(row.get("security_id"), "security_id")
        day = _text(row.get("observation_date"), "observation_date")
        _date(day)
        if (sid, day) in keyed:
            raise ValueError(f"duplicate ROC {label} key: {sid} {day}")
        keyed[sid, day] = row
    return keyed


def _permaticker(value):
    # The stock table is read as strings. Decoded integer columns are also valid.
    token = str(value) if type(value) is int else value
    if not isinstance(token, str) or not token.isascii() or not token.isdecimal() or token[0] == "0":
        raise ValueError("invalid Sharadar permaticker")
    return token


def _roc_source(key, row, proof, cutoff, replay):
    if (proof.get("source") != "SHARADAR" or proof.get("table") != "stocks"
            or proof.get("verified") is not True or row.get("verified", True) is not True
            or _visible_at(proof, cutoff, replay) is None):
        raise ValueError(f"missing or unverified ROC stock evidence: {key}")
    _text(proof.get("evidence_ref"), "evidence_ref")
    market = _text(proof.get("market"), "market")
    ticker = _text(proof.get("ticker"), "ticker")
    for field in ("source", "table", "market", "evidence_ref"):
        if field in row and row[field] != proof[field]:
            raise ValueError(f"ROC evidence mismatch for {field}: {key}")
    perm = _permaticker(proof.get("permaticker"))
    if (key[0] != f"SHARADAR:{perm}" or _permaticker(row.get("permaticker", perm)) != perm
            or row.get("api_ticker", ticker) != ticker):
        raise ValueError(f"conflicting ROC stock identity: {key}")
    return market, ticker, perm


def _roc_index(latest, close):
    """Index each active stock in both directions. Never pick a winner on ties."""
    index = {}
    for _, revisions in latest:
        for row in revisions:
            _text(row.get("valid_from"), "valid_from")
            if not _effective(row, close):
                continue
            for field in ("source_id", "security_id", "symbol"):
                key = field, _text(row.get(field), field)
                index[key] = row if len(revisions) == 1 and key not in index else None
    return index


def adapt_roc_identity(rows, records, at, *, evidence=(), calendars=(), replay=False):
    """Bind decoded ROC keys to historical stock identities, in input order.

    Supply one verified SHARADAR stocks attestation per (security_id,
    observation_date), with ticker, permaticker, market, evidence_ref and
    available_at. Optional valid_from/valid_to must cover the observation
    close. Its ticker identifies the API row. The historical symbol
    comes from security_master-format records, with source_id = permaticker.
    Select revisions visible at the cutoff, then test validity at each
    session close. Replay requires receipt and processing on all three inputs.
    Raise ValueError for incomplete or ambiguous evidence. No prices, factor
    values or modeled clocks are carried into the result.
    """
    cutoff = _timestamp(at)
    observations = _roc_keys(rows, "observation")
    proofs = _roc_keys(evidence, "evidence")
    if not observations or observations.keys() != proofs.keys():
        raise ValueError("ROC observations require one-to-one source evidence")

    endpoints = defaultdict(list)
    api_keys = set()
    for key, row in observations.items():
        _, day = key
        market, ticker, perm = _roc_source(key, row, proofs[key], cutoff, replay)
        if (ticker, day) in api_keys:
            raise ValueError(f"duplicate ROC API ticker: {ticker} {day}")
        api_keys.add((ticker, day))
        endpoints[market, day].append((key, perm))
        if "lag_day" in row:
            lag = _text(row["lag_day"], "lag_day")
            if _date(lag) >= _date(day):
                raise ValueError(f"invalid ROC lag day: {key}")
            endpoints[market, lag].append((key, perm))

    if not records or not calendars:
        raise ValueError("missing ROC identity or calendar evidence")
    stocks = (r for r in records if r.get("source") == "SHARADAR")
    try:
        latest = _latest(stocks, cutoff, replay, ("source", "record_id"))
    except KeyError as exc:
        raise ValueError(f"missing ROC mapping field: {exc}") from exc
    calendars = tuple(calendars)
    results = {}
    for (market, day), keys in endpoints.items():
        calendar = market_session(calendars, market, day, as_of=at, replay=replay)
        if calendar["status"] != "open":
            raise ValueError(f"missing ROC session: {market} {day} ({calendar['reason']})")
        close = _timestamp(calendar["session"]["close_utc"])
        if close > cutoff:
            raise ValueError(f"unfinished ROC session: {market} {day}")
        index = _roc_index(latest, close)
        for key, perm in keys:
            sid, observation = key
            identity = index.get(("source_id", perm))
            if (not identity or index.get(("security_id", sid)) is not identity
                    or index["symbol", identity["symbol"]] is not identity
                    or identity.get("verified", True) is not True
                    or _permaticker(identity.get("permaticker", perm)) != perm
                    or identity.get("market") != market or identity.get("asset_type") != "common_stock"):
                raise ValueError(f"missing or ambiguous ROC mapping: {sid} {day}")
            if day == observation:
                proof = proofs[key]
                if "valid_from" in proof or "valid_to" in proof:
                    if "valid_from" not in proof or not _effective(proof, close):
                        raise ValueError(f"ROC evidence not effective at observation close: {key}")
                symbol = identity["symbol"]
                if observations[key].get("ticker", symbol) != symbol:
                    raise ValueError(f"historical ROC ticker mismatch: {key}")
                results[key] = dict(security_id=sid, observation_date=day, permaticker=perm,
                                    symbol=symbol, market=market, source=identity["source"],
                                    record_id=identity["record_id"], version=identity["version"],
                                    api_ticker=proof["ticker"], evidence_ref=proof["evidence_ref"],
                                    calendar_version=calendar["version"])
    return [results[key] for key in observations]


def _eligibility(row, market, asset_types, membership):
    listing = row.get("listing_status")
    if listing not in {None, "listed", "not_yet_listed", "delisted", "unknown"}:
        raise ValueError("invalid listing_status")
    if listing in {"delisted", "not_yet_listed"}:
        return "excluded", listing
    if row.get("market") is not None and row["market"] != market:
        return "excluded", "market_mismatch"
    if row.get("asset_type") is not None and row["asset_type"] not in asset_types:
        return "excluded", "asset_type_mismatch"
    member = None if membership is None else row.get("memberships", {}).get(membership)
    if member is not None and type(member) is not bool:
        raise ValueError("membership evidence must be boolean or null")
    if member is False:
        return "excluded", "not_a_member"
    if listing != "listed" or row.get("market") is None or row.get("asset_type") is None:
        return "unknown", "listing_attributes_unknown"
    if membership is not None and member is None:
        return "unknown", "membership_unknown"
    return "eligible", "meets_scope"


def build_universe_snapshot(dataset, scope, at, *, replay=False):
    """Classify every candidate in a versioned, point-in-time roster.

    scope requires version, data_version, available_at, market, asset_types
    and candidate_ids (stable IDs). Optional membership names a pool or index.
    candidate_set_complete is a caller assertion about roster coverage (default
    false). dataset has version and records. Evidence rows require security_id,
    source, record_id, version, available_at and valid_from, with optional
    exclusive valid_to. They specify listing_status, market, asset_type and
    optional memberships (a mapping to true, false or null). Replay requires
    received_at and processed_at on both the scope and evidence.
    """
    cutoff = _timestamp(at)
    if _visible_at(scope, cutoff, replay) is None:
        return {"status": "unknown", "reason": "no_visible_scope", "at": cutoff.isoformat(),
                "coverage": {"candidate_total": None}, "eligible": [], "excluded": [], "unknown": []}
    version = _text(scope["version"], "scope version")
    data_version = _text(scope["data_version"], "data_version")
    if dataset["version"] != data_version:
        raise ValueError("eligibility data version does not match scope")
    market = _text(scope["market"], "market")
    if not isinstance(scope["asset_types"], list) or not scope["asset_types"]:
        raise ValueError("asset_types must be a nonempty list")
    asset_types = sorted({_text(kind, "asset_type") for kind in scope["asset_types"]})
    membership = scope.get("membership")
    if membership is not None:
        _text(membership, "membership")
    complete = scope.get("candidate_set_complete", False)
    if type(complete) is not bool or not isinstance(scope["candidate_ids"], list):
        raise ValueError("candidate_set_complete must be boolean and candidate_ids must be a list")
    candidates = {_text(value, "security_id") for value in scope["candidate_ids"]}
    if len(candidates) != len(scope["candidate_ids"]):
        raise ValueError("duplicate candidate ID")

    decisions = defaultdict(set)
    evidence = defaultdict(list)
    for _, revisions in _latest(dataset["records"], cutoff, replay, ("source", "record_id")):
        for row in revisions:
            security_id = row["security_id"]
            if security_id not in candidates or not _effective(row, cutoff):
                continue
            state = ("unknown", "revision_conflict") if len(revisions) > 1 else _eligibility(
                row, market, asset_types, membership
            )
            decisions[security_id].add(state)
            evidence[security_id].append(row)

    groups = {"eligible": [], "excluded": [], "unknown": []}
    for security_id in sorted(candidates):
        states = decisions[security_id]
        if not states:
            status, reason = "unknown", "no_visible_history"
        elif len(states) > 1:
            status, reason = "unknown", "history_conflict"
        else:
            status, reason = next(iter(states))
        groups[status].append({"security_id": security_id, "reason": reason, "evidence": evidence[security_id]})
    result = {"status": "evaluated", "at": cutoff.isoformat(), "scope_version": version,
              "data_version": data_version, "scope_available_at": scope["available_at"], "market": market,
              "asset_types": asset_types, "membership": membership, "replay": replay, **groups}
    result["coverage"] = {"candidate_total": len(candidates), "candidate_set_complete": complete,
                          "known": len(groups["eligible"]) + len(groups["excluded"]),
                          **{name: len(rows) for name, rows in groups.items()}}
    result["snapshot_sha256"] = sha256(_json(result).encode("utf-8")).hexdigest()
    return deepcopy(result)
