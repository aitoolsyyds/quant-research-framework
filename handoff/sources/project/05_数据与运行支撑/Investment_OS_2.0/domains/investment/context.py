"""Point-in-time research context for 01 judgment and 04 review.

Resolvers belong to the host. Evidence lookup takes a stable located-item ID and
returns its authorized revision history. Market and scope lookups accept
(reference, as_of) and return independently checked data and allowed series IDs.
These are read-only in-process interfaces. Requests carry references, not grants.
"""

from datetime import date, datetime
from decimal import Decimal
from hashlib import sha256
import json
import re
import sqlite3
from zoneinfo import ZoneInfo

from domains.data_support.point_in_time import _CURRENCIES
from domains.investment.intake import _stamp


_DECIMAL = re.compile(r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?")
_SHA256 = re.compile(r"[a-f0-9]{64}")
_INDUSTRY = ("demand", "supply", "inventory", "price", "cost", "competition")
_COMPANY = ("segments", "customers", "competition", "capital_allocation", "management", "governance")
_WINDOWS = ("price", "volume", "expectations")


def _text(value):
    if type(value) is not str or not value.strip():
        raise ValueError("expected nonempty text")
    return value


def _choice(value, choices):
    if type(value) is not str or value not in choices:
        raise ValueError(f"expected one of {choices}")
    return value


def _hash(value):
    if not _SHA256.fullmatch(_text(value)):
        raise ValueError("expected SHA-256")
    return value


def _canonical(value):
    if type(value) is dict:
        return {_text(key): _canonical(item) for key, item in value.items()}
    if type(value) in (tuple, list):
        return [_canonical(item) for item in value]
    if value is None or type(value) in (str, bool, int):
        return value
    raise ValueError("expected exact JSON values; decimals must be strings")


def _body(value):
    return json.dumps(_canonical(value), sort_keys=True, separators=(",", ":"))


def _digest(body):
    return sha256(body.encode("ascii")).hexdigest()


def _dates(start, end):
    for value in (start, end):
        if date.fromisoformat(_text(value)).isoformat() != value:
            raise ValueError("expected ISO calendar date")
    if start > end:
        raise ValueError("inverted period")
    return start, end


def _window(start, end):
    start, end = _stamp(start), _stamp(end)
    if start >= end:
        raise ValueError("empty or inverted window")
    return start, end


def _clock(row, *, publication=False):
    keys = ("available_at", "received_at", "read_at")
    clocks = {key: _stamp(row[key]) if row.get(key) is not None else None for key in keys}
    available, received, read = (clocks[key] for key in keys)
    if read is not None and (received is None or read < received or available is not None and read < available):
        raise ValueError("inconsistent receipt clocks")
    if publication:
        published = row.get("published_at")
        clocks["published_at"] = _stamp(published) if published is not None else None
        if clocks["published_at"] is not None and available is not None and clocks["published_at"] > available:
            raise ValueError("publication after availability")
    return clocks


def _visible(clocks, at, mode):
    return (clocks["available_at"] is not None and clocks["available_at"] <= at
            and (mode == "research" or clocks["read_at"] is not None and clocks["read_at"] <= at))


def _number(row):
    value = _text(row["value"])
    if not _DECIMAL.fullmatch(value):
        raise ValueError("expected fixed-point decimal text")
    unit = _text(row["unit"])
    currency = row.get("currency")
    if currency is not None and _text(currency) not in _CURRENCIES:
        raise ValueError("invalid currency")
    if unit in ("money", "per_share", "price") and currency is None:
        raise ValueError("currency required")
    return {"value": value, "unit": unit, "currency": currency}


def _fact_value(data):
    if "value" in data:
        return _number(data)
    return {"finding": _text(data["finding"])}


class _Evidence:
    def __init__(self, resolve, as_of, mode):
        self.resolve = resolve
        self.at = _stamp(as_of)
        self.mode = _choice(mode, ("research", "replay"))
        self.by_id = {}
        self.gaps = set()

    def history(self, item_id):
        """Return a visible linear chain, or record a gap for a disputed chain."""
        _text(item_id)
        if item_id in self.by_id:
            return self.by_id[item_id]
        revisions, successors, seen = {}, {}, set()
        for row in self.resolve(item_id) or ():
            clocks = _clock(row, publication=True)
            if not _visible(clocks, self.at, self.mode):
                continue
            fingerprint = _digest(_body(row))
            if fingerprint in seen:
                continue
            seen.add(fingerprint)
            revision, parent = _text(row["revision_id"]), row.get("previous_revision_id")
            if parent is not None:
                _text(parent)
            if revision in revisions or parent in successors or row["id"] != item_id:
                self.gaps.add(("revision_conflict", item_id))
                self.by_id[item_id] = []
                return []
            successors[parent] = revision
            excerpt = row.get("excerpt")
            revisions[revision] = {
                "id": item_id, "revision_id": revision, "previous_revision_id": parent,
                "document_id": _text(row["document_id"]), "source": _text(row["source"]),
                "source_kind": _text(row["source_kind"]), "locator": _text(row["locator"]),
                "sha256": _hash(row["sha256"]), "excerpt": _text(excerpt) if excerpt is not None else None,
                "data": _canonical(row["data"]), "source_clocks": {k: row.get(k) for k in clocks},
                **clocks,
            }
            if row.get("receipt_id") is not None:
                revisions[revision]["receipt_id"] = _text(row["receipt_id"])
        chain = []
        revision = successors.get(None)
        while revision is not None:
            record = revisions[revision]
            if chain and (record["available_at"] < chain[-1]["available_at"]
                          or record["document_id"] != chain[-1]["document_id"]):
                break
            chain.append(record)
            revision = successors.get(revision)
        if len(chain) != len(revisions):
            self.gaps.add(("revision_conflict", item_id))
            chain = []
        elif not chain:
            self.gaps.add(("unavailable_at_cutoff", item_id))
        self.by_id[item_id] = chain
        return chain

    def select(self, pins):
        """Pins are (located-item ID, exact revision ID) pairs."""
        selected, versions, conflicts = {}, {}, set()
        for pin in pins:
            if type(pin) not in (tuple, list) or len(pin) != 2:
                raise ValueError("expected an item ID and revision ID")
            item_id, revision = pin
            _text(revision)
            chain = self.history(item_id)
            if not chain:
                continue
            current = chain[-1]
            if current["revision_id"] != revision:
                self.gaps.add(("not_current_at_cutoff", item_id))
                continue
            if current["excerpt"] is None:
                self.gaps.add(("reference_only", item_id))
            document = current["document_id"]
            previous = versions.setdefault(document, revision)
            if previous != revision:
                self.gaps.add(("mixed_document_revisions", document))
                conflicts.add(document)
            selected[item_id] = current
        return {key: row for key, row in selected.items() if row["document_id"] not in conflicts}

    def result(self, **output):
        return {"as_of": self.at, "mode": self.mode, **output,
                "gaps": [{"reason": reason, "ref": ref} for reason, ref in sorted(self.gaps)]}


def _texts(values):
    if type(values) not in (tuple, list):
        raise ValueError("expected a list of text")
    return [_text(value) for value in values]


def _argument(raw, evidence, gaps, *, label):
    support, against = (_texts(raw.get(side, [])) for side in ("support", "against"))

    def origins(keys):
        return {(evidence[key]["sha256"], evidence[key]["locator"]) for key in keys if key in evidence}

    if set(support) & set(against) or origins(support) & origins(against):
        raise ValueError("same item on both sides")
    missing = sorted((set(support) | set(against)) - evidence.keys())
    if missing or not support:
        gaps.add(("missing_support_or_counterevidence", label))
    return {
        "support": [evidence[key] for key in dict.fromkeys(support) if key in evidence],
        "against": [evidence[key] for key in dict.fromkeys(against) if key in evidence],
        "status": "insufficient_evidence" if missing or not support else "hypothesis",
        "counterevidence_missing": not against or any(key in missing for key in against),
        "confounders": _texts(raw.get("confounders", [])),
    }


def _paths(paths, scope_for, gaps, *, industry=False):
    result = []
    for path in paths:
        target = _text(path["target"])
        mechanism = _texts(path["mechanism"])
        if not mechanism:
            raise ValueError("transmission mechanism required")
        scoped = scope_for(path)
        argument = _argument(path, scoped, gaps, label=target)
        effect = _choice(path["effect"], ("benefit", "pressure", "mixed", "unknown"))
        row = {"target": target, "mechanism": mechanism, "proposed_effect": effect,
               "effect": effect if argument["status"] == "hypothesis" else "unknown",
               "falsifier": _text(path["falsifier"]), **argument}
        if industry:
            role = _choice(path["role"], ("producer", "buyer", "other"))
            row.update(role=role, slice=list(_industry_scope(path)))
            rising_input_price = any(
                item["data"]["metric"] == "price" and item["data"].get("direction") == "up"
                and item["data"].get("price_role") == "input"
                for item in argument["support"]
            )
            if rising_input_price and role in ("producer", "buyer"):
                conditional_effect = {"producer": "benefit", "buyer": "pressure"}[role]
                if effect != conditional_effect:
                    row.update(effect="unknown", status="insufficient_evidence")
                    gaps.add(("unsupported_input_price_direction", target))
        result.append(row)
    return result


def macro_context(question, pins, *, resolve, as_of, paths=(), impact_scope=(), unknowns=(), mode="replay"):
    """Use official, located findings. Paths are conditional research arguments."""
    ev = _Evidence(resolve, as_of, mode)
    sources = {}
    facts = []
    for key, row in ev.select(pins).items():
        if row["source_kind"] not in ("official_indicator", "official_policy"):
            ev.gaps.add(("nonofficial_macro_source", key))
            continue
        data = row["data"]
        if row["published_at"] is None:
            ev.gaps.add(("publication_time_unknown", key))
        fact = {"topic": _text(data["topic"]), **_fact_value(data), "evidence": row}
        if row["source_kind"] == "official_indicator":
            fact["period"] = list(_dates(*data["period"]))
            if fact["period"][0] > ev.at[:10]:
                ev.gaps.add(("future_indicator_period", key))
                continue
            fact["direction"] = _choice(data.get("direction", "unknown"), ("up", "down", "flat", "unknown"))
        sources[key] = row
        facts.append(fact)
    hypotheses = _paths(paths, lambda _: sources, ev.gaps)
    unresolved = _texts(unknowns)
    if not hypotheses:
        unresolved.append("transmission_unestablished")
    if any(path["counterevidence_missing"] for path in hypotheses):
        unresolved.append("counterevidence_incomplete")
    if not facts:
        unresolved.append("official_evidence_missing")
    status = "missing_data" if not facts else "limited" if unresolved or ev.gaps else "descriptive"
    return ev.result(question=_text(question), facts=facts, transmission=hypotheses,
                     impact_scope=_texts(impact_scope), unknowns=unresolved, status=status,
                     causal_conclusion="unestablished")


def _industry_scope(data):
    return (_text(data["region"]), *_dates(*data["period"]),
            _text(data["basis"]), _text(data["product"]))


def industry_context(industry, pins, *, resolve, as_of, valid_until, paths=(), mode="replay"):
    """Keep incompatible slices separate and explain conditional exposure by role."""
    ev = _Evidence(resolve, as_of, mode)
    end = _stamp(valid_until)
    if end <= ev.at:
        raise ValueError("industry validity must follow cutoff")
    groups, terms = {}, {}
    for key, row in ev.select(pins).items():
        data = row["data"]
        scope = _industry_scope(data)
        metric = _choice(data["metric"], _INDUSTRY)
        value = _fact_value(data)
        semantic = (value.get("unit"), value.get("currency"))
        terms.setdefault((scope, metric), set()).add(semantic)
        groups.setdefault(scope, {})[key] = {"metric": metric, **value, "evidence": row}
    if len(groups) > 1:
        ev.gaps.add(("incomparable_slices", _text(industry)))
    incompatible = {key for key, semantics in terms.items() if len(semantics) > 1}
    for scope, metric in incompatible:
        ev.gaps.add(("incompatible_metric_units", f"{scope}:{metric}"))

    def scope_for(path):
        scope = _industry_scope(path)
        return {
            key: fact["evidence"] for key, fact in groups.get(scope, {}).items()
            if (scope, fact["metric"]) not in incompatible
        }

    exposures = _paths(paths, scope_for, ev.gaps, industry=True)
    slices = []
    for scope, facts in sorted(groups.items()):
        missing = sorted(set(_INDUSTRY[:5]) - {fact["metric"] for fact in facts.values()})
        slices.append({"slice": list(scope), "facts": list(facts.values()), "missing_metrics": missing})
    limited = bool(ev.gaps or not exposures or any(x["missing_metrics"] for x in slices)
                   or any(x["counterevidence_missing"] for x in exposures))
    return ev.result(industry=_text(industry), valid_until=end, slices=slices, exposures=exposures,
                     status="missing_data" if not slices else "limited" if limited else "descriptive")


def company_context(instrument_id, pins, *, resolve, as_of, hypotheses=(), mode="replay"):
    """Distinguish located disclosures, conflicts, and research hypotheses."""
    ev = _Evidence(resolve, as_of, mode)
    _text(instrument_id)
    claims, slots, sources = [], {}, {}
    for key, row in ev.select(pins).items():
        data = row["data"]
        if data.get("instrument_id") != instrument_id:
            ev.gaps.add(("other_instrument", key))
            continue
        topic = _choice(data["topic"], _COMPANY)
        slot = (topic, _text(data["claim_key"]), *_dates(*data["period"]), _text(data["basis"]))
        value = _fact_value(data)
        claim = {"topic": topic, "claim_key": slot[1], "period": list(slot[2:4]),
                 "basis": slot[4], **value, "evidence": row}
        sources[key] = row
        claims.append(claim)
        slots.setdefault(slot, []).append(claim)
    conflicts = []
    for slot, candidates in slots.items():
        filings = [row for row in candidates if row["evidence"]["source_kind"] == "filing"]
        publicity = [row for row in candidates if row["evidence"]["source_kind"] == "publicity"]
        for filing in filings:
            for statement in publicity:
                a, b = (_fact_value(row) for row in (filing, statement))
                if a.keys() != b.keys() or (a.get("unit"), a.get("currency")) != (
                    b.get("unit"), b.get("currency")
                ):
                    ev.gaps.add(("incomparable_company_claims", slot[1]))
                    continue
                agrees = (Decimal(a["value"]) == Decimal(b["value"]) if "value" in a
                          else a["finding"] == b["finding"])
                if not agrees:
                    conflicts.append({"key": list(slot), "disclosure": filing, "publicity": statement})
    missing = sorted(set(_COMPANY) - {claim["topic"] for claim in claims
                                     if claim["evidence"]["source_kind"] == "filing"})
    inferences = [{"statement": _text(item["statement"]), "falsifier": _text(item["falsifier"]),
                   **_argument(item, sources, ev.gaps, label=item["statement"])}
                  for item in hypotheses]
    return ev.result(instrument_id=_text(instrument_id), key_claims=claims, hypotheses=inferences,
                     conflicts=conflicts, missing_disclosures=missing,
                     status="conflict" if conflicts else "missing_data" if not claims else
                     "limited" if missing or ev.gaps or any(x["counterevidence_missing"] for x in inferences)
                     else "descriptive")


def install(db: sqlite3.Connection) -> None:
    db.execute("""CREATE TABLE IF NOT EXISTS inv_context_snapshots (
        kind TEXT NOT NULL, snapshot_id TEXT NOT NULL, body TEXT NOT NULL, sha256 TEXT NOT NULL,
        PRIMARY KEY (kind, snapshot_id)
    )""")


def read_snapshot(db: sqlite3.Connection, kind, snapshot_id):
    """Retrieve a frozen event or market record from the caller's authorized archive."""
    _choice(kind, ("event", "market"))
    row = db.execute(
        "SELECT body, sha256 FROM inv_context_snapshots WHERE kind = ? AND snapshot_id = ?",
        (kind, _text(snapshot_id)),
    ).fetchone()
    if row is None:
        return None
    body, digest = row
    if _digest(body) != digest:
        raise ValueError("corrupt context snapshot")
    snapshot = json.loads(body)
    if snapshot.get("snapshot_id") != snapshot_id or snapshot.get("kind") != kind:
        raise ValueError("context snapshot identity mismatch")
    return snapshot


def _freeze(db, kind, snapshot_id, result):
    snapshot_id = _text(snapshot_id)
    body = _body({"snapshot_id": snapshot_id, "kind": kind, **result})
    db.execute("INSERT INTO inv_context_snapshots VALUES (?, ?, ?, ?) "
               "ON CONFLICT(kind, snapshot_id) DO NOTHING",
               (kind, snapshot_id, body, _digest(body)))
    saved = read_snapshot(db, kind, snapshot_id)
    if _body(saved) != body:
        raise ValueError("snapshot identity conflict; use a new snapshot ID")
    return saved


def _event_time(data):
    precision = _choice(data["precision"], ("second", "minute", "day", "unknown"))
    value = data.get("occurred_at")
    if precision == "unknown":
        return None, precision
    if precision == "day":
        return _dates(value, value)[0], precision
    _stamp(value)
    return datetime.fromisoformat(value).isoformat(), precision


def _day_zone(event):
    row = event["evidence"]
    timezone_name = row["data"].get("source_timezone")
    if timezone_name is not None:
        return ZoneInfo(_text(timezone_name))
    clocks = row["source_clocks"]
    return datetime.fromisoformat(clocks["published_at"] or clocks["available_at"]).tzinfo


def _event_after_cutoff(event, ev):
    timestamp, precision = event["occurred_at"], event["precision"]
    if precision == "unknown":
        return False
    if precision != "day":
        return _stamp(timestamp) > ev.at
    cutoff_day = datetime.fromisoformat(ev.at).astimezone(_day_zone(event)).date()
    return date.fromisoformat(timestamp) > cutoff_day


def _contemporaneous(event, primary, periods):
    timestamp = event["occurred_at"]
    anchor = primary["occurred_at"]
    if timestamp is None or anchor is None or event["evidence"]["published_at"] is None:
        return True
    if event["precision"] != "day":
        zone = (_day_zone(primary) if primary["precision"] == "day"
                else datetime.fromisoformat(anchor).tzinfo)
        timestamp = datetime.fromisoformat(timestamp).astimezone(zone).date().isoformat()
    elif primary["precision"] != "day":
        anchor = datetime.fromisoformat(anchor).astimezone(_day_zone(event)).date().isoformat()
    if anchor[:10] == timestamp:
        return True
    return any(start <= event["evidence"]["published_at"] <= end for start, end in periods.values())


def event_context(db, snapshot_id, primary_id, *, instrument_id, resolve, as_of,
                  windows, benchmark_id, related=(), observations=(), paths=(), mode="replay",
                  unverified_companions=False):
    """Freeze original events, visible revisions and window-bound observations.

    Day precision uses data.source_timezone (IANA) when supplied, otherwise the
    original publication offset, or the availability offset if publication is
    unknown. Visible future entries are returned in announcements when present.
    Observations are pinned items with instrument_id, measure, observed_at and value.
    """
    ev = _Evidence(resolve, as_of, mode)
    _text(instrument_id)
    if benchmark_id is not None and _text(benchmark_id) == instrument_id:
        raise ValueError("benchmark must differ from instrument")
    if set(windows) != set(_WINDOWS):
        raise ValueError("price, volume and expectations windows required")
    periods = {key: _window(*windows[key]) for key in _WINDOWS}
    events, revisions, announcements = [], [], []
    limitations = {"causal_attribution_unestablished"}
    if unverified_companions:
        limitations.add("companion_evidence_unverified")
    primary = None
    related_ids = dict.fromkeys((_text(primary_id), *_texts(related)))
    for item_id in related_ids:
        chain = ev.history(item_id)
        if not chain:
            continue
        if any(row["data"].get("instrument_id") != instrument_id for row in chain):
            ev.gaps.add(("other_instrument", item_id))
            continue
        original_included = False
        for row in chain:
            instant, precision = _event_time(row["data"])
            event = {"id": item_id, "occurred_at": instant, "precision": precision, "evidence": row}
            if _event_after_cutoff(event, ev):
                ev.gaps.add(("event_after_cutoff", item_id))
                announcements.append(event)
                continue
            if not original_included:
                if item_id == primary_id:
                    primary = event
                elif primary is None or not _contemporaneous(event, primary, periods):
                    ev.gaps.add(("unbound_contemporaneous_event", item_id))
                    break
                if precision in ("day", "unknown") or row["published_at"] is None:
                    limitations.add("imprecise_event_time")
                if row["excerpt"] is None:
                    ev.gaps.add(("reference_only", item_id))
                events.append(event)
                original_included = True
                continue
            publication = row["published_at"]
            revisions.append({
                **event,
                "publication_in_windows": [key for key, (start, end) in periods.items()
                                           if publication is not None and start <= publication <= end],
                "availability_in_windows": [key for key, (start, end) in periods.items()
                                            if start <= row["available_at"] <= end],
            })
    if primary is not None:
        if primary["precision"] in ("minute", "second"):
            if any(not start <= _stamp(primary["occurred_at"]) <= end for start, end in periods.values()):
                limitations.add("primary_time_outside_window")
        if len(events) > 1:
            limitations.add("contemporaneous_events")
    else:
        limitations.add("primary_event_missing")

    observed = {key: [] for key in (*_WINDOWS, "benchmark")}
    sources = {row["id"]: row["evidence"] for row in events}
    for key, row in ev.select(observations).items():
        data = row["data"]
        measure = _choice(data["measure"], (*_WINDOWS, "benchmark"))
        start, end = periods["price" if measure == "benchmark" else measure]
        instant = _stamp(data["observed_at"])
        scope = benchmark_id if measure == "benchmark" else instrument_id
        if (scope is None or data.get("instrument_id") != scope or instant > row["available_at"]
                or not start <= instant <= min(ev.at, end)):
            ev.gaps.add(("inapplicable_observation", key))
            continue
        sources[key] = row
        observed[measure].append({"observed_at": instant, **_number(data), "evidence": row})
    if any(end > ev.at for _, end in periods.values()):
        limitations.add("observation_window_open")
    for measure, points in observed.items():
        points.sort(key=lambda x: x["observed_at"])
        if not points:
            ev.gaps.add(("missing_observations", measure))
    mechanisms = _paths(paths, lambda _: sources, ev.gaps)
    if any(path["counterevidence_missing"] for path in mechanisms):
        limitations.add("counterevidence_incomplete")
    result = ev.result(instrument_id=instrument_id, primary_id=primary_id, events=events,
                       benchmark_id=benchmark_id, revisions=revisions, windows=periods,
                       observe_until=max(end for _, end in periods.values()), observations=observed,
                       transmission=mechanisms, limitations=sorted(limitations),
                       status="descriptive" if primary else "missing_data",
                       causal_conclusion="unestablished")
    if announcements:
        result["announcements"] = announcements
    return _freeze(db, "event", snapshot_id, result)


def _series(series, start, end, as_of, mode):
    frequency = _text(series["frequency"])
    points = {}
    for row in series["observations"]:
        timestamp = _stamp(row["observed_at"])
        clocks = _clock(row)
        if not (start <= timestamp <= end and _visible(clocks, as_of, mode)):
            continue
        if timestamp > clocks["available_at"]:
            raise ValueError("market data available before observation")
        point = {"observed_at": timestamp, **_number(row), **clocks,
                 "source": _text(row["source"]), "locator": _text(row["locator"]),
                 "sha256": _hash(row["sha256"]), "revision_id": _text(row["revision_id"])}
        if timestamp in points and points[timestamp] != point:
            raise ValueError("duplicate market timestamp with conflicting inputs")
        points[timestamp] = point
    semantics = {(point["unit"], point["currency"]) for point in points.values()}
    if len(semantics) > 1:
        raise ValueError("mixed market units or currencies")
    return {"frequency": frequency, "observations": [points[key] for key in sorted(points)]}


def market_context(db, snapshot_id, packet_ref, *, scope_id, asset_ids, window, as_of,
                   min_samples, resolve_market, resolve_scope, mode="replay"):
    """Freeze paired observations with version, time and scope provenance.

    The trusted market lookup adapts a fixed D09-13 packet. It can supply a
    previously reviewed analysis with basis_sha256, method, environment,
    relationship and locator. This module performs no correlation estimation.
    """
    start, end = _window(*window)
    cutoff = _stamp(as_of)
    _choice(mode, ("replay", "research"))
    if end > cutoff or type(min_samples) is not int or min_samples < 2:
        raise ValueError("invalid observation window or minimum sample count")
    requested = list(dict.fromkeys(_texts(asset_ids)))
    if not requested:
        raise ValueError("asset IDs required")
    scope_id, packet_ref = _text(scope_id), _text(packet_ref)
    allowed_ids = resolve_scope(scope_id, cutoff)
    if allowed_ids is not None and type(allowed_ids) not in (tuple, list, set, frozenset):
        raise ValueError("invalid trusted scope")
    allowed = {_text(asset_id) for asset_id in allowed_ids or ()}
    refused = [asset_id for asset_id in requested if asset_id not in allowed]
    eligible = [asset_id for asset_id in requested if asset_id in allowed]
    gaps, inputs, provenance = [], {}, None
    if refused:
        gaps.append("scope_not_authorized")
    if eligible:
        packet = resolve_market(packet_ref, cutoff)
        if packet is None:
            gaps.append("market_packet_missing")
        elif packet["id"] != packet_ref:
            raise ValueError("market packet identity conflict")
        else:
            provenance = {"id": packet_ref, "version": _text(packet["version"]), "sha256": _hash(packet["sha256"])}
            for asset_id in eligible:
                if asset_id in packet["series"]:
                    try:
                        inputs[asset_id] = _series(packet["series"][asset_id], start, end, cutoff, mode)
                    except ValueError as exc:
                        gaps.append(f"invalid_series:{asset_id}:{exc}")
    if any(asset_id not in inputs for asset_id in eligible):
        gaps.append("requested_series_missing")
    if len({series["frequency"] for series in inputs.values()}) > 1:
        gaps.append("frequency_mismatch")
    grids = [{row["observed_at"] for row in series["observations"]} for series in inputs.values()]
    common = sorted(set.intersection(*grids)) if grids else []
    if any(grid != set(common) for grid in grids):
        gaps.append("timestamp_mismatch")
    if len(common) < min_samples:
        gaps.append("insufficient_samples")
    if len(requested) < 2:
        gaps.append("comparison_requires_multiple_assets")
    basis = {"scope_id": scope_id, "asset_ids": requested, "window": [start, end],
             "as_of": cutoff, "mode": mode, "inputs": inputs}
    basis_sha256 = _digest(_body(basis))
    paired_usable = not gaps
    analysis = None
    if paired_usable:
        candidate = packet.get("analysis")
        if candidate is not None and candidate.get("basis_sha256") == basis_sha256:
            clocks = _clock(candidate)
            if not _visible(clocks, cutoff, mode):
                gaps.append("analysis_unavailable_at_cutoff")
            elif any(point["available_at"] > clocks["available_at"]
                     for series in inputs.values() for point in series["observations"]):
                gaps.append("analysis_predates_inputs")
            else:
                analysis = {key: _text(candidate[key])
                            for key in ("method", "environment", "relationship", "locator")}
                analysis.update(clocks)
        elif candidate is not None:
            gaps.append("analysis_basis_mismatch")
    uncertainty = [*gaps]
    if analysis is None:
        uncertainty.append("relationship_unestablished")
    environment = {"window": [start, end], "asset_ids": list(inputs),
                   "frequency_by_asset": {key: series["frequency"] for key, series in inputs.items()},
                   "description": analysis["environment"] if analysis else None}
    result = {**basis, "basis_sha256": basis_sha256, "source_packet": provenance,
              "environment": environment, "denied_assets": refused,
              "comparison": {"usable": paired_usable, "aligned_at": common if paired_usable else [],
                             "sample_count": len(common), "minimum": min_samples, "analysis": analysis},
              "uncertainty": uncertainty, "status": "limited" if uncertainty else "descriptive"}
    return _freeze(db, "market", snapshot_id, result)
