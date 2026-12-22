"""F03-01/02/03/08. In-memory, one frozen Nasdaq common-stock cross-section.

Inputs are decoded JSON. The host verifies source rights, evidence, calendar
completeness and version pins, and retains prior records. Digests bind content,
not authority. No data reader, execution adapter, clock or persistence here.
"""
from collections import defaultdict
from copy import deepcopy
from decimal import Context, Decimal, localcontext
from itertools import groupby
import re
from statistics import mean, pstdev

from domains.control.contracts import VERSION, _fields, _text, _validate_data, digest
from domains.data_support import point_in_time as pit
from domains.data_support.universe import build_universe_snapshot, security_master


_SCOPE = "XNAS/common_stock"
# Formula, required variable roles, observed series basis, output unit.
_FORMULAS = {
    "roc": ("100*(close[t]/close[t-w]-1)", ("close",), "split", "percent"),
    "momentum": ("closeadj[t-1]/closeadj[t-w]-1", ("closeadj",), "full", "decimal"),
    "gp_at": ("sum(gross_profit)/assets[last]", ("gross_profit", "assets"), "fiscal", "decimal"),
    "natr": ("100*Wilder(TR,w)/close[t]", ("high", "low", "close"), "split", "percent"),
}
_NATR_SEEDS = {"PROJECT_STATE_SEED20180102_DAILY_v1": "2018-01-02",
               "RESEARCH_SEED20140102_DAILY_v1": "2014-01-02"}
_FIXED = {"TALIB::NATR": ("natr", (14,)), "TALIB::ROC": ("roc", (10,)),
          "JKP153:ret_12_1": ("momentum", (12,)), "JKP153:gp_at": ("gp_at", (1, 4))}
_CONTEXT = Context(prec=40)


def _seal(**body):
    return deepcopy(dict(body, sha256=digest(body)))


def _check(record, kind):
    if (type(record) is not dict or record.get("kind") != kind or
            record.get("sha256") != digest({k: v for k, v in record.items() if k != "sha256"})):
        raise ValueError(f"{kind} digest mismatch")


def _header(source, as_of):
    pit._time(as_of)
    return dict(schema_version=VERSION, run_id=_text(source.get("run_id")),
                source_ref=_text(source.get("source_ref")), as_of=as_of)


def freeze_factor(definition, *, catalog=()):
    """Register an immutable specification. variables maps roles to source columns.

    window counts ROC lags, prior monthly closes, fiscal periods (1 year or
    4 quarters), or TR observations. A risk-only NATR requires seed_date.
    Other definitions use formula='documented' plus expression, unit, basis,
    min_inputs. They can be catalogued but never evaluated as executable text.
    catalog is the caller's prior frozen definitions, not an effectiveness claim.
    """
    required = "factor_id name formula_version source_ref rationale scope horizon test_plan falsifier"
    for field in required.split():
        _text(definition.get(field))
    op = _text(definition.get("formula"))
    if (op not in _FORMULAS and op != "documented") or definition["scope"] != _SCOPE:
        raise ValueError("unsupported formula or scope")
    extra = {"natr": ["seed_date"], "documented": ["expression", "unit", "basis", "min_inputs"]}
    _fields(definition, required.split() + ["formula", "variables", "direction", "window"] + extra.get(op, []))
    w, direction = definition["window"], definition["direction"]
    if definition["formula_version"] == "SHARADAR_JKP_NATIVE_STRICT4Q_gp_at_V10":
        if op != "gp_at" or w != 4 or definition["factor_id"] != "JKP153:gp_at":
            raise ValueError("frozen gp_at requires four quarters")
    fixed = _FIXED.get(definition["factor_id"])
    if fixed and (op != fixed[0] or w not in fixed[1]):
        raise ValueError("factor ID conflicts with frozen formula")
    if definition["formula_version"] in _NATR_SEEDS and op != "natr":
        raise ValueError("NATR version used by another formula")
    variables = definition["variables"]
    if type(variables) is not dict or not variables:
        raise ValueError("missing variable mapping")
    if op == "documented":
        for field in ["expression", "unit", "basis"]:
            _text(definition[field])
        if type(definition["min_inputs"]) is not int or definition["min_inputs"] < 1:
            raise ValueError("invalid minimum input count")
        metadata = {}
    else:
        expression, roles, basis, unit = _FORMULAS[op]
        _fields(variables, roles)
        metadata = dict(expression=expression, basis=basis, unit=unit)
    for role in variables:
        _text(role)
    columns = {_text(v) for v in variables.values()}
    if len(columns) != len(variables) or any(v.lower().startswith(
            ("forward_", "label_", "future_", "exit_", "realized_")) for v in columns):
        raise ValueError("ambiguous data mapping")
    if type(w) is not int or w < 1 or (op == "momentum" and w < 2) or (op == "gp_at" and w not in (1, 4)):
        raise ValueError("invalid window")
    if op == "natr":
        seed = definition["seed_date"]
        pit._day(seed)
        pinned = _NATR_SEEDS.get(definition["formula_version"])
        if direction != "risk" or (pinned and (seed != pinned or w != 14)):
            raise ValueError("NATR requires risk-only direction and consistent seed")
    elif direction not in ("higher", "lower") and not (op == "documented" and direction == "risk"):
        raise ValueError("invalid direction")
    if op != "documented":
        metadata["min_inputs"] = w + int(op in ("roc", "natr"))
    frozen = _seal(kind="definition", **definition, **metadata, effectiveness="unverified")
    for prior in catalog:
        _check(prior, "definition")
        if (prior["formula_version"] == definition["formula_version"] and
                any(prior[k] == definition[k] for k in ("name", "factor_id")) and prior != frozen):
            raise ValueError("definition conflict: assign a new formula_version")
    return frozen


def _visible(row, cutoff, replay):
    if not pit._known(row, cutoff, replay):
        return False
    if replay and (pit._time(row["received_at"]) < pit._time(row["available_at"]) or
                   ("revised_at" in row and pit._time(row["processed_at"]) < pit._time(row["revised_at"]))):
        raise ValueError("inconsistent replay clocks")
    return True


def _known_at(row, replay):
    fields = ["available_at", "revised_at"] + (["processed_at"] if replay else [])
    return max((row[k] for k in fields if k in row), key=pit._time)


def historical_pool(scope, records, *, as_of, replay=False):
    """Use D09 roster and joined identity/listing records, never a current list.

    Scope also carries run_id, source_ref, historical=True, member_history_complete,
    delisting_history_complete and verified publication evidence. Each effective
    record includes its historical symbol, optional sector and proof. Intervals
    are [valid_from, valid_to). A missing history limits the entire inference.
    """
    cutoff = pit._time(as_of)
    if (scope.get("historical") is not True or scope.get("market") != "XNAS" or
            scope.get("asset_types") != ["common_stock"] or type(replay) is not bool or
            scope.get("verified") is not True or not _visible(scope, cutoff, replay)):
        raise ValueError("historical scope missing, out of scope or unavailable")
    _text(scope.get("evidence_ref"))
    _text(scope.get("version"))
    if type(scope.get("candidate_ids")) is not list:
        raise ValueError("missing roster")
    limits = [k for k in ("candidate_set_complete", "member_history_complete",
                          "delisting_history_complete") if scope.get(k) is not True]
    visible, seen, identities, vintages = [], set(), {}, set()
    for r in records:
        if not _visible(r, cutoff, replay):
            continue
        if r.get("verified") is not True:
            raise ValueError("unverified identity or listing")
        _text(r.get("evidence_ref"))
        key = _text(r.get("source")), _text(r.get("record_id"))
        sid = _text(r.get("security_id"))
        if identities.setdefault(key, sid) != sid:
            raise ValueError("revision changed permanent identity")
        marker = key, _text(r.get("version"))
        vintage = key, pit._time(r["available_at"])
        if marker in seen or vintage in vintages:
            raise ValueError("duplicate or ambiguous listing version")
        seen.add(marker)
        vintages.add(vintage)
        visible.append(r)
    pool = build_universe_snapshot(dict(version=_text(scope.get("data_version")), records=visible),
                                   scope, as_of, replay=replay)
    members, symbols = {}, set()
    for item in pool["eligible"]:
        sid = item["security_id"]
        if len(item["evidence"]) != 1:
            raise ValueError("ambiguous eligible identity")
        row, = item["evidence"]
        _text(row.get("source_id"))
        symbol = _text(row.get("symbol"))
        if symbol in symbols:
            raise ValueError("duplicate historical symbol")
        symbols.add(symbol)
        members[sid] = dict(symbol=symbol, sector=_text(row["sector"]) if row.get("sector") else None)
    master = security_master([x["evidence"][0] for x in pool["eligible"]], as_of, replay=replay)
    if master["issues"]:
        raise ValueError("security mapping conflict")
    if pool["unknown"]:
        limits.append("unknown_eligibility")
    known_at = max((_known_at(row, replay) for row in [scope, *visible]), key=pit._time)
    return _seal(kind="pool", **_header(scope, as_of), replay=replay, members=members, inputs_known_at=known_at,
                 coverage=pool["coverage"], limits=limits, universe_version=pool["scope_version"],
                 data_version=pool["data_version"], snapshot_id=pool["snapshot_sha256"],
                 scope_digest=digest(scope), unknown=pool["unknown"], excluded=pool["excluded"])


def _snapshot(records, ids, cutoff, replay, *, data_version=None):
    """D09 keyed by permanent ID. Reject duplicate visible revisions, even identical ones."""
    now = pit._time(cutoff)
    seen = set()
    rows = []
    for row in records:
        key = _text(row.get("key"))
        if key not in ids:
            raise ValueError("unexpected security")
        if not _visible(row, now, replay):
            continue
        pit._verified(row)
        if data_version is not None and row.get("data_version") != data_version:
            raise ValueError("observation data version mismatch")
        marker = key, row["revision"]
        if marker in seen:
            raise ValueError("duplicate revision")
        seen.add(marker)
        rows.append(row)
    snapshot = pit.as_of(rows, cutoff, "replay" if replay else "research")
    return ({r["key"]: r for r in snapshot["rows"]},
            {g["key"]: g["reasons"] for g in snapshot["gaps"]}, snapshot["snapshot_id"])


def _calendar(spec, calendar, cutoff):
    _text(calendar.get("source_ref"))
    _text(calendar.get("version"))
    if calendar.get("verified") is not True or pit._time(calendar.get("available_at")) > cutoff:
        raise ValueError("unverified or future calendar")
    day = pit._day(calendar.get("observation_date"))
    sessions = calendar.get("sessions")
    if type(sessions) is not list or day > cutoff.date():
        raise ValueError("invalid observation date or sessions")
    days = [pit._day(d) for d in sessions]
    if days != sorted(set(days)):
        raise ValueError("duplicate or unordered sessions")
    op, n = spec["formula"], spec["min_inputs"]
    if op == "gp_at":
        if sessions:
            raise ValueError("fiscal periods belong to individual issuers")
    elif op == "momentum":
        months = [d.year * 12 + d.month for d in days]
        m = day.year * 12 + day.month
        if len(months) != n or months != list(range(m-n, m)):
            raise ValueError("expected consecutive prior month ends, excluding current month")
    elif not days or days[-1] != day:
        raise ValueError("session must end on observation date")
    elif op == "natr" and sessions[0] != spec["seed_date"]:
        raise ValueError("NATR seed mismatch")
    elif op == "roc" and len(days) != n:
        raise ValueError("wrong ROC horizon")
    if op in ("natr", "roc"):
        close = pit._time(calendar.get("close_at"))
        if close.date() != day or close > cutoff:
            raise ValueError("observation session not closed")


def _raw(spec, calendar, record):
    data = record["data"]
    if "no_value_reason" in data:
        _fields(data, ["no_value_reason"])
        return None, "rule_null", _text(data["no_value_reason"])
    op, w = spec["formula"], spec["window"]
    fiscal = op == "gp_at"
    names = ["basis", "currency", "dates", "values"] + (["unit", "fiscal_periods"] if fiscal else [])
    _fields(data, names)
    if data["basis"] != spec["basis"] or data["currency"] != "USD":
        raise ValueError("wrong series basis or currency")
    dates, values = data["dates"], data["values"]
    if type(dates) is not list or type(values) is not dict or any(not pit._text(d) for d in dates):
        raise ValueError("invalid observation window")
    if dates != sorted(set(dates)):
        raise ValueError("duplicate or unordered window")
    if op in ("natr", "roc") and pit._time(record["published_at"]) < pit._time(calendar["close_at"]):
        raise ValueError("price window published before close")
    publication_day = pit._time(record["published_at"]).date()
    for date in dates:
        if date > calendar["observation_date"] or pit._day(date) > publication_day:
            raise ValueError("future observation")
    n = len(dates)
    if not fiscal and n and dates != calendar["sessions"][-n:]:
        raise ValueError("non-contiguous or shifted window")
    if op == "natr" and n and dates[0] != spec["seed_date"]:
        raise ValueError("cannot restart NATR after a gap")
    if fiscal:
        periods = data["fiscal_periods"]
        if data["unit"] != "currency" or type(periods) is not list or len(periods) != n or n > w:
            raise ValueError("wrong fiscal unit or period count")
        quarters = []
        for period in periods:
            suffix = r"FY" if w == 1 else r"Q[1-4]"
            if not re.fullmatch(r"[0-9]{4}-" + suffix, _text(period)):
                raise ValueError("wrong fiscal period")
            if w == 4:
                quarters.append(int(period[:4])*4 + int(period[-1]))
        if any(b != a+1 for a, b in zip(quarters, quarters[1:])):
            raise ValueError("non-consecutive fiscal periods")
    if n < spec["min_inputs"]:
        return None, "insufficient_window", str(n)
    mapping = spec["variables"]
    if values.keys() - set(mapping.values()):
        raise ValueError("undeclared variable")
    series = {}
    for role, field in mapping.items():
        if field not in values:
            return None, "missing_value", field
        column = values[field]
        if type(column) is not list or len(column) != n:
            raise ValueError("unaligned variable")
        if op == "roc":
            column = [column[0], column[-1]]
        if role == "assets":
            column = column[-1:]
        if None in column:
            return None, "missing_value", field
        series[role] = [pit._number(value) for value in column]
    if fiscal:
        denominator = series["assets"][-1]
        if denominator < 0:
            raise ValueError("negative assets")
        if denominator == 0:
            return None, "zero_denominator", "assets"
        return sum(series["gross_profit"]) / denominator, None, None
    close = series["closeadj" if op == "momentum" else "close"]
    if any(x <= 0 for x in close):
        raise ValueError("nonpositive price")
    if op != "natr":
        return (close[-1] / close[0] - 1) * (100 if op == "roc" else 1), None, None
    state = (0, Decimal(0), None)
    for bar in zip(series["high"], series["low"], close, strict=True):
        state = _wilder(w, state, *bar)
    return 100 * state[1] / state[2], None, None


def _wilder(window, state, high, low, close):
    count, atr, previous = state
    if not high >= close >= low > 0:
        raise ValueError("invalid HLC")
    if previous is not None:
        tr = max(high-low, abs(high-previous), abs(low-previous))
        atr = atr + tr if count <= window else (atr*(window-1) + tr) / window
        if count == window:
            atr /= window
    return count+1, atr, close


def natr_segment(spec, *, instrument_id, data_version, calendar, observations, as_of,
                 expected_input, previous=None, expected_previous=None):
    """Continue one risk series over a frozen session axis, never across vintage or seed changes.

    calendar is the complete verified prefix from the seed; observations are
    only the new suffix. The host pins each new suffix independently. Corrections
    to an older prefix require a new data_version and replay from the seed.
    """
    _check(spec, "definition")
    if spec["formula"] != "natr" or spec["direction"] != "risk":
        raise ValueError("not a risk definition")
    _calendar(spec, calendar, pit._time(as_of))
    sid, version = _text(instrument_id), _text(data_version)
    if type(observations) is not list or not observations:
        raise ValueError("empty segment")
    scope = dict(instrument_id=sid, data_version=version, definition=spec["sha256"],
                 calendar_version=calendar["version"])
    if digest([scope, calendar, observations]) != expected_input:
        raise ValueError("unexpected data revision")
    axis, window = calendar["sessions"], spec["window"]
    state = (0, Decimal(0), None)
    if previous is not None:
        _check(previous, "natr_state")
        if (expected_previous != previous["sha256"] or scope != previous["scope"]
                or previous["prefix"] != digest(axis[:previous["count"]])
                or pit._time(previous["as_of"]) >= pit._time(as_of)):
            raise ValueError("incompatible checkpoint")
        state = previous["count"], Decimal(previous["atr"]), Decimal(previous["last_close"])
    elif expected_previous is not None:
        raise ValueError("missing checkpoint")
    if [row["date"] for row in observations] != axis[state[0]:]:
        raise ValueError("missing or repeated session")
    with localcontext(_CONTEXT):
        for row in observations:
            _fields(row, ("instrument_id","date","basis","available_at","source_ref","high","low","close"))
            _text(row["source_ref"])
            visible = pit._time(row["available_at"])
            if (row["instrument_id"] != sid or row["basis"] != "split" or visible > pit._time(as_of)
                    or visible.date() < pit._day(row["date"])
                    or (row["date"] == axis[-1] and visible < pit._time(calendar["close_at"]))):
                raise ValueError("unavailable bar")
            values = [row[key] for key in ("high","low","close")]
            if not all(type(v) is str and re.fullmatch(r"[0-9]{1,18}(?:\.[0-9]{1,18})?",v) for v in values):
                raise ValueError("missing or invalid bar")
            state = _wilder(window, state, *map(Decimal,values))
        count, atr, last = state
        result = str(100*atr/last) if count > window else None
    return _seal(kind="natr_state", scope=scope, as_of=as_of, count=count, atr=str(atr),
                 prefix=digest(axis), previous=expected_previous, input_sha256=expected_input,
                 last_close=str(last), natr=result, risk_only=True, execution_eligible=False)


def _ranks(values):
    """Average, one-based ranks for ties."""
    ranks = {}
    for _, group in groupby(sorted(values, key=values.get), key=values.get):
        ids = list(group)
        rank = Decimal(len(ranks)) + Decimal(len(ids)+1) / 2
        ranks.update(dict.fromkeys(ids, rank))
    return ranks


def _process(rows, spec, cleaning):
    _fields(cleaning, ["version", "clip", "neutralize", "standardize", "percentile"])
    _text(cleaning["version"])
    if any(type(cleaning[k]) is not bool for k in ("neutralize", "standardize", "percentile")):
        raise ValueError("explicit cleaning flags required")
    values = {sid: pit._number(r["raw_value"]) for sid, r in rows.items() if r["valid"]}
    if cleaning["clip"] is not None:
        if type(cleaning["clip"]) is not list or len(cleaning["clip"]) != 2:
            raise ValueError("expected lower and upper clip bounds")
        low, high = map(pit._number, cleaning["clip"])
        if low >= high:
            raise ValueError("invalid clipping bounds")
        values = {sid: min(high, max(low, x)) for sid, x in values.items()}
    if cleaning["neutralize"]:
        groups = defaultdict(list)
        for sid in list(values):
            sector = rows[sid]["sector"]
            if sector is None:
                rows[sid].update(valid=False, reason="unknown_sector")
                del values[sid]
            else:
                groups[sector].append(sid)
        for ids in groups.values():
            center = mean(values[sid] for sid in ids)
            for sid in ids:
                values[sid] -= center
    if cleaning["standardize"] and values:
        sigma = pstdev(values.values())
        if not sigma:
            for sid in values:
                rows[sid].update(valid=False, reason="constant_cross_section")
            return
        center = mean(values.values())
        values = {sid: (x-center)/sigma for sid, x in values.items()}
    if spec["direction"] == "lower":
        values = {sid: -x for sid, x in values.items()}
    if cleaning["percentile"]:
        values = {sid: rank/len(values) for sid, rank in _ranks(values).items()}
    for sid, value in values.items():
        rows[sid]["processed_value"] = str(value)


def compute_factor(spec, pool, observations, *, calendar, cleaning, batch_id, code_version, valid_until):
    """One D09 revision per security/window. Missing components remain explicit.

    calendar.sessions is an attested ascending date axis, ending today for
    ROC/NATR, prior month ends for momentum, [] for issuer fiscal periods.
    data has dates, currency, basis and values (column -> aligned decimal list).
    Cleaning order: fixed clipping, sector demeaning, population z-score,
    direction, optional average percentile. Score projection is half-even, 6 dp.
    """
    _check(spec, "definition")
    _check(pool, "pool")
    if spec["formula"] not in _FORMULAS:
        raise ValueError("registration only: no verified numerical implementation")
    at = pool["as_of"]
    if pit._time(valid_until) <= pit._time(at):
        raise ValueError("expired definition")
    _calendar(spec, calendar, pit._time(at))
    chosen, gaps, snapshot = _snapshot(observations, pool["members"], at, pool["replay"],
                                        data_version=pool["data_version"])
    rows = {}
    with localcontext(_CONTEXT):
        for sid, identity in pool["members"].items():
            value, reason, detail = None, "data_unavailable", gaps.get(sid, ["no_visible_window"])
            if sid in chosen:
                value, reason, detail = _raw(spec, calendar, chosen[sid])
            rows[sid] = dict(**identity, raw_value=None if value is None else str(value),
                             processed_value=None, valid=reason is None, reason=reason, detail=detail,
                             evidence_ref=chosen[sid]["evidence_ref"] if sid in chosen else None,
                             revision=chosen[sid]["revision"] if sid in chosen else None,
                             clocks={k: v for k, v in chosen.get(sid, {}).items()
                                     if k.endswith("_at") or k == "effective_from"})
        _process(rows, spec, cleaning)
        risk = spec["direction"] == "risk"
        scores = []
        for sid, row in rows.items():
            score = format(Decimal(row["processed_value"]), ".6f") if row["valid"] and not risk else None
            scores.append(dict(instrument_id=sid, symbol=row["symbol"], score=score,
                               signal_available_at=at, missing_reason=row["reason"] or ("risk_only" if risk else None)))
    coverage = dict(pool["coverage"], valid=sum(r["valid"] for r in rows.values()),
                    scored=sum(r["score"] is not None for r in scores))
    status = ("limited" if pool["limits"] else "empty" if not rows else "risk_only" if risk else
              "complete" if coverage["scored"] == len(rows) else "partial" if coverage["scored"] else "no_scores")
    clocks = [pool["inputs_known_at"], calendar["available_at"]]
    clocks.extend(_known_at(row, pool["replay"]) for row in chosen.values())
    batch = _seal(kind="FactorScore", **_header(pool, at), batch_id=_text(batch_id),
                  inputs_known_at=max(clocks, key=pit._time),
                  code_version=_text(code_version), valid_until=valid_until, definition=spec,
                  cleaning=cleaning, calendar_digest=digest(calendar), observation_date=calendar["observation_date"],
                  universe_version=pool["universe_version"], data_version=pool["data_version"],
                  pool_digest=pool["sha256"], snapshot_id=snapshot, members=pool["members"],
                  replay=pool["replay"], coverage=coverage, limits=pool["limits"], rows=scores,
                  exclusions={r["security_id"]: r["reason"] for r in pool["excluded"]},
                  status=status, detail_digest=digest(rows))
    return dict(batch=batch, details=rows)


def read_scores(batch, *, at, expected_sha256):
    """Read a pinned, unexpired non-risk batch as phase-one FactorScore rows."""
    _check(batch, "FactorScore")
    _check(batch["definition"], "definition")
    if batch["sha256"] != expected_sha256 or batch["schema_version"] != VERSION:
        raise ValueError("batch version conflict")
    instant = pit._time(at)
    if not pit._time(batch["as_of"]) <= instant < pit._time(batch["valid_until"]):
        raise ValueError("batch outside validity")
    if batch["definition"]["direction"] == "risk":
        raise ValueError("risk only")
    seen = set()
    for row in batch["rows"]:
        _validate_data("FactorScore", row, instant)
        sid = row["instrument_id"]
        if (sid in seen or batch["members"].get(sid, {}).get("symbol") != row["symbol"]
                or row["signal_available_at"] != batch["as_of"]):
            raise ValueError("score identity or timing conflict")
        seen.add(sid)
    if (seen != batch["members"].keys() or len(seen) != batch["coverage"]["eligible"] or
            sum(r["score"] is not None for r in batch["rows"]) != batch["coverage"]["scored"]):
        raise ValueError("incomplete batch")
    return deepcopy(batch["rows"])


def score_manifest(batch, *, expected_sha256, period_id, published_at, received_at, excluded_symbols):
    """Return just the S04-01 wire fields. No publication or inferred receipt.

    The host supplies the actual clocks and historical aliases of excluded
    roster members. Higher scores are preferred after orientation in _process.
    Only an empty wire list is COMPLETE_EMPTY. Nonempty all-null rows are NO_SCORES.
    The consumer separately pins digest(manifest), not the research batch pin.
    """
    signal = batch["as_of"]
    rows = read_scores(batch, at=signal, expected_sha256=expected_sha256)
    if batch["limits"] or not (pit._time(batch["inputs_known_at"]) <= pit._time(published_at)
                               <= pit._time(received_at) <= pit._time(signal)):
        raise ValueError("incomplete history or invalid delivery clocks")
    _fields(excluded_symbols, batch["exclusions"])
    for sid, reason in sorted(batch["exclusions"].items()):
        rows.append(dict(instrument_id=sid, signal_available_at=signal, symbol=_text(excluded_symbols[sid]),
                         score=None, missing_reason=reason))
    if len(rows) != batch["coverage"]["candidate_total"]:
        raise ValueError("incomplete roster")
    spec, cleaning = batch["definition"], batch["cleaning"]
    scale = "percentile" if cleaning["percentile"] else "zscore" if cleaning["standardize"] else spec["unit"]
    count = batch["coverage"]["scored"]
    state = "COMPLETE_NONEMPTY" if count else "NO_SCORES" if rows else "COMPLETE_EMPTY"
    return dict(batch_id=batch["batch_id"], factor_id=spec["factor_id"], definition_version=spec["formula_version"],
                period_id=_text(period_id), scope_version=batch["universe_version"], data_version=batch["data_version"],
                program_version=batch["code_version"], direction="higher", scale=scale, horizon=spec["horizon"],
                complete_batch=True, batch_status=state,
                valid_score_count=count, signal_available_at=signal, published_at=published_at,
                received_at=received_at, valid_until=batch["valid_until"], rows=rows)


def reuse_report(first, second, *, reviews, framework_gaps):
    """Compare two distinct implementations through one reader and independent reviews."""
    if first["definition"]["formula"] == second["definition"]["formula"]:
        raise ValueError("two different formula types required")
    if len(reviews) != 2 or first["batch_id"] == second["batch_id"]:
        raise ValueError("need two distinct reviewed batches")
    results = []
    for batch, review in zip((first, second), reviews):
        _check(review, "handoff")
        spec = batch["definition"]
        rows = read_scores(batch, at=batch["as_of"], expected_sha256=review["batch_digest"])
        results.append(dict(batch_id=batch["batch_id"], factor_id=spec["factor_id"],
                            formula=spec["formula"], variables=spec["variables"], window=spec["window"],
                            basis=spec["basis"], scored=sum(r["score"] is not None for r in rows),
                            checks=review["checks"], label_gaps=review["label_gaps"]))
    gaps = [_text(g) for g in framework_gaps]
    if not all(x["scored"] for x in results):
        gaps.append("no_valid_scores")
    return _seal(kind="reuse", reused=not gaps, framework_gaps=gaps, results=results)
