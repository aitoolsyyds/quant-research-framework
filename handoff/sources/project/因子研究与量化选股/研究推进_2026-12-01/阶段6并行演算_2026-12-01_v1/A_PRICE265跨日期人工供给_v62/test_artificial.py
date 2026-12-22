from collections import Counter
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from fractions import Fraction
from pathlib import Path
import json
import os
import resource
import sys
import traceback

import scoped

H = Path(__file__).resolve().parent
checks, opened, unexpected = [], [], []
inputs = None


def observe(event, args):
    if event == "ctypes.dlopen" and inputs is not None:
        name = args[0]
        if isinstance(name, str) and str(scoped.P.parent.parent) in name:
            path = Path(name).resolve()
            inputs.read(path)
            opened.append(dict(path=str(path), bytes=path.stat().st_size, event=event))
    if event != "open" or not isinstance(args[0], (str, bytes, os.PathLike)):
        return
    path = Path(os.fsdecode(args[0])).resolve()
    if not path.is_relative_to(scoped.P.parent.parent) or not path.is_file():
        return
    # The initial read chain is limited to known delivery manifests.
    metadata = {folder / "delivery_manifest.json" for folder in
                (scoped.C44, scoped.C39, scoped.C41, scoped.B28, scoped.B46, scoped.B47, scoped.D46, scoped.C7)}
    if path.is_relative_to(H) or path in metadata or inputs is not None and path in inputs.pins:
        opened.append(dict(path=str(path), bytes=path.stat().st_size, event=event))
        return
    unexpected.append(str(path))
    raise AssertionError(f"Read outside reviewed code/metadata: {path}")


class MeasuredAPI(scoped.API):
    pass


# Route runtime reads through the audit instance before bootstrap.
base_init = scoped.PublicInputs.__init__
def register(obj):
    global inputs
    base_init(obj)
    inputs = obj
scoped.PublicInputs.__init__ = register


def fixture(first="2017-01-02", last="2018-05-01"):
    begin, end = map(date.fromisoformat, (first, last))
    days = [begin + timedelta(days=k) for k in range((end - begin).days + 1)
            if (begin + timedelta(days=k)).weekday() < 5]
    following = days[-1] + timedelta(days=1)
    while following.weekday() >= 5:
        following += timedelta(days=1)
    times = [datetime.combine(d, datetime.min.time(), tzinfo=timezone.utc) + timedelta(hours=21)
             for d in days + [following]]
    cal = [dict(date=d.isoformat(), close_at=times[i].isoformat(), ready_at=times[i+1].isoformat())
           for i, d in enumerate(days)]
    ids = ["ARTIFICIAL:A62_A", "ARTIFICIAL:A62_B"]
    rows = []
    for j, pid in enumerate(ids):
        for i, day in enumerate(cal):
            close = 41.0 + i * 0.125 + ((i * 13 + j * 7) % 23) * 0.25 + j * 11
            op = close + (i % 5 - 2) * 0.125
            values = dict(close=close, open=op, high=max(close, op) + 1.125,
                          low=min(close, op) - 0.875, volume=float(120 + i * 5 + i % 11),
                          closeadj=close * 1.125, closeunadj=close * 0.875)
            if i % 23 == 0:
                values["volume"] = 0.0
            fields = {f: dict(value=v, state="VALID", source_field="stocks." + f,
                              unit=api.finite.UNITS[f], available_at=day["ready_at"],
                              locator=f"ARTIFICIAL:{j}:{day['date']}:{f}") for f, v in values.items()}
            rows.append(dict(security_id=pid, index=i, observed=True, fields=fields))
    return dict(origin="ARTIFICIAL", snapshot="ARTIFICIAL_A62_NONCONSTANT",
                calendar_id="ARTIFICIAL_A62_WEEKDAYS_NOT_XNAS", ids=ids, calendar=cal, rows=rows, schedules=[])


def schedule(packet, *days):
    by_date = {r["date"]: r for r in packet["calendar"]}
    return [dict(period_id=d, observation_endpoint=d, signal_at=by_date[d]["ready_at"],
                 output_ids=packet["ids"]) for d in days]


def comparable(rows):
    def stable(r):
        return {k: r.get(k) for k in ("raw", "status", "scalar_kind", "dependency_locators",
                 "latest_input_available_at", "reason_codes", "unit", "output_unit", "certificate")}
    return {(r["source_id"], r["period_id"], r["security_id"], r["component_id"]): stable(r) for r in rows}


def close(a, b, tolerance=2e-12):
    assert abs(a - b) <= tolerance * max(1, abs(b)), (a, b)


def expect_error(name, call, snippet):
    try:
        call()
    except ValueError as e:
        assert snippet in str(e), str(e)
        checks.append(name)
        return
    raise AssertionError(name)


def main():
    packet = fixture()
    prepared = api.prepare(packet)
    early, late = "2017-12-29", "2018-04-30"
    qs = schedule(packet, early, late)
    scope = api.bind(prepared, qs)
    rows = api.calculate(prepared, scope)
    want = {(sid, d, p, component) for sid, rec in api.catalog.items() for d in (early, late)
            for p in packet["ids"] for component in rec["components"]}
    assert len(want) == len(rows) == 1264
    assert set(comparable(rows)) == want
    per_source = Counter(r["source_id"] for r in rows)
    assert len(per_source) == 265
    assert all(r["origin"] == "ARTIFICIAL" and r["score"] is None for r in rows)
    assert all(r["status"] in ("FINITE", "SOURCE_NULL", "HELD") for r in rows)
    for r in rows:
        assert (type(r["raw"]) is (int if r["scalar_kind"] == "integer" else float)) if r["status"] == "FINITE" else r["raw"] is None
        if r["latest_input_available_at"] is not None:
            assert api.finite.CLOCK(r["latest_input_available_at"]) <= api.finite.CLOCK(r["signal_available_at"])
        assert all(locator.split(":")[2] <= r["observation_endpoint"] for locator in r.get("dependency_locators", []))
    checks.append("All 265 sources, 316 components and 1264 keys, typed and point-in-time locators")

    table = {(r["source_id"], r["period_id"], r["security_id"]): r for r in rows
             if len(api.catalog[r["source_id"]]["components"]) == 1}
    for pid in packet["ids"]:
        assert table["TALIB::RSI", early, pid]["reason_codes"] == ["BEFORE_REGISTERED_SEED"]
        assert table["TALIB::STC", late, pid]["reason_codes"] == ["DECLARED_SEED_NOT_IN_SUPPLIED_PREFIX"]
        assert table["TALIB::RSI", late, pid]["seed_identity"]["seed_date"] == "2018-01-02"
    assert all(r["status"] == "SOURCE_NULL" and r["raw"] is None and r["reason_codes"] == ["BEFORE_REGISTERED_SEED"]
               for r in rows if r["period_id"] == early and r["source_id"] in api.seeds
               and api.seeds[r["source_id"]] == "2018-01-02")
    checks.append("Original seed, before-seed NULL and missing registered prefix HELD")

    t = prepared.index[late]
    seed = prepared.index["2018-01-02"]
    for pid in packet["ids"]:
        q = [Fraction.from_float(prepared.context.rows[pid, i]["fields"]["close"]["value"]) for i in range(t + 1)]
        expected = {"TALIB::SMA": sum(q[-30:]) / 30, "TALIB::MOM": q[-1] - q[-11],
                    "TALIB::ROC": (q[-1] / q[-11] - 1) * 100}
        ema = sum(q[seed:seed+30]) / 30
        for value in q[seed+30:]:
            ema += Fraction(2, 31) * (value - ema)
        expected["TALIB::EMA"] = ema
        for sid, answer in expected.items():
            row = table[sid, late, pid]
            assert row["status"] == "FINITE"
            close(row["raw"], float(answer))
    checks.append("Independent Fraction SMA, MOM, ROC and seeded EMA for both native surrogates")

    representative = ["TALIB::SMA", "TALIB::EMA", "TALIB::RSI", "TALIB::CDLDOJI", "TALIB::CDLHIKKAKE",
                      "TALIB::HT_TRENDMODE", "FORMULAIC101:012", "QLIB::KMID"]
    joined = api.calculate(prepared, api.bind(prepared, qs, representative))
    reversed_rows = api.calculate(prepared, api.bind(prepared, list(reversed(qs)), list(reversed(representative))))
    separate = [r for q in qs for r in api.calculate(prepared, api.bind(prepared, [q], representative))]
    assert comparable(joined) == comparable(reversed_rows) == comparable(separate)
    extended = fixture(last="2018-05-09")
    for row in extended["rows"]:
        if row["index"] > t:
            for f in ("open", "high", "low", "close", "closeadj", "closeunadj"):
                row["fields"][f]["value"] *= 99
    more = api.prepare(extended)
    assert more.input_hash != prepared.input_hash
    assert comparable(joined) == comparable(api.calculate(more, api.bind(more, qs, representative)))
    checks.append("Representative order, chunk and future-append invariance including confirmation and recursive routes")

    faulty = deepcopy(packet)
    ix = t
    late_cell = next(x for x in faulty["rows"] if x["security_id"] == packet["ids"][0] and x["index"] == ix)
    late_cell["fields"]["close"]["available_at"] = "2018-05-02T21:00:00+00:00"
    missing = next(x for x in faulty["rows"] if x["security_id"] == packet["ids"][1] and x["index"] == ix)
    missing["fields"]["close"].update(value=None, state="SOURCE_NULL")
    altered = api.prepare(faulty)
    got = api.calculate(altered, api.bind(altered, [qs[1]], ["TALIB::MOM", "TALIB::SMA", "TALIB::EMA"]))
    assert all(r["status"] == ("HELD" if r["security_id"] == packet["ids"][0] else "SOURCE_NULL")
               and r["raw"] is None for r in got)
    assert any("DEPENDENCY_CLOCK_REJECT" in s for r in got for s in r["reason_codes"])
    bad = deepcopy(packet)
    cell = next(x for x in bad["rows"] if x["security_id"] == packet["ids"][0] and x["index"] == ix)
    cell["fields"]["close"].update(value=-40.0, state="KNOWN_INVALID")
    badp = api.prepare(bad)
    assert [r["status"] for r in api.calculate(badp, api.bind(badp, [qs[1]], ["TALIB::SMA"]))] == ["SOURCE_NULL", "FINITE"]
    checks.append("Late field HELD vs explicit source NULL and bad numeric state, localized per ID")

    old_scope = api.bind(prepared, qs, ["TALIB::SMA"])
    heldrow = prepared.context.rows.pop((packet["ids"][0], t))
    expect_error("Prepared index dictionary mutation rejected", lambda: api.calculate(prepared, old_scope), "Prepared")
    prepared.context.rows[packet["ids"][0], t] = heldrow
    prepared.index[late] = t - 1
    expect_error("Prepared date-to-index mutation rejected", lambda: api.calculate(prepared, old_scope), "Prepared")
    prepared.index[late] = t
    changed_scope = deepcopy(old_scope)
    changed_scope["source_hashes"]["TALIB::SMA"] = "different"
    expect_error("Source binding mutation rejected", lambda: api.calculate(prepared, changed_scope), "Scope binding")
    expect_error("Duplicate request rejected", lambda: api.bind(prepared, [qs[0], qs[0]]), "repeated")
    expect_error("Too early decision rejected", lambda: api.bind(prepared, [dict(qs[1], signal_at="2018-04-30T21:00:00Z")]), "precedes")
    short = deepcopy(packet)
    short["rows"].pop()
    expect_error("Missing coordinate requires explicit absence", lambda: api.prepare(short), "Full explicit")

    # Exercise the STC route at its existing seed in a separate small synthetic prefix.
    stcp = fixture("1997-12-31", "1998-04-09")
    bound = api.prepare(stcp)
    z = api.calculate(bound, api.bind(bound, schedule(stcp, "1998-04-09"), ["TALIB::STC"]))
    assert all(r["status"] == "FINITE" and r["seed_identity"]["seed_date"] == "1997-12-31" and r["certificate"] for r in z)
    checks.append("STC existing seed and certified output exercised on separate prefix")

    (H/"artificial_outputs.json").write_text(json.dumps(rows, ensure_ascii=False, indent=2, allow_nan=False) + "\n")
    (H/"test_scope.json").write_text(json.dumps(dict(
        expected_keys=len(want), sources=len(per_source), components=len(want)//4,
        origin="ARTIFICIAL", state_counts=Counter(r["status"] for r in rows),
        calendar_scope=packet["calendar_id"], endpoints=[early, late], ids=packet["ids"],
        input_hash=prepared.input_hash, prepared_hash=prepared.prepared_hash,
        separate_stc_keys=len(z)), indent=2, ensure_ascii=False) + "\n")


status = "ISSUES"
sys.addaudithook(observe)
try:
    api = MeasuredAPI()
    main()
    status = "PASS_ARTIFICIAL_PRICE265_MULTI_ENDPOINT"
finally:
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform == "darwin" else 1024)
    result = dict(status=status, PID=os.getpid(), checks=checks, public_reads=inputs.reads if inputs else [],
                  file_open_events=opened, public_full_open_logical_bytes=sum(r["bytes"] for r in opened),
                  unexpected_project_read_attempts=unexpected, peak_RSS_bytes=rss, real_values_read=0,
                  exception=traceback.format_exc() if sys.exc_info()[0] is not None else None)
    (H/"test_result.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(status, os.getpid(), len(checks), "checks; RSS", rss, "control", result["public_full_open_logical_bytes"], flush=True)
