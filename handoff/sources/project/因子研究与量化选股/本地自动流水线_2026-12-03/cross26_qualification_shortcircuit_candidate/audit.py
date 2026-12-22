"""Compare status witnesses with original C47 and test exact-output limitations."""
from collections import Counter
from datetime import date, datetime, timedelta, timezone
import io
import json
from hashlib import sha256
from pathlib import Path
import sys

import numpy as np

from qualify import LOCAL_QUOTE_FIELDS, WITNESSES, OwnPool, qualify

HERE = Path(__file__).resolve().parent
CROSS = HERE.with_name("other39_cross26")
sys.path.insert(0, str(CROSS))
from common import doc, frozen_code, load, pin, read, save, specs

REF = HERE.with_name("other39_cross26_reference_v1") / "real_reference_2009_2010_v1"


def clock(day):
    return datetime(day.year, day.month, day.day, 21, tzinfo=timezone.utc).isoformat()


def artificial():
    pins = frozen_code()
    runtime = load(pins["runtime"], "runtime")
    rt = load(pins["overlay"], "_rank_qualification_candidate").NativeRuntime()
    source_specs, _ = specs()
    sources = {row["source_id"].split(":")[1]: row for row in source_specs}
    assert set(sources) == set(WITNESSES)
    days = [date(2009, 1, 1) + timedelta(days=i) for i in range(254)]
    calendar = [dict(period_id=d.isoformat(), close_at=clock(d), input_ready_at=clock(e))
                for d, e in zip(days, days[1:])]
    t = 251
    s = calendar[t]
    ids = ["SHARADAR:1", "SHARADAR:2", "SHARADAR:3"]
    target = ids[0]
    schedule = dict(period_id=s["period_id"], asof_index=t, eligibility_known_at=s["input_ready_at"],
                    signal_available_at=s["input_ready_at"], output_ids=[target])

    def actual(sid, unknown, quote):
        pools = [dict(members=ids, expected_members=ids, known_at=x["close_at"], bound=True,
                      unknown_candidates=unknown and i == t + WITNESSES[sid][1],
                      source_binding=f"ARTIFICIAL_OWN:{x['period_id']}") for i, x in enumerate(calendar)]
        ctx = runtime.RealContext(ids, calendar, pools, schedule, "daily", test_only=True)
        ctx.runtime = rt
        ctx.current_source_id = sources[sid]["source_id"]
        calls, leaf_calls = [], set()
        def leaf(native, j, field):
            leaf_calls.add((native, j, field))
            value = 10 + (j * (ids.index(native) + 1)) % 53 + ["open", "high", "low", "close", "volume"].index(field)
            return (value if quote == "VALID" else None, quote, calendar[j]["input_ready_at"],
                    f"ARTIFICIAL_QUOTE:{native}:{j}:{field}")
        ctx.leaf_provider = leaf
        ctx.reset(s["period_id"])
        op, short = rt.c.daily(ctx, ctx.current_source_id, t)
        original = op.ranked
        def observe(label, j, fn, ranker=None):
            calls.append((label, j))
            return original(label, j, fn, ranker)
        op.ranked = observe
        try:
            raw = op.value(short, target, t)
        except ValueError as error:
            if str(error) != "UNPROVEN_DISTINCT_ROOT_ORDER":
                raise
            ctx.mark(str(error))
            raw = None
        root = runtime.trace_root(ctx.refs)
        expanded = runtime.expand_trace(root, ctx.trace_nodes)
        assert expanded == leaf_calls
        witness, offset = WITNESSES[sid]
        witness_index = t + offset
        proof = next(node for node in ctx.trace_nodes.values()
                     if (node["node"],node["index"]) == (witness,witness_index))
        return dict(witness_qualification_locator=proof["qualification_source"],
                    witness_model_at=pools[witness_index]["known_at"], state="HELD" if ctx.unknown else "SOURCE_NULL" if raw is None else "FINITE",
                    max_clock=None if ctx.max_clock is None else ctx.max_clock.isoformat(),
                    reasons=sorted(set(ctx.unknown) if ctx.unknown else ctx.known_nulls),
                    leaf_count=len(expanded), direct_leaf_fields=sorted(root["leaf_ranges"]),
                    trace_root=root, first_call=list(calls[0]), raw=None if raw is None else str(raw),
                    rank_calls=[list(x) for x in sorted(set(calls))],
                    expanded_leaf_sha256=sha256(json.dumps(sorted(expanded)).encode()).hexdigest())

    evidence = {}
    standalone = {}
    for sid, spec in sources.items():
        label, offset = WITNESSES[sid]
        day = calendar[t + offset]
        pool = OwnPool(day["period_id"], day["close_at"], "ARTIFICIAL_OWN:"+day["period_id"], True, 1)
        candidate = qualify(spec["source_id"], t, calendar, {pool.period: pool})
        full = actual(sid, True, "VALID")
        source_null = actual(sid, True, "SOURCE_NULL")
        rejected = actual(sid, True, "G2_PURPOSE_QUALITY")
        verified_null = actual(sid, False, "SOURCE_NULL")
        assert full["first_call"] == source_null["first_call"] == rejected["first_call"] == [label,t+offset], sid
        assert all(r["state"] == candidate["guaranteed_state_if_calculated"] and
                   set(candidate["required_reason_subset"]) <= set(r["reasons"])
                   for r in (full, source_null, rejected)), sid
        assert all(r["witness_qualification_locator"] == candidate["qualification_evidence"]
                   and r["witness_model_at"] == candidate["qualification_model_at"]
                   for r in (full,source_null,rejected))
        if sid=="001":
            assert full["leaf_count"]==36 and source_null["leaf_count"]==18
            assert full["expanded_leaf_sha256"]!=source_null["expanded_leaf_sha256"]
        if sid=="033":
            good = actual(sid,False,"VALID")
            # 21/24 < 35/38 < 49/52. Target has normalized rank 3/3.
            assert good["state"]=="FINITE" and good["raw"]=="1"
            standalone[sid]=dict(expected="1",observed=good["raw"],ratios=["21/24","35/38","49/52"])
        assert verified_null["state"] == "SOURCE_NULL", (sid, verified_null)
        assert full["leaf_count"] and source_null["leaf_count"], sid
        assert full["reasons"] != rejected["reasons"], sid
        assert full["max_clock"] != rejected["max_clock"], sid
        assert qualify(spec["source_id"], t, calendar, {}) is None
        assert qualify(spec["source_id"], t, calendar, {pool.period:
                       OwnPool(pool.period, day["input_ready_at"], "ARTIFICIAL_LATE", True, 1)}) is None
        assert qualify(spec["source_id"], t, calendar, {pool.period:
                       OwnPool(pool.period, pool.model_at, "ARTIFICIAL_KNOWN", True, 0)}) is None
        assert full["direct_leaf_fields"] == sorted(LOCAL_QUOTE_FIELDS.get(sid, ())), (sid, full)
        evidence[spec["source_id"]] = dict(source_version=spec["source_version"], project_version=spec["project_version"],
            source_binding=spec["variant_key"], qualification_only=candidate,
            full_runtime_valid_quotes=full, full_runtime_null_quotes=source_null, full_runtime_unknown_quotes=rejected,
            complete_pool_null_quotes=verified_null, needs_market_to_reproduce_full_row=True)
    return evidence, pins, standalone


def roster_status_census():
    manifest = doc(pin(REF / "INPUT_READY.json"))
    files = manifest["files"]
    proofs = doc(files["proofs"])["nodes"]
    cal = doc(files["calendar"])["calendar"]
    positions = {x["period_id"]: i for i, x in enumerate(cal)}
    roster = {x["period"]: x for x in proofs}
    with np.load(io.BytesIO(read(files["reference"])), allow_pickle=False) as ref, \
            np.load(io.BytesIO(read(files["output"])), allow_pickle=False) as output:
        pools = {}
        for i, day in enumerate(ref["dates"].tolist()):
            q = roster[day]
            assert q["complete"] is True and q["asof_at"] == cal[positions[day]]["close_at"]
            pools[day] = OwnPool(day, q["known_at"], q["locator"], q["complete"],
                                  int(np.count_nonzero(ref["state"][i] == 2)))
        in_bucket = output["native"] % 64 == 44
        rows = [(day,int(np.count_nonzero((output["state"][i] == 1) & in_bucket)))
                for i, day in enumerate(output["observations"].tolist())]
    counts = Counter()
    for day,n in rows:
        for s in WITNESSES:
            assert qualify("FORMULAIC101:" + s, positions[day], cal, pools) is not None,(s,day)
            counts["FORMULAIC101:" + s] += n
    assert len(rows) == 252 and len(counts) == 26 and sum(counts.values()) == 263952
    return dict(per_source=dict(counts), factor_rows_materialized=0, output_sessions=len(rows),
                status_only_certificates=sum(counts.values()), quote_reads=0)


if __name__ == "__main__":
    sink = Path(sys.argv[1])
    assert sink.parent == HERE and sink.resolve() == sink
    per_source, bindings, standalone = artificial()
    result = save(sink, dict(artificial_cases=4*len(per_source)+len(standalone), sources=per_source, literal_complete_rank=standalone,
        real_qualification_census=roster_status_census(), public_operational_pins=bindings,
        formula_calls_real=0, quote_body_opens=0, qualification_only_is_production_result=False))
    print(json.dumps(result, ensure_ascii=False))
