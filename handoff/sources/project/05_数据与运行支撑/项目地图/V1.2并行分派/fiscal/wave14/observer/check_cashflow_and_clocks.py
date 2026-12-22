"""Independently read the 5,832 published rows and audit cash-flow/report clocks."""
from collections import Counter
from datetime import datetime
from fractions import Fraction
import gzip
import json
from pathlib import Path
import sys

import observe_existing as observer

r, a = observer.p, observer.A
HOME = Path(__file__).resolve().parent
CASH_FIELDS = {"ncfo","ncff","ncfdebt","ncfcommon","ncfdiv"}
KEY_FIELDS = ("source_id","security_id","period_id","signal_available_at")
TOLERATED = {"ocfq_saleq_std","saleq_su"}


def key(row):
    return tuple(row[k] for k in KEY_FIELDS)


def load_expectation(month, staged):
    ref=staged["expected"][month]["expected_rows"]
    with gzip.open(a.checked(ref),"rt",encoding="utf-8") as f:
        rows=[json.loads(line) for line in f]
    lookup={key(row):row for row in rows}
    assert len(rows)==len(lookup)==2916
    return ref,lookup


def check_clock(value, cutoff):
    if value is None:
        return 0
    assert datetime.fromisoformat(value) <= cutoff
    return 1


def cash_sources(plans):
    first=r.PERIODS[0]
    fields={card["source_id"]:sorted(CASH_FIELDS & set(card["effective_numeric_fields"]))
            for card in plans[first]["operator_cards"]}
    result={source:fields for source,fields in fields.items() if fields}
    assert len(result)==23 and set().union(*(set(s) for s in result.values()))==CASH_FIELDS
    assert {card["source_id"]:sorted(CASH_FIELDS & set(card["effective_numeric_fields"]))
            for card in plans[r.PERIODS[1]]["operator_cards"]}==fields
    return result


def cash_report_clock_vector(row):
    fields=("requested_field","dimension","reportperiod","native_assumed_available_at",
            "model_anchor_next_session_close")
    return Counter(tuple(leaf.get(field) for field in fields) for leaf in row["used"]
                   if leaf.get("requested_field") in CASH_FIELDS)


def verify_month(month, stage, proof, sources, partition, schema):
    ref, expected=load_expectation(month,stage)
    decisions=stage["calendar"][month]["decision_at"]
    cutoff=datetime.fromisoformat(decisions)
    sample_buckets={int(k[1].split(":")[1]) % 64 for k in expected}
    seen=set()
    stats, cash, used_fields = Counter(),Counter(),Counter()
    compared_states=Counter()
    open_files=0
    for bucket in sorted(sample_buckets):
        directory=r.OUT/f"period={month}"/f"bucket={bucket:02d}"
        commit_ref=proof["commit_pins"][month][bucket]
        assert Path(commit_ref["path"])==directory/"commit.json"
        commit=a.read(a.checked(commit_ref))
        members={}
        for name,src in commit["files"].items():
            assert Path(src["path"])==directory/f"{name}.parquet"
            members[name]=a.checked(src).read_bytes()
            open_files+=1
        reader=partition(schema,members)
        for actual in reader.rows():
            k=key(actual)
            if k not in expected:
                continue
            assert k not in seen
            seen.add(k)
            wanted=expected[k]
            assert actual["component_id"]==wanted["component_id"]=="raw_exact"
            assert actual["state"]==wanted["state"] and actual["origin"]==wanted["origin"]=="REAL"
            assert actual["signal_available_at"]==wanted["signal_available_at"]==decisions
            assert actual["actual_available_at"] is actual["actual_published_at"] is None
            assert wanted["actual_available_at"] is wanted["actual_published_at"] is None
            compared_states[actual["state"]]+=1

            stats["latest_input_clock"]+=check_clock(actual["latest_input_available_at"],cutoff)
            stats["oracle_latest_input_clock"]+=check_clock(wanted["latest_input_available_at"],cutoff)
            for role,row in (("actual",actual),("expected",wanted)):
                for leaf in row["used"]:
                    field=leaf.get("requested_field")
                    stats[f"{role}_modeled_availability"]+=check_clock(leaf.get("native_assumed_available_at"),cutoff)
                    stats[f"{role}_modeled_report_anchor"]+=check_clock(leaf.get("model_anchor_next_session_close"),cutoff)
                    used=(leaf.get("source_ref") or {}).get("used_versions",[])
                    for version in used:
                        assert type(version["parquet_physical_ordinal"]) is int
                        if actual["state"]=="FINITE":
                            assert version["decoded_native_id"]==actual["security_id"]
                    stats[f"{role}_selected_report_versions"]+=len(used)
                    if field in CASH_FIELDS:
                        used_fields[(role,field)]+=1
                        if leaf.get("native_assumed_available_at") is not None:
                            cash[f"{role}_modeled_cash_leaves"]+=1
            if actual["state"]=="FINITE":
                have, want=map(Fraction,(actual["raw_exact"],wanted["raw_exact"]))
                if have==want:
                    stats["finite_exact"]+=1
                else:
                    assert k[0].split(":")[-1] in TOLERATED
                    assert abs(have-want)<=Fraction(1,10**12)*(1+abs(want))
                    stats["finite_tolerance"]+=1
            else:
                assert actual["raw_exact"] is wanted["raw_exact"] is None
            if k[0] in sources:
                assert cash_report_clock_vector(actual)==cash_report_clock_vector(wanted), (
                    "CASH_FLOW_FROZEN_REPORT_CLOCK_MISMATCH",k)
                cash["sample_cases"]+=1
                cash["report_clock_vector_matches"]+=1
                cash[actual["state"]]+=1
        reader.release_cache()
    assert seen==set(expected) and len(seen)==2916 and cash["sample_cases"]==len(sources)*18
    assert cash["FINITE"]>0 and cash["actual_modeled_cash_leaves"]>0
    native=proof["independent_month_reports"][month]
    assert stats["finite_exact"]==native["finite_exact_matches"]
    assert stats["finite_tolerance"]==native["finite_tolerance_matches"] and native["difference_count"]==0
    return {"period":month,"decision_at":decisions,"oracle":ref,"samples_read_back":len(seen),
            "sample_states":dict(compared_states),"check_counts":dict(stats),"cash_flow_cases":dict(cash),
            "cash_flow_fields_used":{".".join(k):n for k,n in used_fields.items()},
            "published_buckets_read":len(sample_buckets),"published_parquet_members_read":open_files,
            "numeric_differences":0,"clock_differences":0,"actual_publication_times_unknown":True}


def main():
    final_path=HOME/"FINAL_VERIFICATION.json"
    final=a.read(final_path)
    assert final["this_attempt_released_shared_lock"] and final["keys"]==765450
    proof=a.read(a.checked(final["production_verification"]))
    staged=a.read(a.checked(proof["staged"]))
    policy_ref,policy,factory=r.frozen.context()
    _,_,_,plans,_,_=factory(policy,r.PERIODS,execution=True)
    assert policy_ref==staged["policy"]
    sources=cash_sources(plans)
    checker=r.frozen.check_fiscal
    assert Path(checker.__file__).resolve()==a.checked(staged["independent_adapter"])
    code,partition,schema,_=checker.comparator(policy)
    assert Path(code.co_filename)==a.checked(staged["comparator"])
    import pyarrow as pa
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    months={p:verify_month(p,staged,proof,sources,partition,schema) for p in r.PERIODS}
    assert sum(m["samples_read_back"] for m in months.values())==5832
    assert sum(m["cash_flow_cases"]["sample_cases"] for m in months.values())==828
    path=HOME/"CASHFLOW_AND_CLOCKS.json"
    a.save(path,{"status":"PASS_READONLY_5832_VALUES_CASHFLOW_AND_MODELED_CLOCKS",
        "at":a.now(),"scope":r.SCOPE,"terminal":a.pin(final_path),"verifier":a.pin(Path(__file__).resolve()),
        "frozen_policy":policy_ref,"original_comparator":staged["comparator"],"frozen_cash_field_sources":sources,
        "months":months,"original_all_structure_clocks_passed":True,"actual_publication_verified":False,
        "all_keys_independent_arithmetic":False,"factor_computation_started":False,"shared_lock_acquired":False,
        "official_written":False})
    print(json.dumps(a.pin(path),ensure_ascii=False))


if __name__=="__main__":
    main()
