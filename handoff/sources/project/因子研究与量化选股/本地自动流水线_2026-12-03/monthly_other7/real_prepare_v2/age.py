"""FirmAge/FirmAgeMom from a six-month as-of packet; reuse A46's adopted kernels."""
from collections import Counter
from datetime import date
from functools import lru_cache
import re

from parquet_scope import HERE, doc, frozen_module, read, require
from supply import clock, month_number

AGE="OSAP:2026.10:FirmAge"
FAM="OSAP:2026.10:FirmAgeMom"
VERSION="NATIVE_OBSERVED_AGE2_CALENDAR_ASOF_PACKET_V1"


@lru_cache(maxsize=1)
def operator():
    _,pins=doc(HERE/"age_frozen.json")
    for pin in pins["dependencies"]:
        require(read(pin["path"],1<<20)[0]==pin,"AGE_FROZEN_DEPENDENCY_DRIFT")
    return frozen_module("_mom2_age_reuse_a46",pins["adapter"])


def month_text(i):
    y,m=divmod(i,12)
    return f"{y:04d}{m+1:02d}"


def date_text(m):
    return m[:4]+"-"+m[4:]


def calculate(packet):
    require(set(packet)=={"version","origin","period","calendar_months","model_at","reference","output","facts"},
            "EXACT_AGE_PACKET_FIELDS")
    origin=packet["origin"]
    pattern=r"ARTIFICIAL:[1-9][0-9]*" if origin=="ARTIFICIAL" else r"SHARADAR:[1-9][0-9]*"
    require(origin in {"ARTIFICIAL","REAL_PREPARED"} and packet["version"]==VERSION,"EXACT_AGE_ORIGIN_VERSION")
    t=month_number(packet["period"]);period=packet["period"]
    require(packet["calendar_months"]==[month_text(t-k) for k in range(5,-1,-1)],"NATIVE_AGE_UNCOMPRESSED_CALENDAR")
    require(origin!="REAL_PREPARED" or "201001"<=period<="202512","FORMAL_192_CALENDAR_MONTHS")
    model=clock(packet["model_at"])
    require(model.date()>date.fromisoformat(date_text(period)+"-01") and
            (model.year,model.month)>(int(period[:4]),int(period[4:])),"COMPLETED_MONTH_MODEL_CLOCK")
    ref=packet["reference"];out=packet["output"]
    require(set(ref)=={"members","expected_members","known_at","complete","locator"} and
            set(out)=={"members","known_at","locator"},"DECLARED_AGE_POOL_ROLES")
    ref_ids,expected,output=ref["members"],ref["expected_members"],out["members"]
    for ids in (ref_ids,expected,output):
        require(type(ids) is list and ids and len(ids)<=10000 and len(ids)==len(set(ids)) and
                all(re.fullmatch(pattern,x) for x in ids),"AGE_NATIVE_AXIS")
    universe=set(expected)
    require(set(ref_ids)<=universe and set(output)<=universe and bool(ref["locator"]) and bool(out["locator"]),
            "AGE_NEEDS_EXACT_POOL_BINDINGS")
    out_at=clock(out["known_at"])
    require(out_at<=model,"OUTPUT_QUALIFICATION_FUTURE")
    ref_at=None if ref["known_at"] is None else clock(ref["known_at"])
    full=ref["complete"] is True and set(ref_ids)==universe and ref_at is not None and ref_at<=model
    possible_months=set(packet["calendar_months"])
    facts={}
    available={}
    for fact in packet["facts"]:
        require(set(fact)=={"native","month","state","model_at","locator","observation"},"AGE_MONTH_FACT_SCHEMA")
        key=fact["native"],fact["month"]
        require(key[0] in universe and key[1] in possible_months and key not in facts and bool(fact["locator"])
                and fact["state"] in {"OBSERVED","CONFIRMED_NO_OBSERVATION","UNKNOWN"}
                and (fact["observation"] is not None)==(fact["state"]=="OBSERVED"),"AGE_FACT_IDENTITY_STATE")
        facts[key]=fact
        if fact["model_at"] is not None:
            a=clock(fact["model_at"])
            first=date.fromisoformat(date_text(key[1])+"-01")
            require(a.date()>first,"AGE_FACT_BEFORE_OWN_MONTH")
            if a<=model and (a.year,a.month)>(first.year,first.month) and fact["state"]!="UNKNOWN":
                available[key]=(fact,a)
    k=operator()
    native=lambda s:int(s.split(":")[1])
    tested={}
    valid={}
    for key,(fact,a) in available.items():
        raw=fact["observation"]
        if raw is None:
            continue
        require(set(raw)=={"origin_date","left_censored","observed_count","nominal","nominal_ready",
                           "return_value","return_status","issue_mask","ordinal"},"AGE_OBSERVED_FACT_FIELDS")
        start=date.fromisoformat(raw["origin_date"])
        age_ready=(type(raw["observed_count"]) is int and raw["observed_count"]>0 and
                   type(raw["left_censored"]) is bool and (start==date(1997,12,31))==raw["left_censored"] and
                   start.strftime("%Y%m")<=key[1] and
                   raw["observed_count"]<=month_number(key[1])-month_number(start.strftime("%Y%m"))+1 and
                   type(raw["ordinal"]) is int and raw["ordinal"]>=0)
        if not age_ready:
            tested[key]="AGE_OBSERVATION_PREFIX_UNKNOWN_OR_CONTRADICTORY"
            continue
        row=dict(permaticker=native(key[0]),month=date_text(key[1]),assumed_available_at=a,
                 vendor_observed_month_count=raw["observed_count"],vendor_history_origin=start,
                 vendor_left_censored=raw["left_censored"],last_observed_closeunadj=raw["nominal"],
                 nominal_price_quality_ready=raw["nominal_ready"],
                 monthly_price_index_return_last_observed=raw["return_value"],
                 monthly_return_status=raw["return_status"],endpoint_field_issue_mask=raw["issue_mask"],
                 endpoint_source_row_id=raw["ordinal"],v16_locator=fact["locator"])
        mapped, issue=k.adapt(row,model)
        if issue is None:
            valid[key]=mapped
        else:
            tested[key]=issue
    period_fmt=date_text(period)
    age_inputs=[valid[key] for p in output if (key:=(p,period)) in valid]
    age_by={z["permaticker"]:z for z in k.K.standalone_age(age_inputs,list(map(native,output)),period_fmt,model)}
    endpoints_missing=any((p,period) not in available or (p,period) in tested for p in expected)
    rank_records=[available[p,period] for p in expected if (p,period) in available and (p,period) not in tested]
    fam={}
    if full and not endpoints_missing:
        cohort={p for p in expected}
        rows=[r for (p,_),r in valid.items() if p in cohort]
        fam={z["permaticker"]:z for z in k.K.fam_endpoint(rows,list(map(native,expected)),period_fmt,model,
                                                          lambda values:k.Q.source(values,5)[0])}
    result=[]
    for source in (AGE,FAM):
        for sid in output:
            key=sid,period
            detail=(age_by if source==AGE else fam).get(native(sid),{})
            refs=[]; seen=[out_at]; reason=detail.get("status"); value=detail.get("value")
            if source==AGE:
                if key in available and key not in tested:
                    fact,a=available[key]
                    seen.append(a);refs.append(fact["locator"])
                else:
                    value,reason=None,tested.get(key,"HELD_UNKNOWN_TARGET_OBSERVATION")
            elif not full or endpoints_missing:
                value,reason=None,"HELD_INCOMPLETE_OR_LATE_OWN_MONTH_RANK_REFERENCE"
            else:
                seen.append(ref_at)
                seen.extend(a for _,a in rank_records)
                if detail.get("age_quintile")==1:
                    for j in range(1,6):
                        lk=sid,month_text(t-j)
                        if lk in available and lk not in tested:
                            f,a=available[lk]
                            refs.append(f["locator"]);seen.append(a)
                            raw=valid.get(lk)
                            if raw and k.K.price_age_filter(raw)=="PASS" and raw["return_state"]=="HELD":
                                value,reason=None,"HELD_REQUIRED_LAG_"+raw["return_reason"]
                        else:
                            value,reason=None,"HELD_REQUIRED_LAG_COVERAGE_OR_CLOCK"
            if reason=="SOURCE_STYLE_LEFT_BOUNDARY_EXCLUDED":
                reason="NATIVE_VENDOR_LEFT_BOUNDARY_EXCLUDED"
            status="FINITE" if value is not None else ("HELD" if (
                reason.startswith("HELD") or reason.startswith("AGE_OBSERVATION_PREFIX_UNKNOWN")) else "SOURCE_NULL")
            result.append(dict(source=source,native=sid,period=period,origin=origin,status=status,reason=reason,
                               raw=value,raw_kind="integer" if source==AGE else "float64",
                               project_version=k.K.AGE_VERSION if source==AGE else k.K.FAM_VERSION,
                               unit="OBSERVED_MONTH_COUNT" if source==AGE else "SIMPLE_PRICE_INDEX_MOMENTUM",
                               source_version="9f053398c4995651d822e90d81526d0644c6f3e5",
                               model_at=packet["model_at"],latest_input_model_at=max(seen).isoformat(),
                               actual_published_at=None,actual_available_at=None,locators=refs,
                               reference_locator=ref["locator"] if source==FAM and full else None,
                               output_qualification_locator=out["locator"],
                               age_quintile=detail.get("age_quintile") if source==FAM else None))
    return dict(rows=result,rank_reference=([f["locator"] for f,_ in rank_records] if full and
                                             not endpoints_missing else []),
                counts=dict(Counter(row["status"] for row in result)),version=VERSION)
