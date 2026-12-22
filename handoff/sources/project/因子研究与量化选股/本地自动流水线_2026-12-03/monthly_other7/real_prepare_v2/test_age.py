"""Prespecified age behavior, including independent literal momentum."""
from copy import deepcopy
from hashlib import sha256
import os
import json

from age import AGE, FAM, VERSION, calculate, month_text
from parquet_scope import HERE, doc, publish, wire


def fixture(year,mon):
    i=year*12+mon-1
    months=[month_text(i-k) for k in range(5,-1,-1)]
    ids=[f"ARTIFICIAL:{n}" for n in range(1,11)]
    def own_clock(m):
        a=month_text(int(m[:4])*12+int(m[4:]))
        return a[:4]+"-"+a[4:]+"-01T21:00:01+00:00"
    cutoff=own_clock(months[-1])
    fact=[]
    returns=[.25,0.,-.125,.5,-.25,0.]
    for n,p in enumerate(ids,1):
        for j,m in enumerate(months):
            fact.append(dict(native=p,month=m,state="OBSERVED",model_at=own_clock(m),
                             locator=f"ARTIFICIAL:{n}:{m}",observation=dict(
                                 origin_date="1997-12-31" if n==9 else "2000-01-07",
                                 left_censored=n==9, observed_count=20+n*10-(5-j),
                                 nominal=5.0,nominal_ready=True,return_value=returns[j],
                                 return_status=0,issue_mask=0,ordinal=n*100+j)))
    return dict(version=VERSION,origin="ARTIFICIAL",period=months[-1],calendar_months=months,model_at=cutoff,
                reference=dict(members=ids,expected_members=ids,known_at=cutoff,complete=True,
                               locator="ARTIFICIAL:full_rank_pool"),
                output=dict(members=[ids[0],ids[2],ids[8]],known_at=cutoff,locator="ARTIFICIAL:output"),facts=fact)


def main():
    checks=[]
    def check(name,ok):
        assert ok,name
        checks.append(name)
    def by(packet):
        return {(x["source"],x["native"]):x for x in calculate(packet)["rows"]}
    a=fixture(2010,1)
    later=fixture(2025,12)
    first=by(a)
    late=by(later)
    young="ARTIFICIAL:1"; third="ARTIFICIAL:3"; left="ARTIFICIAL:9"
    for period,result in [("201001",first),("202512",late)]:
        age=result[AGE,young];mom=result[FAM,young]
        check("ordinary_age:"+period,age["raw"]==30 and type(age["raw"]) is int and age["unit"]=="OBSERVED_MONTH_COUNT")
        check("five_month_literal:"+period,mom["raw"].hex()==float(.23046875).hex() and mom["age_quintile"]==1)
        check("non_youngest:"+period,result[FAM,third]["status"]=="SOURCE_NULL" and result[FAM,third]["age_quintile"]==2)
        check("left_censored:"+period,result[AGE,left]["raw"] is None and result[AGE,left]["reason"]=="NATIVE_VENDOR_LEFT_BOUNDARY_EXCLUDED")
        check("no_actual_published_clock:"+period,all(x["actual_published_at"] is None and x["actual_available_at"] is None for x in result.values()))
    conditional=deepcopy(a)
    conditional["output"]["members"]=[young]
    check("output_subset_does_not_shrink_age_reference",by(conditional)[FAM,young]==first[FAM,young])
    def change(p,n,m,**update):
        next(x for x in p["facts"] if x["native"]==n and x["month"]==m).update(update)
    unknown=deepcopy(a)
    change(unknown,young,a["calendar_months"][0],state="UNKNOWN",observation=None)
    check("unknown_lag_momentum_held",by(unknown)[FAM,young]["status"]=="HELD")
    missing=deepcopy(a)
    change(missing,young,a["calendar_months"][0],state="CONFIRMED_NO_OBSERVATION",observation=None)
    m=by(missing)[FAM,young]
    check("confirmed_observation_gap_preserved",m["status"]=="SOURCE_NULL" and m["age_quintile"]==1)
    unknown_ref=deepcopy(a)
    change(unknown_ref,"ARTIFICIAL:10",a["period"],state="UNKNOWN",observation=None)
    out=by(unknown_ref)
    check("nonoutput_unknown_reference_cannot_shrink",out[FAM,young]["status"]=="HELD")
    check("incomplete_reference_does_not_block_local_age",out[AGE,young]==first[AGE,young])
    late_own=deepcopy(a)
    change(late_own,young,a["period"],model_at="2010-02-02T21:00:00+00:00")
    out=by(late_own)
    check("late_current_age_observation_held",out[AGE,young]["status"]=="HELD")
    check("late_current_fam_reference_held",out[FAM,young]["status"]=="HELD")
    unknown_count=deepcopy(a)
    next(f for f in unknown_count["facts"] if f["native"]==young and f["month"]==a["period"])["observation"]["observed_count"]=9999
    check("impossible_observed_census_held",by(unknown_count)[AGE,young]["status"]=="HELD")
    _,schedule=doc(HERE.parent/"formal_schedule.json")
    ids=[x["period"] for x in schedule["periods"]]
    check("defined_complete_192_periods",ids==[f"{y:04d}{m:02d}" for y in range(2010,2026) for m in range(1,13)])
    check("age_formal_full_keys_same_target_axis",sum(x["output_eligible"] for x in schedule["periods"])*2==979354)
    result=publish(HERE/"age_synthetic_verification.json",dict(pid=os.getpid(),checks=checks,artificial_math=True,
        actual_data_opens=0,case_rows_start_and_end=12,case_sha256=sha256(wire([*first.values(),*late.values()])).hexdigest(),
        real_execution_enabled=False,formal_months=192,full_keys=979354))
    print(json.dumps(result,ensure_ascii=False))


if __name__=="__main__":
    main()
