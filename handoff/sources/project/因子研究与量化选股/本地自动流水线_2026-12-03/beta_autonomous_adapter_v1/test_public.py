"""Public, oracle-driven equivalence checks. No real price or factor payload."""
from copy import deepcopy
from datetime import date,datetime,timedelta,timezone
from decimal import Decimal,localcontext
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

import numpy as np
import pyarrow as pa

from beta import (HERE,math_modules,input_row,market_result,beta_point,diff_beta,diff_tail,when)
from common import doc,pin,load
from worker import commit


def main():
    scope=doc(pin(HERE/"scope.json"))
    N,C=math_modules(scope)
    unit=load(scope["public_code"]["v16_endpoint"],"_beta_current_v16_public")
    D=list(map(date.fromisoformat,("2020-12-28","2020-12-29","2020-12-30","2020-12-31",
                               "2021-01-04","2021-01-05","2021-01-06","2021-02-01")))
    T=[datetime(d.year,d.month,d.day,21,tzinfo=timezone.utc)for d in D]
    pos={d:i for i,d in enumerate(D)}
    gate=dict(zip(D[:-1],T[1:],strict=True))
    p=[10.,11.,12.,13.,14.,15.,16.]
    dates=D[:7];ns=np.asarray(T[1:],dtype="datetime64[ns]").astype("int64")
    source=pa.table(dict(permaticker=[44]*7,date=pa.array(dates,pa.date32()),closeadj=p,
        closeunadj=pa.nulls(7,pa.float64()),field_issue_mask=pa.array([0,0,0,0,0,0,0],pa.uint16()),
        source_row_id=list(range(7)),available_at=pa.array(T[1:],pa.timestamp("ns",tz="UTC")),
        typed_bucket_physical_ordinal=list(range(7))))
    d,m,_=unit.derive(source,np.asarray(D,dtype="datetime64[D]").astype("int64"),np.asarray(T,dtype="datetime64[ns]").astype("int64"),ns[-1])
    def carried(j,i,daily=True):
        return dict(native=44,day=D[j],month=D[j].isoformat()[:7],closeadj=p[j],issue_mask=0,
            model_at=gate[D[j]],carrier_ordinal=j,prior_day=D[i] if i is not None else None,
            prior_closeadj=p[i] if i is not None else None,prior_issue_mask=0 if i is not None else None,
            prior_model_at=gate[D[i]] if i is not None else None,prior_carrier_ordinal=i,
            adjacent_XNAS_sessions=True,adjacent_observed_calendar_months=True,actual_available_at=None,actual_published_at=None)
    checks=[]
    for idx in range(7):
        got=input_row(carried(idx,idx-1 if idx else None),44,T[-1],pos,gate,daily=True)
        src=d.slice(idx,1).to_pylist()[0]
        assert all(got[k]==src[k] for k in ("price_index_return","return_status","field_issue_mask","assumed_available_at"))
        checks.append("frozen_V16_daily_bit_equivalence_"+str(idx))
    z=input_row(carried(6,3),44,T[-1],pos,gate,daily=False)
    old=m.slice(1,1).to_pylist()[0]
    assert all(z[k]==old[k] for k in ("monthly_price_index_return_last_observed","monthly_return_status",
                                      "endpoint_field_issue_mask","assumed_available_at"))
    checks.append("frozen_V16_actual_last_month_at_seam")
    wrong=carried(6,5)
    wrong["model_at"]=None
    assert input_row(wrong,44,T[-1],pos,gate,daily=True)["return_status"]==99
    checks.append("unknown_clock_not_known_exclusion")
    p0=carried(5,3)
    p0["adjacent_XNAS_sessions"]=False
    assert input_row(p0,44,T[-1],pos,gate,daily=True)["return_status"]==2
    checks.append("true_nonconsecutive_actual_observation")
    values=[-.8,-.4,-.4]+[.125]*38
    market=[dict(price_index_return=v,return_status=0,field_issue_mask=0,assumed_available_at=T[-1],
                 v16_bucket=44,v16_file_ordinal=i) for i,v in enumerate(values)]
    obs=market_result(N,C,market,T[-1]);expected=market_result(N,C,market,T[-1],reference=True)
    assert not diff_tail(expected,obs)
    with localcontext() as ctx:
        ctx.prec=95
        assert abs(Decimal(obs["value"])-Decimal(2).ln()/3)<Decimal("1e-90")
    assert obs["n"]==3
    checks += ["inclusive_tie_and_known_literal_log_mean","independent_C_certified_market_agreement"]
    x=dict(market[0],return_status=99,price_index_return=None)
    assert market_result(N,C,[*market,x],T[-1])["status"]=="HELD_REFERENCE_MONTH"
    checks.append("unknown_market_member_holds")
    months=[f"{2010+i//12:04}-{1+i%12:02}" for i in range(132)]
    tails={};clocks={};rows=[]
    for i,month in enumerate(months):
        x=((-1)**i)*(1+i%4)/64
        clocks[month]=T[-1]+timedelta(days=i)
        tails[month]=dict(value=x,status="FINITE_OWNED_TEST")
        rows.append(dict(month=month,monthly_price_index_return_last_observed=2*x+1/8,monthly_return_status=0,
             endpoint_field_issue_mask=0,assumed_available_at=clocks[month],v16_bucket=44,v16_file_ordinal=i))
    for i in range(11,60):
        rows[i].update(monthly_return_status=2,monthly_price_index_return_last_observed=None)
    key=(months[130],44,clocks[months[130]])
    got=beta_point(N,C,rows,tails,clocks,key)
    exp=beta_point(N,C,rows,tails,clocks,key,reference=True)
    assert got["pairs"]==71 and got["window_observed_rows"]==120 and not diff_beta(exp,got)
    checks += ["last_120_observation_positions_before_pair_filter","future_row_does_not_enter_earlier_cut"]
    rows[59].update(monthly_return_status=0,monthly_price_index_return_last_observed=2*tails[months[59]]["value"]+1/8)
    got=beta_point(N,C,rows,tails,clocks,key)
    exp=beta_point(N,C,rows,tails,clocks,key,reference=True)
    assert not diff_beta(exp,got) and got["pairs"]==72 and got["exact_beta"]=="2" and got["intercept"]==.125
    checks += ["72_pairs_minimum_exact_slope_2_intercept_one_eighth","C_independent_fraction_match"]
    gap=beta_point(N,C,[r for r in rows if r["month"]!=key[0]],tails,clocks,key)
    assert gap["value"] is None and gap["status"]=="HELD_NO_OBSERVED_TARGET_MONTH_IN_CARRIER"
    checks.append("target_absence_keeps_key_unknown")
    altered=deepcopy(tails)
    altered[key[0]]=dict(value=None,status="HELD_REFERENCE_MONTH")
    assert beta_point(N,C,rows,altered,clocks,key)["status"]=="HELD_REQUIRED_OBSERVED_WINDOW_INPUT"
    checks.append("no_drop_held_pair_to_force_numeric")
    with TemporaryDirectory(dir=HERE) as folder:
        root=Path(folder)/"work"
        commit(root,"ARTIFICIAL_ONLY_v1","values.json",got,{"source_reads":0})
        before=pin(root/"manifest.json")
        commit(root,"ARTIFICIAL_ONLY_v1","values.json",got,{"source_reads":0})
        assert pin(root/"manifest.json")==before
        try:
            commit(root,"ARTIFICIAL_DRIFT","values.json",got,{})
        except ValueError:
            pass
        else:
            raise AssertionError("different identity accepted as same commit")
    checks.append("idempotent_owned_payload_and_identity_drift_rejection")
    assert not (HERE/"future_outputs_v1").exists() and not (HERE/"isolated_scheduler_state_v1").exists()
    print(json.dumps(dict(status="PASS_ARTIFICIAL_FROZEN_MATH_AND_SCHEDULER_COMPONENTS",checks=checks,
                          market_examples=2,Beta_literal_cases=4,paid_payload_opens=0,real_numeric_calls=0),ensure_ascii=False))


if __name__=="__main__":
    main()
