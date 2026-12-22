"""Price-endpoint adapter for frozen V16 operands and accepted native V2 math."""
from bisect import bisect_right
from collections import Counter
from datetime import datetime
from decimal import Decimal,localcontext
from fractions import Fraction
from hashlib import sha256
import json
import math
from pathlib import Path
import sys

HERE=Path(__file__).resolve().parent
sys.path.append(str(HERE.parent/"other39_cross26"))
from common import load,pin
from plan import SOURCE,SOURCE_VERSION,VERSION


def need(ok,why):
    if not ok:
        raise ValueError(why)


def when(v):
    if isinstance(v,str):
        v=datetime.fromisoformat(v)
    need(isinstance(v,datetime) and v.utcoffset() is not None,"aware modeled clock required")
    return v


def math_modules(scope):
    r=scope["public_code"]
    # The native module imports these two frozen children. Verify pins before import.
    need(pin(r["domain"]["path"])==r["domain"] and pin(r["tail_kernel"]["path"])==r["tail_kernel"],
         "shared numerical code identity")
    native=load(r["native"],"_beta_adapter_native")
    ind=load(r["independent"],"_beta_adapter_compare")
    need(native.VERSION==VERSION,"native project version")
    return native,ind


def adjacent(day,prior,session_pos,daily):
    if daily:
        a,b=session_pos.get(day),session_pos.get(prior)
        return a is not None and b is not None and a==b+1
    return day.year*12+day.month==prior.year*12+prior.month+1


def classify_endpoints(row,ref_clock,session_pos,next_model,daily):
    """Native V16 precedence on proven endpoints. Unknown supplied roles remain unknown."""
    day=row["day"];previous=row["prior_day"]
    prior_ordinal=row["prior_carrier_ordinal"]
    at=row["model_at"];prior_at=row["prior_model_at"]
    if day is None or day not in session_pos:
        return None,99
    early_prior=(previous is None)
    if early_prior:
        need(prior_ordinal is None and prior_at is None,"contradictory absent predecessor")
        return None,1
    need(prior_ordinal is not None and previous<day,"missing or future predecessor")
    is_contiguous=adjacent(day,previous,session_pos,daily)
    recorded=row["adjacent_XNAS_sessions" if daily else "adjacent_observed_calendar_months"]
    need(type(recorded)is bool and recorded==is_contiguous,"prepared adjacency differs from calendar")
    if not is_contiguous:
        return None,2
    current_mask=row["issue_mask"];previous_mask=row["prior_issue_mask"]
    if (type(current_mask)is not int or type(previous_mask)is not int or
        not 0<=current_mask<=65535 or not 0<=previous_mask<=65535):
        return None,99
    if current_mask&800:
        return None,3
    if previous_mask&800:
        return None,4
    if at is None or prior_at is None or day not in next_model or previous not in next_model:
        return None,99
    a,b=when(at),when(prior_at)
    if a!=next_model[day] or b!=next_model[previous]:
        return None,99
    if max(a,b)>ref_clock:
        return None,5
    current_price=row["closeadj"];prior_price=row["prior_closeadj"]
    if any(type(x) not in (float,int) or not math.isfinite(x) or x<=0 for x in (current_price,prior_price)):
        return None,6
    value=float(current_price)/float(prior_price)-1.0
    return (value,0) if math.isfinite(value) else (None,99)


def input_row(row,bucket,ref_clock,session_pos,next_model,*,daily):
    need(row["actual_available_at"] is row["actual_published_at"] is None,"no invented actual timestamps")
    raw,status=classify_endpoints(row,ref_clock,session_pos,next_model,daily)
    z=dict(assumed_available_at=row["model_at"],v16_bucket=bucket,v16_file_ordinal=row["carrier_ordinal"])
    if daily:
        z.update(price_index_return=raw,return_status=status,field_issue_mask=row["issue_mask"])
    else:
        z.update(month=row["month"],monthly_price_index_return_last_observed=raw,
                 monthly_return_status=status,endpoint_field_issue_mask=row["issue_mask"],
                 locator_lane="NEW_OWNED_OBSERVED_MONTH",prior_locator=row["prior_carrier_ordinal"])
    return z


def market_result(native,ind,observations,clock,*,reference=False):
    need(clock.utcoffset() is not None,"market reference clock")
    if not reference:
        return native.tail_stream(observations,clock,accepted_v16_rules=True)
    counts=Counter()
    valid=[]
    for r in observations:
        state,reason=ind.classify(r["price_index_return"],r["return_status"],r["field_issue_mask"],
                                  r["assumed_available_at"],clock)
        counts[state+":"+reason]+=1
        if state=="VALID":
            valid.append(r["price_index_return"])
    held=sum(v for k,v in counts.items() if k.startswith("HELD:"))
    if held:
        out=dict(value=None,status="HELD_REFERENCE_MONTH")
    else:
        out=ind.certified_tail(valid,120)
        if out["value"] is not None and not out.get("binary64_certified"):
            out=ind.certified_tail(valid,160)
        need(out["value"] is None or out.get("binary64_certified"),"independent binary64 tail certification")
    return dict(out,held_rows=held,valid_rows=len(valid),population_rows=sum(counts.values()),
                reason_counts=dict(counts),actual_available_at=None,actual_published_at=None)


def diff_tail(expected,actual):
    fields=("status","population_rows","valid_rows","held_rows","reason_counts","actual_available_at","actual_published_at")
    mismatch=[f for f in fields if actual.get(f)!=expected.get(f)]
    if expected["value"] is None:
        return mismatch+(["value"] if actual["value"] is not None else [])
    if actual["value"] is None:
        return mismatch+["value"]
    with localcontext() as c:
        c.prec=180
        e=Decimal(str(expected["value"]));a=Decimal(str(actual["value"]))
        if abs(a-e)>Decimal("1e-70")*(1+abs(e)) or float(a)!=expected.get("certified_binary64",float(e)):
            mismatch.append("value")
    return mismatch+[k for k in ("cutoff","n") if actual.get(k)!=expected.get(k)]


def exact_window(history,month):
    labels=[r["month"] for r in history]
    need(labels==sorted(set(labels)),"one native ordered actually observed months")
    return history[max(0,bisect_right(labels,month)-120):bisect_right(labels,month)]


def beta_point(native,ind,history,tails,clocks,key,*,reference=False):
    month,native_id,score=key
    window=exact_window(history,month)
    lineage=[(r["month"],r.get("locator_lane"),r["v16_bucket"],r["v16_file_ordinal"],r.get("prior_locator")) for r in window]
    base=dict(month=month,permaticker=native_id,decision_at=score.isoformat(),source_id=SOURCE,
        source_version=SOURCE_VERSION,definition_version=VERSION,unit="PRICE_INDEX_RETURN_PER_TAIL_EXPOSURE",
        actual_available_at=None,actual_published_at=None,window_original_positions_sha256=sha256(
            json.dumps(lineage,separators=(",",":")).encode()).hexdigest())
    if not window or window[-1]["month"]!=month:
        return dict(base,status="HELD_NO_OBSERVED_TARGET_MONTH_IN_CARRIER",value=None,pairs=None,
                    window_observed_rows=len(window),latest_required_assumed_at=None)
    needed={r["month"] for r in window}
    need(needed<=clocks.keys() and needed<=tails.keys() and all(clocks[m]<=score for m in needed),
         "complete shared completed reference prefix")
    if reference:
        pairs=[]
        for r in window:
            m=r["month"];a=tails[m]
            ys,_=ind.classify(r["monthly_price_index_return_last_observed"],r["monthly_return_status"],
                  r["endpoint_field_issue_mask"],r["assumed_available_at"],clocks[m],daily=False)
            xs="VALID" if a["status"].startswith("FINITE_") else "KNOWN_EXCLUDED" if (
                a["status"]=="NATIVE_EMPTY_AFTER_QUALITY_FILTER") else "HELD"
            x=float(a["value"]) if xs=="VALID" else None
            if x is not None and not math.isfinite(x):
                xs="HELD"
            pairs.append(dict(xs=xs,ys=ys,x=x,y=r["monthly_price_index_return_last_observed"] if ys=="VALID" else None))
        q=ind.beta(pairs)
        z=dict(q,window_observed_rows=q["observed"],latest_required_assumed_at=max(clocks[m] for m in needed).isoformat())
        if q["value"] is not None:
            z.update(exact_beta=str(q["exact"]),intercept=float(q["intercept"]))
    else:
        z=native.beta_window(window,tails,clocks,accepted_v16_rules=True)
        # Ordered exact input lineage and retention of counts replace repeating all 120 diagnostics.
        z={k:v for k,v in z.items() if k not in ("window_details","held_rows")}
    return dict(base,**z)


def diff_beta(expected,actual):
    fields=("month","permaticker","decision_at","definition_version","unit","status","value","pairs",
            "window_observed_rows","latest_required_assumed_at","actual_published_at","actual_available_at",
            "window_original_positions_sha256")
    d=[f for f in fields if actual.get(f)!=expected.get(f)]
    if expected["value"] is not None:
        d += ["exact_beta"] if Fraction(expected["exact_beta"])!=Fraction(actual["exact_beta"]) else []
        d += ["intercept"] if expected["intercept"]!=actual["intercept"] else []
    return d
