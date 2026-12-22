"""Independent arithmetic expectations on public literal input, using the same monthly adapter."""
from copy import deepcopy
from decimal import Decimal
import json
from pathlib import Path
import sys

from history_adapter import D83, MEAN, RD, engines, run_month
from common import save

HERE = Path(__file__).resolve().parent


def test():
    calculate,math,service,legacy=engines()
    sys.path.insert(0,str(D83))
    try:
        from test_history2 import fixture,scope,SIDS
    finally:
        sys.path.pop(0)
    from common import doc
    pilot=doc(legacy["prepared_readset"])
    anchor=scope()["anchors"]["202105"]
    task=dict(period="202105",target_node=anchor["target_node"],ranks=anchor["ranks"],
              candidate_rd_cohorts=anchor["candidate_rd_cohorts"],target_count=2,
              output_ids=anchor["output_ids"],clock=anchor["signal"],
              delayed=anchor["delayed_node"]["date_key"],observation="2021-05-31")
    def compute(provider,query=task):
        return run_month(query,provider,calculate,math, service.HistoryProvider)
    p=fixture(pilot,service)
    rows,evidence=compute(p)
    by={(z["source_id"],z["security_id"]):z for z in rows}
    literal=[]
    # Year-over-year USD gross growth factors are 3, 2 and 1.1. The two requested
    # stocks rank 2 and 3, with unchanged ordering in each of five snapshots.
    for sid,wanted in [(SIDS[0],Decimal(2)),(SIDS[2],Decimal(3))]:
        row=by[MEAN,sid]
        assert row["raw_value"]==wanted and row["diagnostic"]["ranks"]==[int(wanted)]*5
        literal.append(dict(source=MEAN,security=sid,observed=str(row["raw_value"]),expected=str(wanted)))
    # Target 101 ranks in the top intensity group. Its response is log(2) in
    # every annual predictor pair, giving zero centered covariance and OLS slope.
    top=by[RD,SIDS[0]]
    bottom=by[RD,SIDS[2]]
    assert top["value_status"]=="FINITE" and abs(top["raw_value"])<Decimal("1e-60")
    assert bottom["value_status"]=="SOURCE_NULL" and bottom["reason"]=="NOT_TOP_ANNUAL_COHORT_TERCILE"
    literal.extend([dict(source=RD,security=SIDS[0],expected="0 (abs tolerance 1e-60)",observed=str(top["raw_value"])),
                    dict(source=RD,security=SIDS[2],expected="NOT_TOP_ANNUAL_COHORT_TERCILE",observed=bottom["reason"])])
    assert all(z["origin"]=="ARTIFICIAL" and z["actual_published_at"] is z["actual_available_at"] is None for z in rows)
    bad_peer=fixture(pilot,service,unknown_eligible=True)
    bad,_=compute(bad_peer)
    assert all(z["value_status"]=="HELD" and z["reason"]=="HELD_UNKNOWN_RANK_DISTRIBUTION"
               for z in bad if z["source_id"]==MEAN)
    assert all(z["reference_eligible"]==3 for z in evidence["202105:"+MEAN].values())
    def rejected(query,provider,why):
        try:
            compute(provider,query)
        except ValueError as e:
            assert str(e)==why
        else:
            raise AssertionError(why)
    q=deepcopy(task)
    q["ranks"][0]["lag"]=q["ranks"][0]["rank"]
    rejected(q,p,"EXACT_FIVE_OWN_DATE_RANK_LAG_LINKS")
    q=deepcopy(task)
    q["clock"]="2021-06-01T21:00:02+00:00"
    rejected(q,p,"NEXT_CLOSE_PLUS_ONE_OUTPUT_AND_OWN_MODEL_ASOF_SEPARATE")
    q=deepcopy(task)
    q["output_ids"]=[SIDS[0],SIDS[0]]
    rejected(q,p,"EXACT_UNIQUE_TARGET_SCOPE")
    return dict(literal_assertions=literal, artificial_output_keys=len(rows),
      verified=["UNKNOWN_ELIGIBLE_FIELD_HELD","OWN_REFERENCE_POOL_HAS_ALL_THREE_MEMBERS",
      "WRONG_LAG_REJECTED","WRONG_CLOCK_REJECTED","DUPLICATE_TARGET_REJECTED","ARTIFICIAL_ORIGIN_AND_ACTUAL_NULL"],
      prepared_financial_reads=0,effects=False)


if __name__=="__main__":
    result=save(HERE/"HISTORY2_ARTIFICIAL.json",test())
    print(json.dumps(result,ensure_ascii=False))
