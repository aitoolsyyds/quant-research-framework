"""Compile the 192-month History2 clock graph and first exact prepared readset."""
from collections import Counter
import csv
from datetime import datetime, timedelta
import gzip
import io
import json
from pathlib import Path
import sys

import numpy as np

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.with_name("other39_cross26")))
from common import CTL, NUM, doc, pin, read, save

MEAN = 'OSAP:2026.10:MeanRankRevGrowth'
RD = 'OSAP:2026.10:RDAbility'
POLICY = 'D24_C68_MONTHEND_MEMBERSHIP_FINANCIAL_ASOF_STRICT_NEXT_CLOSE'


def shift(period, months):
    index = int(period[:4])*12 + int(period[4:])-1 + months
    year, month0 = divmod(index,12)
    return f"{year:04}{month0+1:02}"


def role_graph(period):
    node = lambda p: "HISTORY:" + p
    ranks = [dict(rank=node(shift(period,-12*i)),lag=node(shift(period,-12*(i+1)))) for i in range(1,6)]
    cohorts = [node(shift(period,-i)) for i in range(12)]
    return dict(target_node=node(period),ranks=ranks,candidate_rd_cohorts=cohorts)


def build():
    axis_receipt = pin(CTL/"财报162全历史资格轴与首月事前样本中控冻结_v1.json")
    roles_receipt = pin(CTL/"D82实际供给读账与69节点元数据中控独立验收_v1.json")
    assert doc(roles_receipt)["status"] == "PASS_D82_EXACT535_INPUT_READ_LEDGER_AND69_NODE_METADATA_ONLY"
    root = doc(axis_receipt)
    months = doc(root["schedule"])["months"]
    assert [x["period"] for x in months] == [shift("201001", i) for i in range(192)]
    pilot_pin = pin(NUM/"D_历史69节点真实供给接入_v79/provider_plan.json")
    pilot = doc(pilot_pin)
    sample = {x["node"]["key"]:x for x in pilot["nodes"]}
    cal_pin = next(x for x in pilot["references"] if Path(x["path"]).name == "XNAS_alias_schedule_1971_2026.csv.gz")
    source = csv.DictReader(io.StringIO(gzip.decompress(read(cal_pin)).decode()))
    all_days = [(r["session_date"], datetime.fromisoformat(r["close"])) for r in source]
    assert len({d for d,_ in all_days}) == len(all_days) and all(a[0]<b[0] for a,b in zip(all_days,all_days[1:]))
    month_ends = {}
    for pos,(day,_) in enumerate(all_days[:-1]):
        month_ends[day[:7].replace("-","")] = pos
    historical = {}
    units = []
    count = Counter()
    def node(key,fields):
        month = key.split(":")[1]
        i = month_ends[month]
        day,close = all_days[i]; _,following = all_days[i+1]
        if key not in historical:
            historical[key] = dict(key=key,date_key=day,observation=day,policy=POLICY,
                known_at_model=close.isoformat(),asof_at=following.isoformat(),
                actual_available_at=None,actual_published_at=None,necessary_numeric_fields=[])
        hist = historical[key]
        hist["necessary_numeric_fields"] = sorted(set(hist["necessary_numeric_fields"])|set(fields))
        return hist
    for row in months:
        m = row["period"]
        graph = role_graph(m)
        required = {graph["target_node"],*graph["candidate_rd_cohorts"],
                    *(key for edge in graph["ranks"] for key in edge.values())}
        for key in required:
            roles = ("revenue","revenueusd","rnd") if key in graph["candidate_rd_cohorts"] else ("revenueusd",)
            n = node(key,roles)
            if key in sample:
                assert all(sample[key]["node"][k] == n[k] for k in n if k!="necessary_numeric_fields")
        close = datetime.fromisoformat(historical[graph["target_node"]]["asof_at"])
        assert close + timedelta(seconds=1) == datetime.fromisoformat(row["decision_at"])
        assert row["next_session_date"] == close.date().isoformat()
        assert row["source_observation_day"] == historical[graph["target_node"]]["date_key"]
        count["targets"] += row["eligible_natives"]
        units.append(dict(period=m, **graph,clock=row["decision_at"],observation=row["source_observation_day"],
                          delayed=row["next_session_date"],target_count=row["eligible_natives"],
                          unknown_outside_targets=row["unknown_outside_required_axis"],
                          planned_keys=2*row["eligible_natives"],unique_reference_nodes=len(required)))
    assert count["targets"] == 489677 and len(historical)==264
    direct = set(sample)&set(historical)
    first = units[0]
    needed = {first["target_node"],*first["candidate_rd_cohorts"],*(n for r in first["ranks"] for n in r.values())}
    assert len(needed)==18 and needed <= direct
    assert all(set(sample[k]["necessary_numeric_fields"])>=set(
        ("revenue","revenueusd","rnd") if k in first["candidate_rd_cohorts"] else ("revenueusd",)) for k in needed)
    target_bytes = read(root["axis"])
    with np.load(io.BytesIO(target_bytes),allow_pickle=False) as axes:
        assert axes["periods"].tolist() == [x["period"] for x in units]
        ids = axes["ids"]
        eligible = np.unpackbits(axes["next_session_eligible"],axis=1,bitorder="little")[:,:len(ids)]
        assert [int(x) for x in eligible.sum(axis=1)] == [x["target_count"] for x in units]
        target_ids = sorted(map(int, ids[eligible[0]==1]))
    objects = [pilot["roster"],*pilot["references"],
       *(r for v in pilot["ordered_tape_parts"].values() for r in v["tapes"].values())]
    assert len({r["path"] for r in objects}) == len(objects) == 535
    assert sum(r["bytes"] for r in objects)==39140529
    assert all(Path(r["path"]).stat().st_size==r["bytes"] for r in objects)
    first_out = dict(first,output_ids=[f"SHARADAR:{x}" for x in target_ids],
        strict_status="PUBLIC_PLAN_ONLY",source_ids=[MEAN,RD],
        provider_pilot=pilot_pin,qualification_index=pilot["D66_index"],
        qualification_index_policy="reuse exact D66 owned raster only for pinned first 18 nodes and output date",
        security_axis_scope=root["axis"],reference_nodes={k:sample[k] for k in sorted(needed)},files_once=objects,
        budget=dict(objects=535,prepared_bytes=39140529,rss_bytes=2**31,threads=2,reserve_bytes=8*2**30,
                    historical_first_month_cap_not_yet_production_validated=True),
        genuine_actual_public_time=None,financial_body_opens=0,effects=False)
    out = dict(periods=units,history_nodes=dict(sorted(historical.items())),node_reuse_keys=sorted(direct),
        calendar=cal_pin,approved_output_axis=root["axis"],approved_output_schedule=root["schedule"], receipts=[axis_receipt,roles_receipt],
        output_key_count=2*count["targets"],history_candidate_axis=21052,
        pre2010_reference_only_count=sum(k<"HISTORY:201001" for k in historical),
        new_node_status="Cover current at D65 own close and financial AsOf next close; reuse A66 month_end separate from next_session output; D66 pilot REAL constructor hard-codes 69 and needs versioned roster contract before full period.",
        historical_supply_body_reads=0,effects=False)
    save(HERE/"HISTORY2_FIRST_READSET.json",first_out)
    save(HERE/"HISTORY2_192_PERIODS.json",out)
    print(json.dumps(dict(months=len(units),historical_nodes=len(historical),d66_existing=len(direct),
              target_keys=out["output_key_count"],first_nodes=len(needed),first_keys=first["planned_keys"],
              first_prepared_count=len(objects),first_prepared_bytes=39140529)))


if __name__=="__main__":
    build()
