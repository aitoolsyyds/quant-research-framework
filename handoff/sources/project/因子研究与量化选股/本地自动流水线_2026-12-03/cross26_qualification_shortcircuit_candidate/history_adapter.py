"""Scope adapter for the original History2 engine and a supplied D87 cutoff-aware provider."""
from datetime import date, datetime, timedelta
import importlib.util
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.with_name("other39_cross26")))
from common import NUM, doc, pin
from history_plan import MEAN, RD, POLICY, role_graph

D83 = NUM / "D_History2四锚点生产接入_v83"
D87 = NUM / "D_History2条件参考与通知时点修复_v87"
SOURCES = (MEAN,RD)


def require(flag, failure):
    if not flag:
        raise ValueError(failure)


def bindings():
    legacy = doc(pin(D83/"history2_plan.json"))
    d83 = doc(pin(D83/"delivery_manifest.json"))["members"]
    d87 = doc(pin(D87/"delivery_manifest.json"))["members"]
    return legacy,d83,d87


def engines():
    """Load approved public code only. Service collect/CLI and financial reads are not invoked."""
    legacy,d83,d87 = bindings()
    for name in ("history2.py","make_plan.py","run.py"):
        require(pin(D83/name)==d83[name],"D83_ORCHESTRATION_DRIFT")
    sys.path.insert(0,str(D83))
    try:
        from history2 import calculate, history_components
        from run import load_service
        service = load_service(legacy)
    finally:
        sys.path.pop(0)
    manifest = d87.get("provider_v2.py")
    require(manifest is not None,"D87_PROVIDER_PIN_ABSENT")
    q = D87/"provider_v2.py"
    want = {k:manifest[k] for k in ("bytes","sha256")}
    require(want == {k:v for k,v in pin(q).items() if k in want},"D87_PROVIDER_DRIFT")
    spec = importlib.util.spec_from_file_location("_history_d87_cutoff",q)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    fixed = module.provider_type(service.HistoryProvider)
    service.HistoryProvider = fixed
    return calculate, history_components(legacy["code"]), service, legacy


def _aware(x):
    a = datetime.fromisoformat(x)
    require(a.utcoffset() is not None,"HISTORY_AWARE_MODEL_CLOCK")
    return a


def run_month(task, provider, calculate, math, provider_cls):
    """Call only after an owned provider is supplied. One output batch, two sources."""
    require(type(provider) is provider_cls,"EXACT_CUTOFF_AWARE_D87_PROVIDER")
    roster = provider.roster
    require(roster.origin in ("ARTIFICIAL","REAL"),"EXPLICIT_PROVIDER_ORIGIN")
    period = task["period"]
    graph = role_graph(period)
    require(task["target_node"]==graph["target_node"] and task["ranks"]==graph["ranks"],
            "EXACT_FIVE_OWN_DATE_RANK_LAG_LINKS")
    # The fixed shape permits only a small candidate subset for literal synthetic fixtures.
    cohorts=task["candidate_rd_cohorts"]
    require(len(cohorts)==len(set(cohorts)) and set(cohorts)<=set(graph["candidate_rd_cohorts"]) and
            (roster.origin=="ARTIFICIAL" or cohorts==graph["candidate_rd_cohorts"]),"DECLARED_RD_COHORT_WINDOW")
    required={graph["target_node"],*cohorts,*(k for h in graph["ranks"] for k in h.values())}
    for key in required:
        slot = roster.nodes.get(key)
        require(slot is not None,"FULL_OWN_PERIOD_REFERENCE_NODES")
        n=slot["node"]
        month=key.split(":")[1]
        needed={"revenueusd"}
        if key in cohorts:
            needed.update(("revenue","rnd"))
        require(n["key"]==key and n["policy"]==POLICY and n["date_key"][:7].replace("-","")==month and
                n["actual_available_at"] is n["actual_published_at"] is None and needed<=set(slot["fields"])
                and sum(slot["counts"].values())==len(roster.positions) and
                _aware(n["known_at_model"])<_aware(n["asof_at"]),
                "OWN_REFERENCE_QUALIFICATION_TIME_FIELD_OR_CENSUS")
    for edge in graph["ranks"]:
        rank,lag=(roster.nodes[edge[k]] for k in ("rank","lag"))
        require(_aware(lag["node"]["asof_at"])<_aware(rank["node"]["asof_at"]) and
                any(u["use"]=="HISTORICAL_RANK" and u.get("lag_node")==edge["lag"] for u in rank["uses"]),
                "LAG_MUST_BE_THE_DECLARED_EARLIER_ASOF")
    ids = task["output_ids"]
    require(len(ids)==len(set(ids))==task["target_count"] and set(ids)<=set(roster.positions),
            "EXACT_UNIQUE_TARGET_SCOPE")
    signal = _aware(task["clock"])
    day = task["delayed"]
    require(day in roster.days and signal.date()==date.fromisoformat(day),"FIXED_DELAYED_OUTPUT_DATE")
    target = roster.nodes[graph["target_node"]]["node"]
    require(_aware(target["asof_at"])+timedelta(seconds=1)==signal and task["observation"]==target["date_key"],
            "NEXT_CLOSE_PLUS_ONE_OUTPUT_AND_OWN_MODEL_ASOF_SEPARATE")
    natives = {sid for sid,col in roster.positions.items() if roster.state[roster.days[day],col]==1}
    require(roster.origin=="ARTIFICIAL" or set(ids)==natives,"EXACT_FULL_DELAYED_TARGET_MEMBERSHIP_SET")
    anchor = dict(target_node=graph["target_node"],ranks=graph["ranks"],candidate_rd_cohorts=cohorts,
        signal=task["clock"],output_ids=ids,delayed_eligible_count=len(natives),
        delayed_node=dict(date_key=day,known_at_model=task["clock"],actual_available_at=None,actual_published_at=None))
    key_fields = [dict(period_id=period,source_id=s,security_id=p,signal_available_at=task["clock"])
                  for s in SOURCES for p in ids]
    return calculate(provider,dict(anchors={period:anchor},target_keys=key_fields),math)
