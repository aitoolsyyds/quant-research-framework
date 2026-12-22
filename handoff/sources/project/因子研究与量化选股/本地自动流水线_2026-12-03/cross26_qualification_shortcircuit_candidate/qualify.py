"""Evidence for a necessary HELD status, without constructing a result row."""
from dataclasses import dataclass
from datetime import datetime

# One first unconditional rank call per effective C47 source, and offset from output.
WITNESSES = {
    "001": ("001_R_argmax5_powered_condition", 0),
    "002": ("R(logV_delta2)_exact_ratio", -5),
    "003": ("R(open)", -9), "004": ("R(low)", -8),
    "008": ("008_R_delta_Osum5_Rsum5_10", 0), "010": ("R(conditional_deltaC4)", 0),
    "013": ("R(Cov(R(C),R(V),5))", 0), "014": ("014_R_delta_r3", 0),
    "015": ("R(Corr(R(H),R(V),3))_exact_rho2", -2), "016": ("R(Cov(R(H),R(V),5))", 0),
    "018": ("018_exact_root_rank", 0), "019": ("019_R_1plusSum_r250", 0),
    "020": ("R(O-Lag(high,1))", 0), "022": ("R(SD(C,20))_exact_variance", 0),
    "029": ("029_log_L1_rank_identity_safe", -4), "030": ("R(signsum3)", 0),
    "033": ("033_exact_ratio_rank", 0), "034": ("034_outer_R", 0),
    "037": ("037_first_history_only", 0), "038": ("R(T_rank(C,10))", 0),
    "040": ("R(SD(H,10))_exact_variance_order", 0), "044": ("R(volume)", -4),
    "045": ("R(mean(delayC5,20))", 0), "052": ("052_R_mean_older220_r", 0),
    "055": ("R(stochastic12)", -5), "060": ("R(imbalanceV)", 0),
}
LOCAL_QUOTE_FIELDS = {
    "014": ("open", "volume"), "019": ("close",), "022": ("high", "volume"),
    "029": ("close",), "030": ("volume",), "040": ("high", "volume"),
    "044": ("high",), "045": ("close", "volume"), "052": ("low", "volume"),
}


@dataclass(frozen=True)
class OwnPool:
    period: str
    model_at: str
    locator: str
    complete_partition: bool
    unknown_count: int


def qualify(source_id, endpoint, calendar, pools):
    if not source_id.startswith("FORMULAIC101:"):
        return None
    witness = WITNESSES.get(source_id.split(":", 1)[1])
    if witness is None or type(endpoint) is not int or not 0 <= endpoint < len(calendar):
        return None
    label, offset = witness
    index = endpoint + offset
    if index < 0:
        return None
    session = calendar[index]
    pool = pools.get(session["period_id"])
    if pool is None or pool.complete_partition is not True or not pool.locator:
        return None
    if type(pool.unknown_count) is not int or pool.unknown_count < 1 or pool.period != session["period_id"]:
        return None
    try:
        model_at = datetime.fromisoformat(pool.model_at)
        own_close = datetime.fromisoformat(session["close_at"])
    except (ValueError, TypeError):
        return None
    if model_at.utcoffset() is None or own_close.utcoffset() is None or model_at > own_close:
        return None
    return dict(source_id=source_id, endpoint=calendar[endpoint]["period_id"],
        guaranteed_state_if_calculated="HELD", required_rank=label, rank_date=pool.period,
        rank_index=index, qualification_model_at=pool.model_at, qualification_evidence=pool.locator,
        unknown_candidates=pool.unknown_count,
        required_reason_subset=[f"INCOMPLETE_OR_UNRESOLVED_REFERENCE_POOL:{index}"],
        full_result_row=False)
