"""Versioned state classification. Policy proposals are NOT execution authorization."""
from dataclasses import dataclass
import math
DAILY={0:'VALID',1:'FIRST_OBSERVATION_OR_NO_PREVIOUS_CLASS_ROW',2:'NOT_CONSECUTIVE_XNAS_SESSION',3:'CURRENT_CLOSEADJ_QUALITY',4:'PREVIOUS_CLOSEADJ_QUALITY',5:'ASSUMED_CLOCK_NOT_READY',6:'INVALID_PRICEINDEX_ENDPOINT',7:'NON_XNAS_DATE'}
MONTHLY={0:'VALID',1:'NO_PREVIOUS_OBSERVED_CLASS_MONTH',2:'CALENDAR_MONTH_GAP',3:'CURRENT_ENDPOINT_QUALITY',4:'PREVIOUS_ENDPOINT_QUALITY',5:'ENDPOINT_TIME_NOT_READY',6:'INVALID_ENDPOINT'}
STRICT='V16_UNKNOWN_NOT_SOURCE_NULL_v1'
FINITE_PROPOSAL='NATIVE_FINITE_VALID_REFERENCE_PROPOSED_v2'
@dataclass(frozen=True)
class Classified:
    state: str
    reason: str
    value: float|None

def classify(value,code,clock,decision,kind,policy=STRICT,*,quality_mask=0):
    codes=DAILY if kind=='daily' else MONTHLY
    if policy not in (STRICT,FINITE_PROPOSAL): raise ValueError('UNREGISTERED_STATE_POLICY')
    if type(code) is not int or code not in codes: return Classified('HELD','UNKNOWN_STATUS_CODE',None)
    if clock is None or clock.tzinfo is None: return Classified('HELD','CLOCK_UNKNOWN',None)
    if clock>decision: return Classified('HELD','CLOCK_AFTER_DECISION',None)
    if type(quality_mask) is not int or quality_mask<0: return Classified('HELD','MASK_UNKNOWN',None)
    if code==0:
        if value is None or isinstance(value,bool) or not math.isfinite(value): return Classified('HELD','VALID_CODE_VALUE_CONTRADICTION',None)
        if quality_mask&800: return Classified('HELD','VALID_CODE_CLOSEADJ_MASK_CONTRADICTION',None)
        return Classified('VALID','VALID',float(value))
    if value is not None: return Classified('HELD','REJECTED_CODE_VALUE_CONTRADICTION',None)
    # Source NULL is never inferred from derived NULL. Finite-reference version is
    # a separately adoptable native domain; every exclusion is retained in census.
    state='EXCLUDED_NATIVE_DOMAIN' if policy==FINITE_PROPOSAL else 'HELD'
    return Classified(state,codes[code],None)

def policy_document():
    return {'active_default':STRICT,'policies':{
      STRICT:{'status':'CONSERVATIVE_ADAPTER_ONLY_NOT_SOURCE_EQUIVALENCE','nonzero':'HELD','source_null_inferred':False},
      FINITE_PROPOSAL:{'status':'PROPOSAL_WAIT_CONTROLLER_ADOPTION','nonzero_known_consistent':'EXCLUDED_NATIVE_DOMAIN','unknown_or_contradiction':'HELD','source_null_inferred':False,
      'market':'All namespace rows counted first; only code0 finite quality/clock-consistent rows enter native mathematical distribution. All excluded counts and typed locators retained.',
      'target':'Last120 observed rows first. Registered native-domain excluded pairs retained as rows then excluded from pair arithmetic, never relabeled SOURCE_NULL; plugin parity unproven.'}},
      'daily_codes':DAILY,'monthly_codes':MONTHLY,'mask':'Only closeadj bits800 apply to return; unrelated nominal bits do not invalidate returns.'}
