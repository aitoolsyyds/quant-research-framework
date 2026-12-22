"""Old identity/current-row checks, exact original C47 lower/upper count law."""
from pathlib import Path
import ast,importlib.util
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;NUM=GOAL.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';OLD=GOAL/'momvol_own_filter_source_review_v1/project_gate.py';C47=NUM/'C_REAL动态截面34接入_v47/runtime.py'
sp=importlib.util.spec_from_file_location('_old_momvol_project_gate',OLD);old=importlib.util.module_from_spec(sp);sp.loader.exec_module(old)
raw=C47.read_text();node=next(n for n in ast.walk(ast.parse(raw)) if isinstance(n,ast.FunctionDef) and n.name=='count_gate');ns={};exec(compile(ast.get_source_segment(raw,node),str(C47)+':unchanged_count_gate','exec'),ns);COUNT_GATE=ns['count_gate']
class Context:
 def __init__(self,low,upper,known,signal):self.signal=signal;self.max_clock=None;self.refs={};self.marks=[];self.count_provider=lambda p,t:(low,upper,known,{'role':'PINNED_PROJECT_MONTH_BOUND_V2'})
 def clock(self,x):
  value=old.at(x)
  if value is None:raise ValueError('TYPED_BOUND_CLOCK')
  return value
 def mark(self,x):self.marks.append(x)
def _decision(r,fact,upper_proof,upper_binding_verified):
 r['reference_membership_changed']=False;r['upper_bound']=None
 known=old.at(fact['latest_input_available_at']);cut=old.at(fact['signal_available_at']);upper=None
 if upper_binding_verified is True:
  if not isinstance(upper_proof,dict) or upper_proof.get('native')!=fact['native'] or upper_proof.get('month')!=fact['month'] or upper_proof.get('source_version')!=old.SOURCE or upper_proof.get('project_version')!=old.PROJECT:
   r['reason']='UPPER_BOUND_IDENTITY_CONFLICT';return r
  at=old.at(upper_proof.get('coverage_model_at'))
  if at is None or at>cut:r['reason']='UPPER_BOUND_CLOCK';return r
  upper=upper_proof.get('upper')
  if upper is not None and (type(upper)is not int or upper<0):r['reason']='UPPER_BOUND_TYPE';return r
  if upper is not None and fact['observed_prefix_count']>upper:r['reason']='LOWER_UPPER_CONTRADICTION';return r
  known=max(known,at);r['upper_bound']=upper
 context=Context(fact['observed_prefix_count'],upper,known,cut);answer=COUNT_GATE(context,fact['native'],fact['month']);r['latest_required_at']=context.max_clock.isoformat() if context.max_clock else known.isoformat()
 if answer is True:r.update(state_candidate='PENDING_REFERENCE',reason='OWN_PROJECT_OBS24_LOWER_PASSED_NO_QCUT_OR_FACTOR')
 elif answer is False:r.update(state_candidate='SOURCE_NULL',reason='ADOPTED_PROJECT_OBSERVED_MONTH_UPPER_LT24')
 else:r.update(state_candidate='HELD',reason='UNKNOWN_OBSERVATION_AGE_NOT_IPO')
 return r
# Reuse original classify body exactly except replacing its two incorrect terminal branches.
raw=OLD.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='classify');code=ast.get_source_segment(raw,node);oldtail="if count<24:r.update(state_candidate='SOURCE_NULL',reason='ADOPTED_PROJECT_OBSERVED_MONTH_COUNT_LT24')\n else:r.update(state_candidate='PENDING_REFERENCE',reason='OWN_PROJECT_OBS24_PASSED_NO_QCUT_OR_FACTOR')";assert code.count(oldtail)==1
code=code.replace('prefix_binding_verified=False):','prefix_binding_verified=False,upper_proof=None,upper_binding_verified=False):');code=code.replace(oldtail,"return _decision(r,fact,upper_proof,upper_binding_verified)");namespace=vars(old)|dict(_decision=_decision);exec(compile(code,str(OLD)+':count_terminal_calls_original_C47','exec'),namespace);classify=namespace['classify']
