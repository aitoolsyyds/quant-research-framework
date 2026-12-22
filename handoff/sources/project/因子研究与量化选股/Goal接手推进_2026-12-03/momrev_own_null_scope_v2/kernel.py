"""Frozen C47 good-index expression, original clock branch, own-NULL short circuit."""
from pathlib import Path
from datetime import datetime
import ast,json,hashlib,math
H=Path(__file__).resolve().parent
LAGS=tuple(range(1,7))+tuple(range(13,38))
def at(s):
 try:d=datetime.fromisoformat(s)if type(s)is str else s
 except (ValueError,TypeError):return None
 return d if isinstance(d,datetime)and d.utcoffset()is not None else None

def frozen_good():
 ref=json.loads((H/'SOURCE_EVIDENCE.json').read_text())['loader'];p=Path(ref['path']);b=p.read_bytes();assert len(b)==ref['bytes']and hashlib.sha256(b).hexdigest()==ref['sha256']
 fn,=[n for n in ast.parse(b).body if isinstance(n,ast.FunctionDef)and n.name=='monthly']
 node,=[n for n in ast.walk(fn)if isinstance(n,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='good'for t in n.targets)]
 value_node,=[n for n in ast.walk(fn)if isinstance(n,ast.Assign)and ast.unparse(n)=="v = r['last_observed_closeadj']"]
 function=ast.FunctionDef(name='good',args=ast.arguments(posonlyargs=[],args=[ast.arg(arg='r')],kwonlyargs=[],kw_defaults=[],defaults=[]),body=[value_node,ast.Return(value=node.value)],decorator_list=[])
 env={'math':math};exec(compile(ast.fix_missing_locations(ast.Module(body=[function],type_ignores=[])),str(p)+':single_frozen_good_expression','exec'),env);return env['good']
GOOD=frozen_good()
def leaf(point):
 # C47 absent/defaultinvalid uses calendar event ready. Prefix census proof is
 # supplied separately; missing field alone never creates an absent observation.
 if point['observation']=='CONFIRMED_ABSENT':return 'KNOWN_DOMAIN_INVALID'
 if point['observation']!='OBSERVED':return 'UNKNOWN_CENSUS'
 r=dict(point['row'])
 if r.get('closeadj_nonfinite_wire')is not None:r['last_observed_closeadj']=float(r['closeadj_nonfinite_wire'])
 try:good=GOOD(r)
 except (TypeError,ValueError,KeyError):return 'UNKNOWN_SCHEMA'
 if not good:return 'KNOWN_DOMAIN_INVALID'
 value=at(r.get('assumed_available_at'));ready=at(point['event_ready_at'])
 return 'VALID'if value is not None and ready is not None and value==ready else 'UNKNOWN_CLOCK'
def produce(b):
 assert b['complete_prefix_proven']is True
 states=[leaf(p)for p in b['points']];assert len(states)==31
 for j,s in enumerate(states):
  if s=='KNOWN_DOMAIN_INVALID':return dict(state_candidate='SOURCE_NULL',reason='OWN_REQUIRED_STRICT_INDEX_KNOWN_INVALID',witness_lag=LAGS[j],endpoint_states=states)
 if any(s!='VALID'for s in states):return dict(state_candidate='HELD',reason='OWN_REQUIRED_STRICT_INDEX_EVIDENCE_UNKNOWN',witness_lag=None,endpoint_states=states)
 return dict(state_candidate='PENDING_REFERENCE_AND_NUMERICAL_BRANCH',reason='COMPLETE_OWN_STRICT_INDEX_CHAIN_NOT_FINAL_FACTOR',witness_lag=None,endpoint_states=states)
