"""Exact registered roles and snapshot guards, before any quote packet decode."""
from pathlib import Path
from datetime import datetime
import json,hashlib,sys,importlib.util,math
from dataclasses import asdict
H=Path(__file__).resolve().parent;R=H.parents[2];C=json.loads((H/'contract.json').read_text());F=C['functions'];UNIT_VERSION='G2_SPLIT_ADJUSTED_OHLCV_FIXED_SNAPSHOT_v1';PRICE_ROLES={'inHigh':'high','inLow':'low','inOpen':'open','inClose':'close','inVolume':'volume'}
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def check_request(sid,roles,purpose='stage6_numeric_validation',unit_version=UNIT_VERSION,definition_version=None,score_at=None):
 if sid not in F:raise ValueError('UNREGISTERED_SOURCE')
 d=F[sid]
 if roles!={role:'stocks.'+field for role,field in zip(d['array_inputs'],d['fields'])}:raise ValueError('WRONG_FIELD_ROLE')
 if purpose!='stage6_numeric_validation' or unit_version!=UNIT_VERSION:raise ValueError('PURPOSE_UNIT_REJECT')
 if definition_version!=d['source_version'] or score_at!=C['score_at']:raise ValueError('VERSION_CLOCK_REJECT')
 return True

def stage5_guards():
 sd=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(sd));sp=importlib.util.spec_from_file_location('multi48_stage5',sd/'reader.py');m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);reader=m.Stage5Reader();ident=reader.guard_identity();ap={'path':str(R/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json'),'sha256':'ea8374f88fc918db0b8a2ed8e484c10b118e783f01d66fbfd597cbe9a273ce84'};assert sha(ap['path'])==ap['sha256'];out=[]
 for sid,d in F.items():
  roles={role:'stocks.'+field for role,field in zip(d['array_inputs'],d['fields'])};check_request(sid,roles,definition_version=d['source_version'],score_at=C['score_at'])
  for role,field in roles.items():
   decision=reader.read_for_use(sid,role,purpose='stage6_numeric_validation',**ident,binding={'fields':[field]},stage5_approval=ap);assert decision.allowed,(sid,role);out.append({'source_id':sid,'role':role,'field':field,'decision':asdict(decision)})
 return {'base_identity':ident,'checks':out,'before_packet_decode':True}

def status(d,rows):
 if len(rows)<d['container_bars']:return 'INSUFFICIENT_MINIMUM_HISTORY'
 if d['kind']=='FINITE_WINDOW'and len(rows)!=d['container_bars']:return 'WRONG_FINITE_CONTAINER'
 score=datetime.fromisoformat(C['score_at'])
 for r in rows:
  if not r['source_observation_present']:return 'MISSING_REQUIRED_PREFIX'if d['kind']=='STRICT_PREFIX_STATE'else'MISSING_REQUIRED_WINDOW'
  for f in d['fields']:
   value=r[f]
   if value is None or not math.isfinite(value):return 'NONFINITE_REQUIRED_'+f.upper()
   if value<0 or (f!='volume'and value==0):return 'INVALID_REQUIRED_'+f.upper()
   if r['field_issue_mask']is None or int(r['field_issue_mask'])&C['field_masks'][f]:return f.upper()+'_PURPOSE_MASK_REJECT'
  if 'high'in d['fields']and 'low'in d['fields']and r['high']<r['low']:return 'INCONSISTENT_HL'
  t=r['assumed_available_at']
  if t is None or t.tzinfo is None or t>score:return 'ASSUMED_TIME_UNAVAILABLE'
  if r['published_at']is not None or r['available_at']is not None:return 'UNEXPECTED_ACTUAL_TIME_CLAIM'
 return 'VALID'
