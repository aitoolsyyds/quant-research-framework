"""Actual original Stage5 and signed7 gate under cache hash/decode tripwires."""
import sys,json,hashlib,copy
from pathlib import Path
from unittest.mock import patch
sys.dont_write_bytecode=True
import pyarrow.parquet as pq
P=Path(__file__).resolve().parent;RUN=P.parents[1];BOARD=RUN.parent
sys.path.insert(0,str(RUN/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1'))
from reader import Stage5Reader
from signed_role_delta import SignedRoleDelta
C=json.loads((P/'batch_contract.json').read_text());approval=BOARD/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json'
pin={'path':str(approval),'sha256':hashlib.sha256(approval.read_bytes()).hexdigest()}
original=Path.read_bytes;events=[];checks=[]
def trip(p,*a,**kw):
 if p.suffix=='.parquet':events.append('CACHE_HASH');raise AssertionError('payload hash before gate')
 return original(p,*a,**kw)
def decode(*a,**kw):events.append('DECODE');raise AssertionError('payload decode before gate')
with patch.object(Path,'read_bytes',trip),patch.object(pq,'read_table',decode):
 reader=Stage5Reader();signed=SignedRoleDelta(C,reader,pin);allow=signed.preflight();checks.append({'case':'real_all_roles_allow','decisions':len(allow['decisions']),'pass':True})
 source=C['sources'][0];role=source['role_bindings'][0];base=dict(source_id=source['source_id'],role=role['input'],fields=role['effective_fields'],identity=reader.guard_identity(),**C['role_delta_scope'])
 mutations={'purpose':('purpose','effect_research'),'clock':('decision_at','2021-01-03T21:00:00+00:00'),'native_ids':('native_ids',[107345]),'unit':('unit_scope','USD'),'dimensions':('ar_dimensions',['ART']),'source':('source_id','UNREGISTERED'),'extra_field':('fields',role['effective_fields']+['netinc']),'registry':('identity',dict(reader.guard_identity(),registry_sha256='bad'))}
 for case,(key,value) in mutations.items():
  x=copy.deepcopy(base);x[key]=value
  try:signed.check(**x)
  except (ValueError,AssertionError) as e:checks.append({'case':case,'pass':True,'actual_error':type(e).__name__,'message':str(e)})
  else:raise AssertionError('negative accepted '+case)
 # Native original registry itself must reject a malformed old binding.
 try:reader.read_for_use(source['source_id'],role['input'],purpose='stage6_numeric_validation',**reader.guard_identity(),binding={'fields':role['registered_fields']+['netinc']},stage5_approval=pin)
 except Exception as e:
  assert type(e).__name__=='GateError';checks.append({'case':'actual_original_Stage5_bad_field','pass':True,'actual_error':type(e).__name__,'message':str(e)})
 else:raise AssertionError('native badfield accepted')
assert events==[]
(P/'actual_gate_checks.json').write_text(json.dumps({'status':'PASS','checks':checks,'cache_hash_calls':0,'cache_decode_calls':0,'actual_original_reader':True,'no_injected_fake_roles':True},ensure_ascii=False,indent=2)+'\n')
print('PASS_REAL_GATE',len(checks),'CACHE_HASH_DECODE',len(events))
