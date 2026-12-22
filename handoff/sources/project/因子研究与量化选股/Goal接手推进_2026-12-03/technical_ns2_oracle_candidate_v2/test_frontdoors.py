"""Actual original calendar/control frontdoors only; deny all quote opens."""
from pathlib import Path
from datetime import datetime,timedelta
from collections import Counter
import sys,os,json,hashlib
import bind_expected,reader
H=Path(__file__).resolve().parent
plan=json.loads((H/'PLAN.json').read_text());old=json.loads((H.parent/'technical_ns2_oracle_candidate_v1/PLAN.json').read_text());records=[];blocked=0
allowed_npz={json.loads(Path(r['paths'][m]['scope']['path']).read_text())['qual_npz']['path']for r in plan['records']for m in['ns1','ns2']}
def no_quote(event,args):
 global blocked
 if event=='open'and isinstance(args[0],(str,bytes,os.PathLike)):
  p=Path(os.fsdecode(args[0]))
  if p.suffix in['.parquet','.npy']or(p.suffix=='.npz'and str(p)not in allowed_npz):blocked+=1;raise PermissionError('FRONTDOOR_TEST_DENIES_QUOTE_PAYLOADS')
sys.addaudithook(no_quote)
def pin(path):
 raw=Path(path).read_bytes();return dict(path=str(Path(path).resolve()),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
for item in plan['records']:
 original=next(x for x in old['records']if x['bucket']==item['bucket']and x['year']==item['year'])
 assert item['full_target_sha256']==original['full_target_sha256']and item['supplemental_keys']==original['supplemental_keys']and item['last_qualified_date']==original['last_qualified_date']
 for mode in['ns1','ns2']:
  own=Path(item['paths'][mode]['own']);meta=json.loads((own/'SCOPE_READY.json').read_text());target=json.loads((own/'TARGETS.json').read_text());pre=json.loads((own/'PRESPECIFIED_READY.json').read_text());prior=Path(original['paths'][mode]['own']);oldpre=json.loads((prior/'PRESPECIFIED_READY.json').read_text())
  assert pre['samples']==oldpre['samples']and pre['sample_cases']==oldpre['sample_cases']and pre['target_sha256']==oldpre['target_sha256']
  module=bind_expected.bound(own);module.verify() # actual original EXPECTED_RELEASE verifier
  p,oracle=bind_expected.independent_modules(own);p.HERE=own;p.YEAR=meta['year'];p.BUCKET=meta['bucket'];p.END=meta['year']+'-12-31';p.OPENED=set();p.LEDGER=[];p.BODY_CAP=meta['prepared_bytes']+meta['qual_npz']['bytes']
  assert meta['calendar']in meta['input_controls']and all(r in meta['input_controls']for r in[meta['qual_npz'],meta['qual_index'],meta['native_index'],meta['census']])
  # Prove original guard still rejects the old missing-calendar condition.
  bad=dict(meta,input_controls=[r for r in meta['input_controls']if r!=meta['calendar']])
  try:p.calendar(bad)
  except ValueError as e:assert str(e)=='FROZEN_PUBLIC_CALENDAR_CONTROL'
  else:raise AssertionError('ORIGINAL_GUARD_WAS_WEAKENED')
  clocks=p.calendar(meta) # actual original source+actual pinned original calendar gzip
  index=p.document(meta['native_index']);q=json.loads(Path(meta['qual_index']['path']).read_text());apps={a['observation_session']:a for a in q['appointments']}
  assert pre['target_sha256']==target['target_sha256']==hashlib.sha256(p.wire(target['targets'])).hexdigest()and meta['targets']==pin(own/'TARGETS.json')and meta['prespecified']==pin(own/'PRESPECIFIED_READY.json')
  assert 316*sum(map(len,target['targets'].values()))==meta['component_keys']==target['component_keys']==pre['component_keys']and pre['sample_cases']==4*len(pre['samples'])
  for n,days in target['targets'].items():
   assert days==sorted(set(days))and all(d in apps and d in clocks for d in days)
  for a in apps.values():
   d=a['observation_session'];assert clocks[d]==datetime.fromisoformat(a['quote_ready_at'])==datetime.fromisoformat(a['qualification_asof_at'])and datetime.fromisoformat(a['score_at'])==clocks[d]+timedelta(seconds=1)
  for coordinate in pre['samples']:assert coordinate['day']in target['targets'][str(coordinate['native'])]
  # Actual original public source imports/sha gates, never numerical calls.
  core=oracle.load_public(oracle.B129,oracle.B129_SHA,'_v2_frontdoor_independent_core_'+mode+'_'+meta['year']+'_'+str(meta['bucket']))
  frame=oracle.load_public(oracle.C89,oracle.C89_SHA,'_v2_frontdoor_digest_'+mode+'_'+meta['year']+'_'+str(meta['bucket']))
  if mode=='ns2':
   binding=reader.Binding.real(p,meta);assert len(binding.roles)==778 and {int(n)for n in target['targets']}<=set(binding.first)
  assert not(own/'QUOTE_READ_STARTED.json').exists()and not(own/'EXPECTED_READY.json').exists()and not(own/'native').exists()
  assert all(r['role']!='prepared_quote_part'for r in p.LEDGER)
  records.append(dict(bucket=meta['bucket'],year=meta['year'],mode=mode,calendar=meta['calendar'],calendar_sessions=len(clocks),original_calendar_call=True,missing_control_negative_test=True,metadata_frontdoors_passed=True,source_imports_only=True,public_metadata_read_events=len(p.LEDGER),peak_metadata_rss=p.peak_rss(),numeric_calls=0,quote_reads=0))
assert len(records)==8 and blocked==0
with(H/'FRONTDOOR_TEST_RESULT.json').open('x')as f:json.dump(dict(status='ALL8_ORIGINAL_CALENDAR_AND_METADATA_FRONTDOORS_PASSED_QUOTE_OPENS_DENIED',records=records,source_calendar_calls=8,original_guard_rejections=8,blocked_quote_attempts=blocked,actual_quote_reads=0,real_expected_main_calls=0,numeric_function_calls=0,factor_calls=0,formal_credit=0),f,ensure_ascii=False,indent=2)
print(json.dumps(dict(scopes=8,actual_original_calendar_calls=8,original_guard_rejections=8,quote_reads=0,numeric_calls=0)))
