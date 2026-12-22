from pathlib import Path
import json,hashlib,math
from fractions import Fraction
from collections import Counter
P=Path(__file__).resolve().parent
C=P.parents[2]/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_月度AgeFAM真实独立QA准备_v1/execution_overlay_v3'
reads=[]
def read(p,pin=None):
 p=Path(p);b=p.read_bytes();h=hashlib.sha256(b).hexdigest();reads.append({'path':str(p),'bytes':len(b),'sha256':h})
 assert sum(r['bytes'] for r in reads)<64*1024**2
 if pin: assert len(b)==pin['bytes'] and h==pin['sha256']
 return b
ready=json.loads(read(C/'FINAL_READY.json'));man=json.loads(read(ready['manifest']['path'],ready['manifest']))
assert len(man['files'])==127
small=0
for x in man['files']:
 p=Path(x['path']);s=p.stat();assert s.st_size==x['bytes'] and s.st_mtime_ns==x['mtime_ns']
 if x['bytes']<=256*1024:read(p,x);small+=1
plan=json.loads(read(C/'post_failure_resume_v4/resume_plan.json'))
byname={Path(x['path']).name:x for x in plan['expected_answer_files']}
producer={Path(x['path']).name:x for x in plan['producer_files_unread']}
comparisons=0;maxdiff=0
for lane in ['age','age_diagnostics','fam']:
 x=byname['independent_'+lane+'.json'];own=json.loads(read(x['path'],x));x=producer[lane+'.json']
 cp=C/'post_failure_resume_v4/run1/consumed_copies'/(hashlib.sha256(x['path'].encode()).hexdigest()[:20]+'.bin')
 got=json.loads(read(cp,x));assert len(own)==len(got)
 a={r['permaticker']:r for r in own};b={r['permaticker']:r for r in got};assert len(a)==len(own) and a.keys()==b.keys()
 for sid,r in a.items():
  z=dict(b[sid]);v=z.pop('value');e=dict(r);u=e.pop('value');assert e==z,(lane,sid)
  if u is None:assert v is None
  else:
   assert not isinstance(v,bool) and math.isfinite(v)
   diff=abs(u-v);maxdiff=max(maxdiff,diff);assert diff<=(0 if lane!='fam' else 1e-12+1e-10*abs(u))
  assert r['actual_available_at'] is None and r['actual_published_at'] is None
  assert r['decision_at']=='2021-01-04T21:00:00+00:00'
  comparisons+=1
 if lane=='age':
  assert Counter(r['status'] for r in own)=={'FINITE_VENDOR_OBSERVED_MONTH_COUNT':1904,'NATIVE_VENDOR_LEFT_BOUNDARY_EXCLUDED':686}
  assert all((r['value'] is None)==r['left_censored'] for r in own)
 if lane=='fam':
  assert Counter(r['status'] for r in own)=={'EXCLUDED_AGE_LT12':269,'EXCLUDED_ABS_NOMINAL_LT5':506,'FINITE_PROJECT_MOMENTUM':273,'LAG_MISSING_FILTERED_OR_UNKNOWN_RETURN':93,'NOT_YOUNGEST_QUINTILE_OR_NO_BIN':1449}
  pool=[r for r in own if 'rank_reference_n' in r];assert len(pool)==1815
  from reference import q5
  labels,edges,_=q5([r['age'] for r in pool]);assert all(r['age_quintile']==q for r,q in zip(pool,labels))
  assert all(len(r['return_states'])==6 for r in own)
  for r in own:
   if r['status']=='FINITE_PROJECT_MOMENTUM':assert r['age_quintile']==1 and len(r['dependencies'])==5 and all(d['status']=='PASS' for d in r['dependencies'])
rats=json.loads(read(C/'run1/independent_fam_rationals.json'))
assert sum(r['exact'] is not None for r in rats)==273
assert all(float(Fraction(r['exact']))==r['value'] for r in rats if r['exact'] is not None)
res=json.loads(read(C/'post_failure_resume_v4/run1/result.json'));sup=json.loads(read(C/'post_failure_resume_v4/supplement_addendum_v1/result.json'))
assert res['differences']==0 and sup['records']==93 and sup['prefilter_lag_records']==465 and sup['return_state_records']==558
hv=json.loads(read(C/'post_failure_resume_v4/run1/history_verification.json'));assert hv['expected']==hv['actual'] and hv['rows']==213789 and hv['canonical_field_count']==17
out={'status':'PASS_CONTROLLER_SCOPED_AGE_FAM_FULL_TARGET_POOL_DELIVERY','manifest_files_stat_verified':127,'small_files_sha_verified':small,'root_output_records_compared':comparisons,'max_value_difference':maxdiff,'complete_qcut_pool_labels_rebuilt':1815,'exact_fraction_exports_checked':273,'shared_history':{'rows':213789,'fields':17,'independent_stream_code_reviewed':True,'root_raw_history_replay':False},'scope':'202012 target2590+3tagged diagnostics; native vendor observed age and price-index FAM only; no author/issuerIPO/wholehistory/effect claim','limitation':'first C process exit1 RSS terminal telemetry absent; successful continuation RSS recorded; original failure preserved','reads':reads,'bytes_this_verifier':sum(r['bytes'] for r in reads),'paid_original_source_reads':0}
(P/'result.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({k:v for k,v in out.items() if k!='reads'},ensure_ascii=False))
