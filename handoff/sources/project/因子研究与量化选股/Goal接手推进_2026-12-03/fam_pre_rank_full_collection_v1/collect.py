from pathlib import Path
from collections import Counter
from datetime import datetime
import json,hashlib,gzip
HERE=Path(__file__).resolve().parent;BASE=HERE.parent

def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def checked(ref):
 p=Path(ref['path']);assert pin(p)==ref,'ARTIFACT_DRIFT';return p
def main():
 plan=json.loads((BASE/'fam_pre_rank_state_v2/INPUT_ADAPTATION_PLAN.json').read_text());records={r['bucket']:r for r in plan['records']};progress=json.loads((BASE/'fam_pre_rank_remaining63_v1/PROGRESS.json').read_text());assert len(progress)==63
 rows=[];all_counts=Counter();all_reasons=Counter()
 for bucket in range(64):
  folder=BASE/'fam_pre_rank_bucket00_smoke_v2' if bucket==0 else BASE/'fam_pre_rank_remaining63_v1/runs'/f'bucket_{bucket:02d}'
  task='fam.bucket00.own_pre_rank' if bucket==0 else f'fam.pre_rank.bucket{bucket:02d}'
  native_root=BASE/'fam_pre_rank_bucket00_smoke_v2' if bucket==0 else BASE/'fam_pre_rank_remaining63_v1'
  exit_path=native_root/'native'/task/'compute.exit.json';exit=json.loads(exit_path.read_text());assert exit['native_exit']==0 and exit['reason'] is None and exit['source']=='OWN_SUBPROCESS_WAIT'
  result=json.loads((folder/'RESULT.json').read_text());assert result['keys']==records[bucket]['target_keys'] and result['source_ready']==pin(BASE/'fam_pre_rank_state_v2/READY.json')
  if bucket:assert next(x for x in progress if x['bucket']==bucket)['result']==pin(folder/'RESULT.json')
  expected=json.loads(checked(result['expected']).read_text());wants={(r['native'],r['month']):r for r in expected['cases']};assert len(wants)==result['keys']
  counts=Counter();reasons=Counter();seen=set();candidate=checked(result['candidates'])
  with gzip.open(candidate,'rt') as stream:
   for line in stream:
    r=json.loads(line);key=r['native'],r['month'];assert r['native']%64==bucket and key in wants and key not in seen;seen.add(key);want=wants[key]
    assert r['pre_filter_decision']==want['decision'] and (want['reason'] is None or r['pre_filter_reason']==want['reason'])
    assert r['qcut_calls']==r['momentum_calls']==r['return_zero_fill_calls']==0 and r['factor_value'] is None and not r['factor_value_computed'] and not r['factor_state_certified'] and not r['accepted_or_posted']
    assert r['actual_available_at'] is r['actual_published_at'] is None
    if r['latest_required_at']:assert datetime.fromisoformat(r['latest_required_at'])<=datetime.fromisoformat(r['signal_available_at'])
    if r['pre_filter_decision']=='EXCLUDE':assert r['factor_state_candidate']=='SOURCE_NULL' and r['rank_pool_required'] is False
    elif r['pre_filter_decision']=='PASS':assert r['factor_state_candidate']=='PENDING_REFERENCE' and r['rank_pool_required'] is True
    else:assert r['pre_filter_decision']=='HELD' and r['factor_state_candidate']=='HELD'
    counts[r['pre_filter_decision']]+=1;reasons[r['pre_filter_reason']]+=1
  assert seen==wants.keys() and dict(counts)==result['counts'] and dict(reasons)==result['reasons'];all_counts.update(counts);all_reasons.update(reasons);rows.append(dict(bucket=bucket,keys=len(seen),result=pin(folder/'RESULT.json'),native_exit=pin(exit_path),candidates=result['candidates'],expected=result['expected']))
 assert sum(x['keys'] for x in rows)==sum(all_counts.values())==489677
 result=dict(status='FULL64_BUCKET_192_MONTH_OWN_PRE_RANK_CANDIDATES_MATCH_RAW_FACT_EXPECTATIONS_NOT_FINAL_FAM',keys=489677,buckets=64,months=192,counts=dict(all_counts),reasons=dict(all_reasons),records=rows,reused_bucket00_keys=7884,whole_filtered_reference_pool_confirmed=False,final_factor_values_computed=0,final_factor_states_certified=False,formal_credit=0,all_keys_independent_factor_arithmetic=False,qcut_calls=0,momentum_calls=0,null_zero_fill_calls=0,efficacy_authorized=False,effects=False)
 with (HERE/'FINAL_ROOT_ACCEPTANCE.json').open('x') as f:json.dump(result,f,ensure_ascii=False,indent=2)
 print(json.dumps({k:v for k,v in result.items() if k!='records'},ensure_ascii=False))
if __name__=='__main__':main()
