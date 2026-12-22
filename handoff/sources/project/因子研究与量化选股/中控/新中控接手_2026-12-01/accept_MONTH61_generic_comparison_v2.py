from pathlib import Path
import json,hashlib,sys
r=Path.cwd();n=r/'因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';c=r/'因子研究与量化选股/中控/新中控接手_2026-12-01'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def verify(v):
 q=pin(Path(v['path']));assert q['bytes']==v['bytes'] and q['sha256']==v['sha256']
folder=n/sys.argv[1];out=c/sys.argv[2];assert folder.parent==n and not out.exists()
m=json.loads((folder/'delivery_manifest.json').read_text())
for x in m['files']+m['linked_evidence']:verify(x)
s=json.loads((folder/'comparison_summary.json').read_text());assert s['status']=='PASS_ALL_ADOPTED_A97_ANNUAL_RESULTS' and s['failures']==[] and s['actual_exit']==0 and s['original_source_opens']==s['prepared_cache_opens']==0 and s['effects'] is False and s['oracle_recomputed'] is False
s['jobs']=s['successful_scope'];s['full_keys']=s['formal_keys'];s['numerical_samples']=s['independent_samples'];s['maximum_finite_absolute_difference']=s['max_abs_error']
jobs=s['jobs'];assert len(jobs)>0 and s['full_keys']==sum(v['full_keys'] for v in jobs.values()) and s['numerical_samples']==len(jobs)*1464
for name,v in jobs.items():
 assert name==f"{v['bucket']:02d}_{v['year']}" and v['bucket'] in range(64) and v['sample_keys']==1464 and v['differences']=={'sample':0,'structure':0}
 verify(v['comparison']);verify(v['expected_ready']);e=json.loads(Path(v['expected_ready']['path']).read_text())['years'][str(v['year'])];assert e['full_keys']==v['full_keys']
receipt=dict(status='PASS_KEY_STRUCTURE_AND_PRESPECIFIED_ARITHMETIC_ONLY',keys=s['full_keys'],samples=s['numerical_samples'],jobs=list(jobs),manifest=pin(folder/'delivery_manifest.json'),max_abs_error=s['maximum_finite_absolute_difference'],tolerance=s['tolerance'],all_keys_arithmetic=False,effects=False)
p=c/'阶段进度百分比_当前.json';d=json.loads(p.read_text());st=d['MONTH61_formal_axis_current'];previous=st['accepted_keys'];assert previous==int(sys.argv[3])
receipt['cumulative_before']=previous;receipt['cumulative_after']=previous+s['full_keys'];out.write_text(json.dumps(receipt,ensure_ascii=False,indent=2)+'\n');st.update(accepted_keys=receipt['cumulative_after'],accepted_bucket_years=st['accepted_bucket_years']+len(jobs),percent=receipt['cumulative_after']/st['total_keys']*100,latest_receipt=str(out));p.write_text(json.dumps(d,ensure_ascii=False,indent=2)+'\n')
with (c/'验收记录.jsonl').open('a') as f:f.write(json.dumps(dict(event='MONTH61_NEXT_WAVE_INDEPENDENT_COMPARISON_ROOT_ACCEPTED',receipt=pin(out),jobs=list(jobs)),ensure_ascii=False)+'\n')
print(json.dumps(dict(added=s['full_keys'],accepted=st['accepted_keys'],percent=st['percent'],bucket_years=st['accepted_bucket_years'])))
