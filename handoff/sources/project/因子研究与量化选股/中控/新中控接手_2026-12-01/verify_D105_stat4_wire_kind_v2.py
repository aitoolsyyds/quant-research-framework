from pathlib import Path
from fractions import Fraction
from collections import Counter
from datetime import datetime
import json,gzip,hashlib
r=Path.cwd();n=r/'因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';c=r/'因子研究与量化选股/中控/新中控接手_2026-12-01';p=n/'D_财报4统计完整月池实际演算_v105/real_run_v1';plan=json.loads((n/'D_财报4统计完整月池准备_v102/execution_plan.json').read_text());oldgroups=json.loads((n/'D_财报28完整月池原生执行包装_v93/bucket_plan.json').read_text());bp={'bucket_groups':[dict(g,keys=len(g['native_ids'])*4,key_sha256=plan['buckets'][g['bucket']]['keys_sha256']) for g in oldgroups['bucket_groups']]};ready=json.loads((n/'C_财报4统计事前独立预期_v105/EXPECTED_READY.json').read_text());ep=ready['expected_rows'];b=Path(ep['path']).read_bytes();assert len(b)==ep['bytes'] and hashlib.sha256(b).hexdigest()==ep['sha256']
key=lambda z:(z['source_id'],z['security_id'],z['period_id'],z['signal_available_at'])
exp={key(z):z for z in (json.loads(x) for x in gzip.decompress(b).splitlines())};assert len(exp)==72
meta={z['source_id']:dict(z) for z in exp.values()}
wire=json.loads((n/'B_财报162输出单位边界_v43/unit_mapping.json').read_text())['sources']
for sid,m in meta.items():
 w=wire[sid]
 assert all(m[f]==w[f] for f in ['source_version','project_version','parameters'])
 if sid.split(':')[-1] in {'ocfq_saleq_std','saleq_su'}:
  assert m['raw_kind']=='decimal100_reference' and w['raw_kind']=='rational_exact'
  m['raw_kind']=w['raw_kind']
 else:assert m['raw_kind']==w['raw_kind']
seen=set();states=Counter();compared=Counter();diffs=[];usedlocs=0;exact_matches=0;tolerance_matches=0
for group in bp['bucket_groups']:
 k=group['bucket'];commit=json.loads((p/f'bucket{k:02d}.commit.json').read_text());assert commit['status']=='D93_ATOMIC_VALID_BUCKET' and commit['keys']==group['keys'] and commit['expected_keys_sha256']==group['key_sha256'];v=commit['payload'];raw=Path(v['path']).read_bytes();assert len(raw)==v['bytes'] and hashlib.sha256(raw).hexdigest()==v['sha256']
 rows=[json.loads(line) for line in gzip.decompress(raw).splitlines()];want={(sid,nid,plan['period'],plan['decision_at']) for sid in plan['sources'] for nid in group['native_ids']};assert len(rows)==len(want) and {key(z) for z in rows}==want
 for z in rows:
  q=key(z);assert q not in seen;seen.add(q);states[z['state']]+=1;assert z['origin']=='REAL' and z['actual_published_at'] is None and z['actual_available_at'] is None
  if z['latest_input_available_at'] is not None:assert datetime.fromisoformat(z['latest_input_available_at'])<=datetime.fromisoformat(z['signal_available_at'])
  for f in ['source_version','project_version','parameters','unit_basis','raw_kind']:
   if z[f]!=meta[z['source_id']][f]:diffs.append(dict(key=q,field=f,producer=z[f],expected=meta[z['source_id']][f]))
  if z['state']=='FINITE':assert z['raw_numerator'] is not None and z['raw_denominator'] is not None;Fraction(int(z['raw_numerator']),int(z['raw_denominator']))
  else:assert z['raw_value'] is None and z['raw_numerator'] is None and z['raw_denominator'] is None
  for item in z['used']:
   for f in ['native_assumed_available_at','model_anchor_next_session_close']:
    at=item.get(f)
    if at is not None:assert datetime.fromisoformat(at)<=datetime.fromisoformat(z['signal_available_at'])
   ref=item.get('source_ref') or {}
   for version in ref.get('used_versions',[]):
    usedlocs+=1;assert type(version['parquet_physical_ordinal']) is int
    if z['state']=='FINITE':assert version['decoded_native_id']==z['security_id']
  if q in exp:
   e=exp[q];compared[e['state']]+=1
   if z['state']!=e['state']:diffs.append(dict(key=q,field='state',producer=z['state'],expected=e['state']))
   elif e['state']=='FINITE':
    expected=Fraction(e['raw_exact']);actual=Fraction(int(z['raw_numerator']),int(z['raw_denominator']))
    if actual==expected:exact_matches+=1
    elif z['source_id'].split(':')[-1] in {'ocfq_saleq_std','saleq_su'} and abs(actual-expected)<=Fraction(1,10**12)*(1+abs(expected)):tolerance_matches+=1
    else:diffs.append(dict(key=q,field='raw_exact',producer=str(actual),expected=str(expected)))
assert len(seen)==10360 and sum(compared.values())==72
out=dict(status='PASS_FULL_KEYS_CLOCKS_VERSION_UNIT_LOCATORS_AND_72_PRESPECIFIED_EXACT_VALUES' if not diffs else 'DIFFERENCES_REQUIRE_REVIEW',keys=len(seen),sources=4,natives=2590,period='202012',states=states,independent_cases=72,independent_states=compared,finite_exact_equality_cases=exact_matches,finite_tolerance_cases=tolerance_matches,tolerance={'abs':'1e-12','rel':'1e-12','only_sqrt_statistics':True},used_version_occurrences_checked=usedlocs,differences=diffs,all_keys_independent_arithmetic=False,strict_PIT_or_fullhistory_claim=False,effects=False)
(c/'D105财报4统计按输出合同类型独立对照中控结果_v2.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in out.items() if k!='differences'},ensure_ascii=False));print('differences',len(diffs));print(json.dumps(diffs[:4],ensure_ascii=False))
