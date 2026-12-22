"""Metadata/key-only independent sample coverage audit; never reads quote/factor payloads."""
from pathlib import Path
import json,hashlib
H=Path(__file__).resolve().parent;G=H.parent;P=G.parent;N=P/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';HOME=G/'month61_remaining_preparation/bucket_26'
def doc(p):return json.loads(p.read_bytes())
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
pick=doc(HOME/'prespecified_scope.json');rows=[]
for year,last in [(2022,21),(2023,20)]:
 pp=G/f'month61_remaining_native/runs/month61.26.{year}/plan.json';plan=doc(pp);a={(mo,n,s,'raw')for mo,ns in plan['independent_sample']['by_month'].items()for n in ns for s in plan['exact_scope']['source_ids']};b=set(map(tuple,pick['years'][str(year)]['sample']));delta=sorted(a-b);extra=sorted(b-a);transitions={(mo,n)for mo,ns in plan['independent_sample']['by_month'].items()for n in ns[2:]};assert all(sum(k[:2]==pair for k in b)==61 for pair in transitions)
 rp=G/f'month61_remaining_native/native_state/attempts/month61.26.{year}/check-{last:03d}/receipt.json';r=doc(rp);assert r['observed']['counts']['numeric']==dict(checked=1464,differences=0,expected=1464,mode='prespecified_sample')
 rows.append(dict(year=year,A_plan_keys=len(a),B_frozen_oracle_keys=len(b),intersection=len(a&b),A_not_B=len(delta),B_not_A=len(extra),net_count_difference=len(a)-len(b),missing_A_keys=delta,B_additional_keys=extra,missing_A_native_months=sorted({k[:2]for k in delta}),A_transition_native_months=sorted(transitions),A_transition_all_present_in_B=True,monthly=[dict(month=mo,A=ns,B=sorted({k[1]for k in b if k[0]==mo}))for mo,ns in plan['independent_sample']['by_month'].items()],pins=[pin(pp),pin(rp)]))
sources=[N/'A_MONTH61通用富缓存与空历史修复_v92/batch_axis.py',N/'A_MONTH61通用富缓存与空历史修复_v92/thinrunner.py',N/'B_MONTH61后续60桶通用结果比较准备_v108/compare.py',N/'B_MONTH61后续60桶通用独立预期准备_v101/adapter.py',P/'本地自动流水线_2026-12-03/validation/month61_generic/check.py',P/'本地自动流水线_2026-12-03/month61_autonomous_v1/annual.py',HOME/'prespecified_scope.json',HOME/'EXPECTED_READY.json',HOME/'execution_scope.json',HOME/'expected_v1/oracle_receipt.json',HOME/'expected_v1/readback_receipt.json']
r=dict(status='CONFIRMED_DISTINCT_PRESPECIFIED_SAMPLE_SETS_NOT_COUNT_ONLY_GAP',factor_calculations=0,quote_payload_reads=0,findings=rows,pins=[pin(p)for p in sources],conclusion='A transition extras themselves are B-covered. A second eligible native-months are missing independent mathematical coverage; whole-wire exact readback is representation QA only.',supplement_candidate_keys=sum(x['A_not_B']for x in rows),formal_B_samples_unchanged=1464,original_files_modified=False)
(H/'AUDIT.json').write_text(json.dumps(r,ensure_ascii=False,indent=2));print(json.dumps([{k:x[k]for k in ['year','A_plan_keys','B_frozen_oracle_keys','intersection','A_not_B','B_not_A','net_count_difference']}for x in rows]))
