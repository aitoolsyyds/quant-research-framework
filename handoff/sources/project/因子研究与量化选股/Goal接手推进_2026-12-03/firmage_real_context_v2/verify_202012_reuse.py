"""Verify old accepted202012 numbers can be reused under the new own-qualification metadata."""
from pathlib import Path
import json,hashlib,collections
import numpy as np
import pyarrow.parquet as pq
HERE=Path(__file__).resolve().parent;BASE=HERE.parent;BOARD=BASE.parent;NUM=BOARD/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';OLD=NUM/'A_REAL月龄FAMBeta三项接入_v46';scope=BASE/'other4_monthly_preparation_v1'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
manifest=json.loads((OLD/'delivery_manifest.json').read_bytes());oldref=next(r for r in manifest['files'] if Path(r['path']).name=='age_REAL.json');actual=pin(OLD/'age_REAL.json');assert all(actual[k]==oldref[k] for k in ['path','bytes','sha256']);receipt=BOARD/'中控/新中控接手_2026-12-01/月龄FAM两项真实接入限定中控验收_v1.json';accepted=json.loads(receipt.read_bytes());assert accepted['status']=='CONTROLLER_ACCEPTED_AGEFAM_REAL_FIXED202012_FULL2590TARGET_WITH_INDEPENDENT_QA';rows=json.loads((OLD/'age_REAL.json').read_bytes());old={r['permaticker']:r for r in rows};assert len(old)==len(rows)==2590
with np.load(scope/'MONTHLY_QUALIFICATION.npz',allow_pickle=False) as z:i=z['months'].tolist().index('202012');ids=set(map(int,z['native'][z['state'][i]==1]))
assert set(old)==ids
prefixes=json.loads((scope/'EXISTING_PREFIX_INTEGRITY.json').read_bytes())['records'];inputrows={};refs={}
for r in prefixes:
 ref=r['monthly'];assert pin(Path(ref['path']))==ref;refs[r['bucket']]=ref
 for fact in pq.read_table(ref['path'],columns=['permaticker','month','vendor_observed_month_count','vendor_history_origin','vendor_left_censored','endpoint_source_row_id','assumed_available_at'],use_threads=False).to_pylist():
  if fact['month']=='2020-12' and fact['permaticker'] in ids:assert fact['permaticker'] not in inputrows;inputrows[fact['permaticker']]=fact
assert set(inputrows)==ids;counts=collections.Counter()
for n,row in old.items():
 fact=inputrows[n];ref=refs[n%64];assert row['source_version']=='9f053398c4995651d822e90d81526d0644c6f3e5' and row['version']=='PROJECT_NATIVE_FULL_VENDOR_OBSERVED_MONTH_AGE_CENSOR_AWARE_v2';assert row['input_ordinal']==fact['endpoint_source_row_id'];assert row['input_locator']['source_path']==ref['path'] and row['input_locator']['source_sha256']==ref['sha256'];assert row['vendor_origin']==fact['vendor_history_origin'].isoformat() and row['left_censored']==fact['vendor_left_censored'];assert row['assumed_available_at']==fact['assumed_available_at'].isoformat()
 if row['value'] is None:assert row['status']=='NATIVE_VENDOR_LEFT_BOUNDARY_EXCLUDED' and fact['vendor_left_censored'];counts['SOURCE_NULL']+=1
 else:assert type(row['value']) is int and row['value']==fact['vendor_observed_month_count']>=1 and not fact['vendor_left_censored'];counts['FINITE']+=1
candidate=json.loads((HERE/'EXPECTED_CANDIDATE.json').read_bytes());samples=[r for r in candidate['values'] if r['key'][0]=='202012'];assert len(samples)==12
for sample in samples:
 oldrow=old[sample['key'][1]];assert oldrow['value']==sample['value'];assert sample['state']==('FINITE' if oldrow['value'] is not None else 'SOURCE_NULL')
report=dict(status='ALL2590_ACCEPTED202012_AGE_VALUES_INPUT_IDENTITIES_AND12_NEW_INDEPENDENT_CASES_RECONCILED_FOR_REUSE',old_values=actual,original_acceptance=pin(receipt),source_manifest=pin(OLD/'delivery_manifest.json'),keys=2590,states=dict(counts),new_independent_samples=12,scope_members_identical=True,source_versions_unchanged=True,numerical_recomputation=False,original_decision_clock='2021-01-04T21:00:00+00:00',new_qualification_signal_clock='2021-01-04T21:00:01+00:00',metadata_binding_change_only=True,old_artifacts_unchanged=True,efficacy_authorized=False,effects=False);(HERE/'REUSE_202012_READY.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(json.dumps(dict(keys=2590,states=dict(counts),independent_sample_overlap=12,numerical_recomputation=False)))
