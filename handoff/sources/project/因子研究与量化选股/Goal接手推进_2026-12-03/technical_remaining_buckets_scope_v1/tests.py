"""Check dispatch partition, lineage, sample scope and honest gap labels. No quote reads."""
from pathlib import Path
from collections import Counter
import json,hashlib
HERE=Path(__file__).resolve().parent
summary=json.loads((HERE/'SUMMARY.json').read_bytes());dispatch=json.loads((HERE/'DISPATCH.json').read_bytes());scopes=dispatch['scopes'];assert len(scopes)==1008 and len({(x['bucket'],x['year']) for x in scopes})==1008 and len({x['unique_future_write_path'] for x in scopes})==1008
assert {x['bucket'] for x in scopes}==set(range(64))-{44};assert sum(x['keys'] for x in scopes)+summary['excluded44_keys']==summary['full1024_keys']==3243359220
assert dict(Counter(x['status'] for x in scopes))==summary['scope_counts'];cases=0
for item in scopes:
 ref=item['scope'];raw=Path(ref['path']).read_bytes();assert len(raw)==ref['bytes'] and hashlib.sha256(raw).hexdigest()==ref['sha256'];s=json.loads(raw);assert s['keys']==sum(x['component_keys'] for x in s['jobs']) and s['qualified_natives']==len(s['jobs']);assert not s['runtime_ready'] and not s['resource_capacity_proven'] and s['quote_body_reads']==s['oracle_calls']==s['formal_increment']==0
 assert Path(item['unique_future_write_path']).is_relative_to(HERE) and not Path(item['unique_future_write_path']).exists()
 if s['status']=='READY_METADATA_ONLY':assert not s['issues'] and not s['applicable_namespace2_records'] and not s['missing_target_natives'] and not s['census_axis_missing']
 elif s['status']=='OVERLAY_ADAPTER_REQUIRED':assert s['bucket'] in [27,30] and s['year'] in ['2024','2025'] and s['applicable_namespace2_records'] and all(x['applies_to_this_scope'] for x in s['applicable_namespace2_records'])
 elif s['status']=='CENSUS_AXIS_ADAPTER_REQUIRED':assert s['bucket'] in [27,30] and s['year']<'2024' and s['census_gap_is_declared_overlay_not_target'] and not s['applicable_namespace2_records']
 elif s['status']=='MISSING_BINDING':assert s['bucket']==8 and 'MISSING_BASE_CLOCK_INCONSISTENCY_METADATA_NOT_ASSUMED_ZERO' in s['issues']
 else:raise AssertionError(s['status'])
 if s['prespecified']:
  pre=json.loads(Path(s['prespecified']['path']).read_bytes());assert pre['sample_cases']==4*len(pre['samples']) and pre['quote_body_reads']==pre['producer_output_reads']==0;cases+=pre['sample_cases'];jobs={x['native']:x for x in s['jobs']}
  for c in pre['samples']:assert c['native']%64==s['bucket'] and c['native'] in jobs and c['day'].startswith(s['year']) and len(c['source_ids'])==4
assert cases==summary['prespecified_cases']==58652
result=dict(status='METADATA_DISPATCH_PARTITION_AND_GAP_TESTS_PASSED',scopes=1008,unique_output_paths=1008,status_counts=summary['scope_counts'],fixed_sample_cases=cases,all_fullscope_keys_reconciled=True,quote_reads=0,oracle_calls=0,production_calls=0,effects=False)
(HERE/'TEST_RESULTS.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result))
