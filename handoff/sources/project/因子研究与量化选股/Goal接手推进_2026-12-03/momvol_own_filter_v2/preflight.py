"""Metadata/source pins only. Never open facts, A16 parquet or execute real cases."""
from pathlib import Path
import json,hashlib
HERE=Path(__file__).resolve().parent
r=json.loads((HERE/'RELEASE.json').read_bytes())
for ref in r['pins']:
 p=Path(ref['path']);assert p.suffix not in ['.parquet','.gz'] or p.name.endswith('.csv.gz'),'METADATA_AND_SOURCE_ONLY';assert 'dependency_windows' not in p.name;b=p.read_bytes();assert len(b)==ref['bytes'] and hashlib.sha256(b).hexdigest()==ref['sha256'],'SOURCE_OR_METADATA_PIN_DRIFT'
plan=json.loads((HERE/'INPUT_PLAN.json').read_bytes());origins=json.loads((HERE/'UPPER_ORIGINS.json').read_bytes());assert len(plan['records'])==64 and sum(x['targets'] for x in plan['records'])==489677 and len(origins['origins'])==6075
assert origins['origins']['641563']['first_project_source_date']=='2024-05-13' and origins['origins']['641950']['first_project_source_date']=='2024-07-17'
for rec in plan['records']:
 scope=json.loads(Path(rec['scope']['path']).read_bytes());assert scope['reference_membership_unchanged'] and scope['obs24_after_qcut_source_order'] and scope['age_not_reference_membership_filter'];assert not Path(rec['future_output']).exists()
 for ref in [scope['source_inputs']['firmage_fact_partition'],*scope['source_inputs']['monthly_inputs'].values()]:assert Path(ref['path']).is_file() and Path(ref['path']).stat().st_size==ref['bytes']
print(json.dumps(dict(status='MOMVOL_V2_64_BUCKET_METADATA_SOURCE_PREFLIGHT_NOT_REAL_GATE',buckets=64,keys=489677,natives=6075,prespecified_cases=768,source_count_gate='ORIGINAL_C47_UNCHANGED',namespace2_upper_origin_sidecars_bound=True,qcut_after_source_count_gate=False,obs24_after_qcut=True,reference_membership_changed=False,real_targets_evaluated=0,quote_payload_reads=0,factor_calls=0,formal_credit=0,effects=False)))
