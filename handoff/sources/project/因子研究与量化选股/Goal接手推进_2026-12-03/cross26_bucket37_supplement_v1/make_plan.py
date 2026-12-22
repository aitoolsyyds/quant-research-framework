"""Metadata only. Never opens quote payload or executes an oracle."""
from pathlib import Path
import json,copy,importlib.util
import numpy as np
HERE=Path(__file__).resolve().parent
spec=importlib.util.spec_from_file_location('supp',HERE/'supplement.py');s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s)
spec=importlib.util.spec_from_file_location('existing_metadata',HERE.parent/'cross26_next_buckets_plan_v1/prepare_metadata.py');m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
def save(name,obj):
 p=HERE/name
 with p.open('x') as f:json.dump(obj,f,ensure_ascii=False,indent=2);f.write('\n')
 return s.pin(p)
r=json.loads((s.OLD/'REQUEST.json').read_bytes());cpref=s.pin(s.OLD/'shared_market/INPUT_READY.json');cp=json.loads(Path(cpref['path']).read_bytes());mask=m.npz(r['input']['output_mask'],['native','state','observations','date']);axis=mask['native'];assert int(axis[s.AXIS_COLUMN])==s.NATIVE and s.AXIS_COLUMN not in cp['native_columns']
positions=np.argwhere(mask['state'][:,s.AXIS_COLUMN]==1).ravel().tolist();assert positions==[251] and str(mask['observations'][251])=='2010-12-31'
new=copy.deepcopy(r);new['scope']['bucket']=37;new['scope']['output_candidate_bucket_count']=int((axis%64==37).sum());req=save('REQUEST.json',new)
bucket=next(b for b in r['input']['quote_buckets'] if b['bucket']==37)
idxref=bucket['native_index'];idx=json.loads(s.checked(idxref).read_bytes());windows=idx['observations'][str(s.NATIVE)]['windows'];paths={w['path'] for w in windows};parts=[p for p in bucket['parts'] if p['path'] in paths];assert len(windows)==len(parts)==11
samples=m.freeze_samples(new,mask);baseline=copy.deepcopy(samples['samples']);extra=[dict(key=['2010-12-31',s.NATIVE,x['source_id'],'raw'],source_version=x['source_version'],project_version=x['project_version'],fields=x['fields'],full_slots=x['full_slots']) for x in sorted(new['sources'],key=lambda x:x['source_id'])];unique={tuple(x['key']):x for x in baseline+extra};samples.update(samples=[unique[k] for k in sorted(unique)],sample_count=len(unique),baseline_sample_count=len(baseline),explicit_supplement_cases=extra,baseline_sample_keys=[x['key'] for x in baseline],selection=samples['selection']+'; union all26 SFSF 2010-12-31 cases; overlaps counted once')
sampleref=save('PRESPECIFIED_SAMPLES.json',samples)
controls=[s.pin(s.OLD/'REQUEST.json'),cpref,idxref,r['input']['calendar'],r['input']['reference_mask'],r['input']['output_mask'],*r['code'].values()]
# Code refs can include nested non-pin configuration; preserve only actual file refs.
controls=[p for p in controls if isinstance(p,dict) and {'path','bytes','sha256'}<=p.keys()]
plan=save('PLAN.json',dict(status='CODE_AND_METADATA_ONLY_NO_REAL_PREPARE',native=s.NATIVE,ticker='SFSF',axis_column=s.AXIS_COLUMN,request=req,old_capsule=cpref,native_index=idxref,windows=windows,additional_parts=parts,control_pins=controls,old_shape=cp['shape'],new_shape=[2758,503,5],old_npy_pins=cp['files'],original_read_ledger_containers=len(cp['read_ledger']),original_read_ledger_bytes=sum(x['bytes'] for x in cp['read_ledger']),additional_encoded_bytes=sum(x['bytes'] for x in parts),additional_reads_are_repeated_derived_cache_containers=True,original_source_archive_reads=0,new_source_archive_reads=0,reference_calendar_source26_block8_unchanged=True,reference_members_added=0,native_row_append_only=True,new_files_must_not_hardlink_old=True,sample_plan=sampleref,baseline_samples=len(baseline),supplement_cases=26,unique_sample_count=len(unique),output_native_selected_positions=positions,output_observation='2010-12-31',output_decision='2011-01-03T21:00:00+00:00',old_scope44_adoption_not_claimed=True,real_prepare_executed=False,formal_increment=0,efficacy_authorized=False,effects=False))
# Same independent AST/state algorithm, ownership and number of prescribed coordinates only.
b=(HERE.parent/'cross26_independent_samples_v1/build_expected.py').read_text();old="HERE=Path(__file__).resolve().parent;BASE=HERE.parent;NUM=BASE.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';SCOPE=BASE/'cross26_reference_seed_v1';MARKET=BASE/'cross26_shared_input_native_v1/shared_market'";assert b.count(old)==1;b=b.replace(old,"HERE=Path(__file__).resolve().parent;BASE=HERE.parent;NUM=BASE.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';SCOPE=HERE;MARKET=HERE/'shared_market'");b=b.replace("SCOPE/'SHARED_REQUEST.json'","SCOPE/'REQUEST.json'");b=b.replace("samples['sample_count']==312","samples['sample_count']==len(samples['samples'])");b=b.replace('len(rows)==312','len(rows)==samples[\'sample_count\']').replace('sample_count=312',"sample_count=len(rows)").replace('CROSS26_312_','CROSS26_SUPPLEMENT_');compile(b,'build_expected.py','exec');(HERE/'build_expected.py').write_text(b)
print(json.dumps(dict(request=req,plan=plan,baseline=len(baseline),extra=26,unique=len(unique),source_payload_reads=0)))
