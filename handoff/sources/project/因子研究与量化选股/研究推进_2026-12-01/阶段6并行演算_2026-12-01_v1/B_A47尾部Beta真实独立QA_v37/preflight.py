from pathlib import Path
import json,hashlib,struct,os,time,resource
H=Path(__file__).resolve().parent;N=H.parent;A=N/'A_REAL尾部Beta共享接入_v47';months=['1998-01','2000-12','2020-12'];start=time.monotonic();ledger=[]
def read(p):
 b=Path(p).read_bytes();ledger.append(dict(path=str(p),bytes=len(b),kind='metadata'));return b
raw=read(A/'compact_owned_plan.json');plan=json.loads(raw);(H/'compact_plan_checkpoint.json').write_bytes(raw);mraw=read(A/'delivery_manifest.json');assert hashlib.sha256(mraw).hexdigest()=='9fbffec7620b1cf7083d85b3139ef6816be10e3312412a357eaf2d4bb5a91d1c';manifest=json.loads(mraw)
selected=[];foot=0;rows=0;drift=[]
for x in plan['reference_files']:
 rgs=[r for r in x['row_groups']if r['month']in months]
 if not rgs:continue
 p=Path(x['path']);s=p.stat()
 if(s.st_size,s.st_mtime_ns)!=(x['bytes'],x['mtime_ns']):drift.append(str(p))
 with p.open('rb')as f:f.seek(-8,2);tail=f.read(8)
 assert tail[4:]==b'PAR1';n=struct.unpack('<I',tail[:4])[0];foot+=n+8;rows+=sum(r['rows']for r in rgs);ledger.append(dict(path=str(p),offset=s.st_size-8,bytes=8,kind='exact_footer_length_only_no_data_rows'))
 selected.append(dict(path=str(p),bytes=x['bytes'],sha256_inherited_no_fullhash=x['sha256'],mtime_ns=x['mtime_ns'],bucket=x['bucket'],source_RG=x['source_RG'],row_groups=rgs,footer_bytes=n,footer_offset=s.st_size-n-8))
assert not drift and len(selected)==576
# Exact output stats from already-root-accepted frozen manifest; no output body read now.
reference=[e for e in manifest['files']if'months'in Path(e['path']).parts];targetdetail=[e for e in manifest['files']if'target_parts'in Path(e['path']).parts];beta=next(e for e in manifest['files']if e['path']==str(A/'recovery_v5/beta_REAL.json'))
prior_compact_plan_reads=2*len(raw);prior_inspections_misc='code/README/qualification/currentmanifest metadata inspected; exact native transcripts retained, not fully metered'
minimum_current_outputs=sum(e['bytes']for e in reference+targetdetail)+beta['bytes'];metadata_required=foot+len(raw)+len(mraw);meta_output_minimum=minimum_current_outputs+metadata_required
out=dict(status='PREFLIGHT_BOUND_PENDING_FOOTER_AND_COLUMN_PLAN',PID=os.getpid(),actual_exit=0,seconds=time.monotonic()-start,reference_months=months,selection_basis='early fullcalendar Jan1998; original/recovery handoff Dec2000; current endpoint Dec2020. Predeclared before tail values or financial rows.',full_namespace=16969,not_target_only=2590,source_files=len(selected),selected_RG_count=sum(len(e['row_groups'])for e in selected),selected_population_rows=rows,per_month_expected_population={m:plan['months'][m]for m in months},reference_readset=selected,columns=list(plan['schema']),source_input_cap=128*1024**2,target64_input_bytes=sum(e['bytes']for e in plan['target_files']),reference_column_bytes='NOT_YET_KNOWN_WITHOUT_EXACT_FOOTER_METADATA',public_metadata_cap=128*1024**2,current_outputs_plus_publicmeta_cap=128*1024**2,footer_metadata_exact_bytes=foot,planned_output_reads=dict(month277_bytes=sum(e['bytes']for e in reference),target64_details_bytes=sum(e['bytes']for e in targetdetail),compact_beta_bytes=beta['bytes']),minimum_currentoutputs_plus_metadata=meta_output_minimum,over_combined128=max(0,meta_output_minimum-128*1024**2),metadata_prior_note=dict(compact_plan_inspection_bytes=prior_compact_plan_reads,other=prior_inspections_misc),current_metadata_ledger=ledger,footer_body_reads=0,source_data_RG_reads=0,formula_runs=0,original_464MB_fullscan=False,original731RG_reads=0,spool_original_full_hashes=0)
(H/'preflight_readset_budget.json').write_text(json.dumps(out,ensure_ascii=False,indent=2));print(json.dumps({k:out[k]for k in['status','PID','source_files','selected_RG_count','selected_population_rows','footer_metadata_exact_bytes','minimum_currentoutputs_plus_metadata','over_combined128','planned_output_reads']},ensure_ascii=False));print('first rows',out['per_month_expected_population'])
