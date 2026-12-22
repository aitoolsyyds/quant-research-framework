from pathlib import Path
import json,collections,hashlib,datetime
O=Path(__file__).resolve().parent
load=lambda p:json.loads(Path(p).read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
c=load(O/'closure_manifest.json');plan=load(O/'package_plan.json');files={x['source_path']:x for x in c['files']};facts=[x for x in plan['packages'] if x['role']=='facts'];packages=[];member_paths=[];new_hashes=[]
for p in facts:
 receipt=O/'packages'/(p['package_id']+'.json');r=load(receipt);assert r['closure_sha256']==sha(O/'closure_manifest.json');assert r['status']=='PACKAGE_COMMITTED_LOCAL_NOT_UPLOADED';assert r['bytes']<=512*1024**2 and Path(r['path']).stat().st_size==r['bytes'];assert [x['source_path'] for x in r['members']]==p['members']
 for m in r['members']:
  f=files[m['source_path']];st=Path(m['source_path']).stat();assert(st.st_size,st.st_mtime_ns)==(f['bytes'],f['mtime_ns']);assert 'facts'in f['roles'];assert not f['sha256'] or f['sha256']==m['sha256'];member_paths.append(m['source_path'])
  if not f['sha256']:new_hashes.append({'source_path':m['source_path'],'sha256':m['sha256'],'evidence':str(receipt),'acquisition':'single successful archive stream; no inventory rehash'})
 packages.append({'package_id':r['package_id'],'path':r['path'],'bytes':r['bytes'],'sha256':r['sha256'],'receipt_path':str(receipt),'receipt_sha256':sha(receipt),'table':p['table'],'role':'IMMUTABLE_FACTS_ONLY','upload_state':'NOT_UPLOADED_BY_A','quality_contract_independent':'not standalone complete reader restore'})
assert collections.Counter(member_paths)==collections.Counter(f['source_path'] for f in c['files'] if 'facts'in f['roles'])
rowcounts=collections.Counter()
for path in member_paths:f=files[path];rowcounts[f['tables'][0]]+=f['rows']
assert sum(rowcounts.values())==204844137 and len(rowcounts)==14
report={'status':'FACTS_PACKAGES_COMPLETE_LOCAL_PENDING_CONTROLLER_C_AND_B','archive_only':True,'source_rows':204844137,'source_fields':303,'tables':14,'table_rows':dict(rowcounts),'package_count':len(packages),'source_fact_file_count':len(member_paths),'source_bytes':sum(files[x]['bytes'] for x in member_paths),'archive_bytes':sum(p['bytes'] for p in packages),'packages':packages,'new_source_file_sha256':new_hashes,'closure_sha256':sha(O/'closure_manifest.json'),'source_stat_after_all_facts':True,'no_facts_rebuild':True,'no_cloud_calls':True,'fact_decodes':0,'interrupted_attempt':'scope_transition_v1/transition.json; only interrupted holdings facts2 retried, completed receipts reused without source reads; successful archive stream hashes are not a claim that interrupted bytes were never read','nonfacts_earlier_packages':'LOCAL_HOLD_NOT_UPLOAD_READY until C/D disposition','D_dependency_increment':'closure_manifest_v2.json / package_plan_v2.json; 15 historical validation files not active quality, 14 raw strings external unchanged','minimum_B_trial_candidates':['descriptions__facts__001','tickers__facts__001']}
(O/'facts_delivery.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');(O/'facts_checksums_acquired.json').write_text(json.dumps(new_hashes,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:report[k] for k in ['status','package_count','source_fact_file_count','source_bytes','archive_bytes']},ensure_ascii=False));print('new stock SHA files',len(new_hashes))
