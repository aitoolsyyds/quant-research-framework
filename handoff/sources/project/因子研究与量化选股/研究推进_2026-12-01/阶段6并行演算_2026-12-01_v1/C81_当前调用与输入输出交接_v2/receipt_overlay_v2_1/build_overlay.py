from pathlib import Path
from datetime import datetime,timezone
import json,hashlib,copy
H=Path(__file__).resolve().parent;BASE=H.parent;CTL=BASE.parents[2]/'中控/新中控接手_2026-12-01';LEDGER=CTL/'当前533计算验收覆盖_v27.json'
def ref(p):p=Path(p);return{'path':str(p),'bytes':p.stat().st_size,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}
root=json.loads(LEDGER.read_text());byid={r['source_id']:(i,r)for i,r in enumerate(root['records'])};assert len(byid)==533
sources=copy.deepcopy(json.loads((BASE/'effective_sources81.json').read_text()));variants=copy.deepcopy(json.loads((BASE/'effective_variants489.json').read_text()));binding_cache={};receipt_cache={};scope_fields=['scope','accepted_scope','limits','input_scope','time_scope','case_scope','source_ids','families','registered_source_variants','native_ids','windows','period_id','outputs','counts','execution']
def evidence(sid):
 i,row=byid[sid];refs=[];fields=[]
 for b in row['acceptance_evidence']:
  p=Path(b['path'])
  if str(p)not in binding_cache:
   actual=ref(p);assert actual['sha256']==b['sha256'],p;binding_cache[str(p)]=actual;receipt_cache[str(p)]=json.loads(p.read_text())
  refs.append(binding_cache[str(p)]);fields.append({'receipt':binding_cache[str(p)],'scope_fields':{k:v for k,v in receipt_cache[str(p)].items()if k in scope_fields}})
 assert refs,sid
 return row,refs,{'controller_record_pointer':'/records/'+str(i),'controller_source_id':sid,'controller_status':row['status'],'controller_accepted_scope':row.get('accepted_scope'),'signed_receipt_scope_fields':fields,'full_source_parameter_family_accepted':row['full_source_parameter_family_accepted'],'efficacy_tested':row['efficacy_tested']}
for source in sources['entries']:
 sid=source['source_id'];row,refs,scope=evidence(sid);assert source['source_version']==row['source_version'];source['acceptance_evidence']=refs;source['acceptance_scope']=scope;source['case_acceptance']=refs;source['root_v27_record_status']=row['status']
for r in variants['variants']:
 sid=r['source_id'];row,refs,scope=evidence(sid);assert r['source_version']==row['source_version'];r['case_acceptance']=refs;r['acceptance_evidence']=refs;r['acceptance_scope']=scope|{'registered_variant_key':r['variant_key'],'registered_source_parameters':r['source_parameters'],'selected_case_input_prefix':r['input_prefix'],'selected_numeric_artifact':r['numeric_output_artifact'],'selected_artifact_rows':r['artifact_selector']}
 assert all(isinstance(x,dict)and'path'in x and'sha256'in x for x in r['case_acceptance'])
sources.update({'schema':'C81_EFFECTIVE_SOURCE_CALLS_v2_1','acceptance_ledger':ref(LEDGER),'supersedes_base_metadata':ref(BASE/'effective_sources81.json')});variants.update({'schema':'C81_EFFECTIVE_VARIANT_CALLS_v2_1','acceptance_ledger':ref(LEDGER),'supersedes_base_metadata':ref(BASE/'effective_variants489.json')})
(H/'effective_sources81.json').write_text(json.dumps(sources,ensure_ascii=False,indent=2)+'\n');(H/'effective_variants489.json').write_text(json.dumps(variants,ensure_ascii=False,indent=2)+'\n');(H/'acceptance_bindings.json').write_text(json.dumps({'status':'ALL81_EXACT_V27_SOURCE_ID_JOIN_ALL489_VARIANTS','at_utc':datetime.now(timezone.utc).isoformat(),'ledger':ref(LEDGER),'actual_signed_receipts':list(binding_cache.values()),'source_count':81,'variant_count':489,'generic_case_acceptance_strings_remaining':0,'base_v2_14files_unchanged':True},ensure_ascii=False,indent=2)+'\n');print('joined81/489',len(binding_cache),'exact receipts')
