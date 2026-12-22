from pathlib import Path
import json,hashlib,shutil
Q=Path(__file__).resolve().parent;P=Q.parent
ledger=[]
def load(p,pin=None):
 p=Path(p);b=p.read_bytes();h=hashlib.sha256(b).hexdigest();ledger.append(dict(path=str(p),bytes=len(b),sha256=h))
 if pin:assert len(b)==pin['bytes']and h==pin['sha256']
 return json.loads(b)
def dump(n,x):(Q/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
inv=load(P/'A_真实供给接口复用准备_v44/data_family_inventory.json')['NATIVE_AGE_FAM_BETA3'];monthly=load(P/'D_市场共享投影与消费runner_v26/monthly_contract.json');footer=load(P/'D_市场共享投影与消费runner_v26/strict_footer_plan.json');contract=load(P/'D_原生月龄与尾部Beta三项共享上下文_v39/contract.json');ready=load(P/'D_原生月龄与尾部Beta三项共享上下文_v39/CODE_READY.json');print('D39_READY_KEYS',list(ready))
assert len(inv['inputs'])==64 and sum(x['bytes']for x in inv['inputs'])==57458366
for e in inv['inputs']:
 s=Path(e['path']).stat();assert(s.st_size,s.st_mtime_ns)==(e['bytes'],e['mtime_ns'])
parts=[x for x in footer['parts']if x['kind']=='monthly'];assert len(parts)==64
plan=dict(origin='REAL',purpose='stage6_numeric_validation',month='2020-12',decision_at='2021-01-04T21:00:00+00:00',source_ids=contract['source_ids'][:2],project_versions={k:v for k,v in contract['project_versions'].items()if k!='BetaTailRisk'},target_pool=monthly['target_pool'],reference_pool='same complete2590 endpoint-qualified members after age/nominal prefilter; output keys never prefiltered by finiteMomentum',namespace_observed=16969,monthly_parts=parts,monthly_fullfile_bytes=57458366,selected_compressed_bytes=sum(c['compressed_bytes']for x in parts for g in x['row_groups']for c in g['chunks']),payload_cap=67108864,RSS_cap=1073741824,threads=2,output_cap=134217728,free_disk=shutil.disk_usage(Q).free,beta_payload_allowed=False,assumptions=contract['clocks'],source_role_boundary='native vendor observed count, direct security class; not issuerIPO/CRSP/wealth; nominal USD share role no FX/scale transformation',source_null_rule='only explicit proven SOURCE_NULL may use source zero branch; V16 derived gaps/quality failure remain HELD')
assert plan['free_disk']>2*1024**3;assert plan['monthly_fullfile_bytes']+plan['target_pool']['bytes']<plan['payload_cap'];dump('age_fam_input_plan.json',plan)
recovery=load(P/'D_Beta尾部内存与投影续接_v28/recovery_contract.json');idx=load(recovery['projection_manifest']['path'],recovery['projection_manifest']);print('BETA_INDEX_KEYS',list(idx));print('BETA_INDEX_TYPES',{k:type(v).__name__ for k,v in idx.items()});dump('beta_index_structure.json',{k:({'length':len(v),'first_keys':list(v[0])if v and isinstance(v[0],dict)else None}if isinstance(v,list)else list(v)if isinstance(v,dict)else v)for k,v in idx.items()});dump('metadata_read_ledger.json',ledger)
print('MONTH_PLAN_READY',plan['selected_compressed_bytes'],'METADATA_BYTES',sum(x['bytes']for x in ledger))
