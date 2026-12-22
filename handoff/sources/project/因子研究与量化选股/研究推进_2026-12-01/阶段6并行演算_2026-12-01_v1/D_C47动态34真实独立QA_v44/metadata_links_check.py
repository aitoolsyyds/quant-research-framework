from pathlib import Path
import json,hashlib,io,os
import pyarrow as pa,pyarrow.parquet as pq
H=Path(__file__).resolve().parent;C=H.parent/'C_REAL动态截面34接入_v47';pins={p['path']:p for p in json.loads((C/'delivery_manifest.json').read_text())['files']};reads=[]
def obj(p):
 b=p.read_bytes();reads.append(dict(path=str(p),bytes=len(b)));assert hashlib.sha256(b).hexdigest()==pins[str(p)]['sha256'];return json.loads(b)
cfg=obj(C/'readset_plan.json');eff=obj(C/'effective_interface.json');n=0
for sid in cfg['source_ids']:
 a,b=cfg['sources'][sid],eff['sources'][sid]['source'];assert a['source_version']==b['source_version']and a['binding']['parameters']==b['binding']['parameters']and a['binding']['variant_key']==b['binding']['variant_key']
for freq in ['daily','monthly']:
 axes=C/(freq+'_run1/prepared_axes.json');npz=C/(freq+'_run1/prepared_inputs.npz');pin=pins[str(axes)]
 for sid in cfg[freq+'_sources']:
  p=C/(freq+'_run1')/(sid.replace(':','_')+'.parquet');b=p.read_bytes();reads.append(dict(path=str(p),bytes=len(b)));assert hashlib.sha256(b).hexdigest()==pins[str(p)]['sha256']
  rows=pq.read_table(pa.BufferReader(b),columns=['input_manifest_refs']).to_pylist()
  for r in rows:
   refs=json.loads(r['input_manifest_refs']);assert refs==[dict(path=str(axes),sha256=pin['sha256'],prepared_locator_file=str(npz))];n+=1
p=C/'033_native_key_effective.json'
with p.open('rb')as f:b=f.read(4096)
reads.append(dict(path=str(p),bytes=len(b),partial_read=True));s=b.decode();assert s.startswith('{"rows":[');row,_=json.JSONDecoder().raw_decode(s[len('{"rows":['):]);refs=row['input_manifest_refs'];assert refs[0]['path']==str(C/'daily_run1/prepared_axes.json')and refs[0]['source_original_reopens']==0
r=dict(status='PASS_COMPLETE_METADATA_EXTERNAL_MANIFEST_BINDING',PID=os.getpid(),contract_source_parameter_pairs=34,typed_row_input_manifest_links=n,overlay033_firstrow_inputrefs=refs,overlay033_limit='Overlay replaces row input_manifest_refs with axes path/no inlineSHA. Exact axes and matching npz remain externally pinned by frozen110-memberdelivery manifest; native runtime applies same refs to all rows. This is external binding, not per-row inline SHA equality.',additional_current_bytes=sum(x['bytes']for x in reads),reads=reads,no_source_cache_reads=True)
(H/'metadata_links_result.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print('METADATA_LINKS_PASS',n,r['additional_current_bytes'])
