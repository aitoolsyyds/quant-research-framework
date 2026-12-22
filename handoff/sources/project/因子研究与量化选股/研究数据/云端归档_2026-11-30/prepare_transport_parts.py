import pathlib,json,hashlib
b=pathlib.Path(__file__).resolve().parent
cloud=json.loads((b/'raw_tab_closed_readback.json').read_text())['structuredContent']['files'];done={x['title'] for x in cloud}
for p in b.glob('recovery_receipt_*.json'):
 r=json.loads(p.read_text())
 if not r['result'].get('isError'):done.add(r['name'])
selected=json.loads((b/'selected_objects.json').read_text());sha={pathlib.Path(x['canonical_local_path']).name:x['sha256'] for x in selected}
plan=[];orig=[];d=b/'transport_parts_v1';d.mkdir(exist_ok=True)
for p in sorted((b/'staging_raw').iterdir()):
 if p.name in done:continue
 if p.stat().st_size<=104857600:plan.append({'path':str(p),'name':p.name,'bytes':p.stat().st_size,'mode':'whole'});continue
 rr={'original_name':p.name,'original_bytes':p.stat().st_size,'parts':[]};h=hashlib.sha256()
 with p.open('rb') as f:
  i=0
  while z:=f.read(64*1024*1024):
   i+=1;h.update(z);out=d/(p.name+f'.part{i:03d}');out.write_bytes(z)
   q={'name':out.name,'bytes':len(z),'sha256':hashlib.sha256(z).hexdigest(),'index':i};rr['parts'].append(q);plan.append({'path':str(out),'name':out.name,'bytes':len(z),'mode':'binary_part'})
 rr['original_sha256']=h.hexdigest();rr['frozen_original_sha256']=sha[p.name.replace('F1_SEC_','')];rr['matches_frozen']=rr['original_sha256']==rr['frozen_original_sha256'];assert rr['matches_frozen'];orig.append(rr)
(b/'transport_parts_manifest_v1.json').write_text(json.dumps({'schema':'binary-transport-parts-v1','not_directly_readable_zip':True,'originals':orig},ensure_ascii=False,indent=2))
(b/'transport_remaining_plan_v1.json').write_text(json.dumps(plan,ensure_ascii=False,indent=2));print(json.dumps({'whole':sum(x['mode']=='whole' for x in plan),'parts':sum(x['mode']=='binary_part' for x in plan),'split_originals':len(orig),'upload_bytes':sum(x['bytes'] for x in plan)}))
