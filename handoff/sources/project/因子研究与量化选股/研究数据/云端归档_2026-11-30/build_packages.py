import csv,json,pathlib,tarfile,hashlib
B=pathlib.Path(__file__).resolve().parent
S=B.parent/'历史资格研究批次与归档边界_2026-11-30/derived'
rows=list(csv.DictReader((S/'archive_unique_objects.csv').open()))
alias=list(csv.DictReader((S/'archive_path_aliases.csv').open()))
selected=[];held=[];groups={}
for r in rows:
 p=pathlib.Path(r['canonical_local_path']);fam=r['license_family']
 if 'OSAP' in r['datasets']:
  held.append({**r,'reason':'already archived OSAP; no repeat'});continue
 if fam=='KIBOT_INTERNAL_ARCHIVE': group='raw_Kibot'
 elif fam=='SEC_PUBLIC_INFORMATION_WITH_ATTRIBUTION': group='raw_SEC'
 elif fam=='FRED_H15_REFERENCE': group='raw_FRED'
 elif fam.startswith('LOCAL') and '/raw/' not in str(p) and '/evidence/' not in str(p): group='clean_metadata_derived'
 else:
  held.append({**r,'reason':'private cloud copying clearance not explicit in supplied boundary'});continue
 # receipt uploaded already separately
 if p.name=='fixed_delivery_v1_receipt.json':
  r['upload_mode']='already_uploaded_receipt';r['group']='clean';selected.append(r);continue
 r['group']=group;selected.append(r)
 if p.suffix=='.zip' and int(r['bytes'])>10_000_000:
  r['upload_mode']='standalone';r['upload_name']='F1_SEC_'+p.name
 else:
  r['upload_mode']='tar_member';groups.setdefault(group,[]).append(r)
(B/'packages').mkdir(exist_ok=True)
uploads=[]
for group, rr in groups.items():
 out=B/'packages'/f'{group}_unique_objects.tar.gz'
 with tarfile.open(out,'w:gz',compresslevel=3) as t:
  for r in rr:t.add(r['canonical_local_path'],arcname=r['proposed_archive_path'],recursive=False)
 uploads.append({'path':str(out),'name':out.name,'batch':'clean' if group.startswith('clean') else 'raw','objects':len(rr),'size':out.stat().st_size})
for r in selected:
 if r['upload_mode']=='standalone':uploads.append({'path':r['canonical_local_path'],'name':r['upload_name'],'batch':'raw','objects':1,'size':int(r['bytes'])})
for name,data in [('selected_objects.json',selected),('held_objects.json',held),('upload_plan.json',uploads)]: (B/name).write_text(json.dumps(data,ensure_ascii=False,indent=2))
selected_hash={r['sha256'] for r in selected}
with (B/'path_aliases.csv').open('w') as f:
 w=csv.DictWriter(f,fieldnames=alias[0].keys());w.writeheader();w.writerows(r for r in alias if r['sha256'] in selected_hash)
print(json.dumps({'selected':len(selected),'held':len(held),'uploads':len(uploads),'upload_bytes':sum(r['size'] for r in uploads),'packages':uploads[:4]},ensure_ascii=False))
