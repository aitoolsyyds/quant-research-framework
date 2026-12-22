import pathlib,json,hashlib
b=pathlib.Path(__file__).resolve().parent
v3=json.loads((b/'cloud_archive_index_v3.json').read_text());f=json.loads((b/'index_v3_cloud_receipt.json').read_text())['upload']['structuredContent']
files=v3['files_excluding_this_index']+[{'id':f['id'],'title':f['title'],'size':str((b/'cloud_archive_index_v3.json').stat().st_size),'url':f['url'],'batch':'clean'}]
paths={p.name:p for folder in [b/'staging_raw',b/'transport_parts_v1',b/'packages'] for p in folder.iterdir() if p.is_file()}
for n in ['transport_parts_manifest_v1.json','restore_transport_parts.py','cloud_archive_index_v3.json']:paths[n]=b/n
paths['F2_fixed_delivery_v1_receipt.json']=b.parent/'历史纳斯达克资格与价格分段_2026-11-30/fixed_delivery_v1_receipt.json'
for x in json.loads((b/'F4_upload_plan_v1.json').read_text()):paths[x['name']]=pathlib.Path(x['path'])
for r in files:
 p=paths.get(r['title']);r['local_path']=str(p) if p else None;r['size_matches_local']=p.stat().st_size==int(r['size']) if p else None;r['version_status']='superseded_cloud_v1_no_current_local_copy' if r['title']=='archive_catalog_v1.tar.gz' else 'current'
assert all(r['size_matches_local'] for r in files if r['version_status']=='current')
assert len(files)==92 and len({r['id'] for r in files})==92 and len({r['title'] for r in files})==92
summary={'status':'SCOPED_ARCHIVE_DELIVERED_PENDING_CONTROLLER_FINAL_ACCEPTANCE','account':'contact.invalid','raw_files':85,'raw_bytes':9230350912,'clean_files':7,'clean_bytes':237584369,'all_files':92,'all_bytes':9467935281,'current_files_excluding_superseded_v1':91,'current_bytes_excluding_superseded_v1':9466160644,'current_name_size_local_matches':91,'owner_only_metadata_verified_files':92,'cloud_content_hash_verified':False,'browser_upload_running':False,'connector_upload_running':False,'F1_F3_logical_upload_files':70,'F1_F3_whole_transport_files':59,'F1_F3_split_original_ZIPs':11,'parts':22,'restore_support_files':2,'F4_new_originals_uploaded':2,'F4_clean_package_uploaded':1,'F4_reused_sources_not_reuploaded':21,'prior_rights_held_objects':29,'F4_issuer_full_HTML_held':2,'prior_OSAP_objects_not_reuploaded':69,'data_layer_complete':False,'workflow_page_modified':False,'latest_index_id':f['id']}
assert sum(int(x['size']) for x in files)==summary['all_bytes']
(b/'final_cloud_inventory.json').write_text(json.dumps({'summary':summary,'files':files},ensure_ascii=False,indent=2));(b/'delivery_status.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2))
new=[]
for p in (b/'packages').iterdir():
 h=hashlib.sha256()
 with p.open('rb') as stream:
  for z in iter(lambda:stream.read(8*1024*1024),b''):h.update(z)
 new.append({'path':str(p),'bytes':p.stat().st_size,'sha256':h.hexdigest()})
(b/'final_package_hashes.json').write_text(json.dumps(new,ensure_ascii=False,indent=2))
print(json.dumps(summary,ensure_ascii=False))
