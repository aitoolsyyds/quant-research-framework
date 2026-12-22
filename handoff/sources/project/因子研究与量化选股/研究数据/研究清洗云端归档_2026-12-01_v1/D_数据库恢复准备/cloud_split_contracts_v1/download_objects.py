"""Materialize connector-returned authenticated references. URLs stdin only, never saved."""
import sys,json,urllib.request,hashlib,os
from pathlib import Path
from datetime import datetime,timezone
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent
objects=P/'objects'
objects.mkdir(exist_ok=True)
inputs=json.load(sys.stdin);results=[]
for e in inputs:
 p=objects/e['name'];tmp=p.with_suffix(p.suffix+'.pending')
 if p.exists() or tmp.exists():raise FileExistsError('preserve previous attempt; refusing overwrite')
 h=hashlib.sha256();n=0;started=datetime.now(timezone.utc).isoformat()
 try:
  with urllib.request.urlopen(e['download_url'],timeout=60) as response,tmp.open('xb') as out:
   status=response.status
   while block:=response.read(4*1024**2):out.write(block);h.update(block);n+=len(block)
   out.flush();os.fsync(out.fileno())
  if n!=e['bytes']:raise ValueError('download byte count mismatch')
  tmp.rename(p)
  results.append({'file_id':e['file_id'],'name':e['name'],'metadata':e['metadata'],'local_path':str(p),'bytes':n,'sha256':h.hexdigest(),'HTTP_status':status,'started_at_utc':started,'completed_at_utc':datetime.now(timezone.utc).isoformat(),'materialization':'CONNECTOR_RETURNED_AUTHENTICATED_FILE_REFERENCE','no_source_hardlink':True})
  (P/'download_provenance.json').write_text(json.dumps({'status':'DOWNLOADING'if len(results)<3 else'DOWNLOADED_PENDING_ACCEPTED_HASH_COMPARISON','account':'contact.invalid','link_id':'link_6b0d6af7ebc081919962b175d947385f','files':results,'URLs_persisted':False},ensure_ascii=False,indent=2)+'\n')
  print(json.dumps({'name':e['name'],'bytes':n,'sha256':h.hexdigest()},ensure_ascii=False),flush=True)
 except Exception as error:
  (P/'download_failure.json').write_text(json.dumps({'status':'FAILED_RETAINED','file_id':e['file_id'],'error_type':type(error).__name__,'bytes_materialized':n,'pending_path':str(tmp),'message':'Download failed; temporary URL intentionally omitted'},indent=2)+'\n')
  raise SystemExit(1)
