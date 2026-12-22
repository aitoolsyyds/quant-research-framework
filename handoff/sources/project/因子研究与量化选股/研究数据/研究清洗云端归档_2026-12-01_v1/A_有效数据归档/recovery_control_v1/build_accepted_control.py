from pathlib import Path
import json,hashlib,sys,tarfile,shutil
HERE=Path(__file__).resolve().parent;A=HERE.parent;sys.path.insert(0,str(A))
from pack import pack_one
PIN='3ff38ea193a047462dec5c59fc91ff9b2ca5bdb210bcb3fd63c9a0e527d3be88'
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
plan=HERE/'proposed_control_manifest.json'
if sha(plan)!=PIN:raise RuntimeError('accepted control proposal SHA drift')
d=json.loads(plan.read_text());assert len(d['files'])==107 and sum(e['bytes'] for e in d['files'])==19230726
if shutil.disk_usage(HERE).free<d['estimated_tar_bytes_upper']+512*1024**2:raise RuntimeError('finite disk preflight failed')
receipt,wrote=pack_one(d['files'],HERE,'recovery_control_v1',PIN)
assert receipt['bytes']<80*1024**2 and len(receipt['members'])==107
with tarfile.open(receipt['path'],'r:') as tf:members=[(m.name,m.size,m.isfile()) for m in tf]
assert members==[(e['restore_relative_path'],e['bytes'],True) for e in d['files']]
for e,m in zip(d['files'],receipt['members']):
 assert e['sha256']==m['sha256'] and e['mtime_ns']==m['mtime_ns'] and e['bytes']==m['bytes']
assert sha(plan)==PIN
out={'status':'FIXED_107_MEMBER_CONTROL_PACKAGE_LOCAL_PENDING_CONTROLLER_C_PAYLOAD_REVIEW','package_id':'recovery_control_v1','path':receipt['path'],'bytes':receipt['bytes'],'sha256':receipt['sha256'],'member_count':107,'source_member_bytes':19230726,'accepted_proposal_sha256':PIN,'member_receipt':str(HERE/'recovery_control_v1.json'),'member_receipt_sha256':sha(HERE/'recovery_control_v1.json'),'stream_hashes_match_all107':True,'safe_exact_tar_member_list':True,'newly_created':wrote,'cloud_uploads_by_A':0,'original85_changed':False,'v2_verifier_changed':False,'v2_scope':'original85 transport only; D runtime supplement and oldZIPs require separate trusted validation routes','whole_restore_acceptance':False}
(HERE/'control_delivery.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n');print(json.dumps(out,ensure_ascii=False))
