from pathlib import Path
from decimal import Decimal
import io,json,hashlib,tarfile,datetime
H=Path(__file__).resolve().parent;A=H.parent.parent/'A_有效数据归档';P=A/'recovery_control_v1'
load=lambda p:json.loads(Path(p).read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
approved=load(H/'control_plan_review.json');proposal=load(P/'proposed_control_manifest.json');delivery=load(P/'control_delivery.json');receipt=load(delivery['member_receipt']);tar=Path(delivery['path']);before=tar.stat();payload=tar.read_bytes()
assert sha(P/'proposed_control_manifest.json')==approved['proposed_control_manifest_sha256']==delivery['accepted_proposal_sha256']==receipt['closure_sha256']
assert len(payload)==delivery['bytes']<80*1024**2 and hashlib.sha256(payload).hexdigest()==delivery['sha256']==receipt['sha256']
assert sha(delivery['member_receipt'])==delivery['member_receipt_sha256'];expected={f['restore_relative_path']:f for f in proposal['files']};assert len(expected)==107
assert len(receipt['members'])==107 and {f['restore_relative_path']for f in receipt['members']}==set(expected)
checks=[]
with tarfile.open(fileobj=io.BytesIO(payload),mode='r:')as tf:
    members=tf.getmembers();assert len(members)==107 and len({m.name for m in members})==107
    for m in members:
        assert m.isfile()and not m.linkname and not Path(m.name).is_absolute()and'..'not in Path(m.name).parts
        ref=expected[m.name];b=tf.extractfile(m).read();assert len(b)==m.size==ref['bytes']and hashlib.sha256(b).hexdigest()==ref['sha256']
        assert int(Decimal(m.pax_headers['mtime'])*10**9)==ref['mtime_ns']
        st=Path(ref['source_path']).stat();assert(st.st_size,st.st_mtime_ns)==(ref['bytes'],ref['mtime_ns'])
        checks.append({'relative':m.name,'bytes':len(b),'sha256':ref['sha256'],'status':'PASS_EXACT_BODY_HEADER_MTIME'})
assert (tar.stat().st_size,tar.stat().st_mtime_ns)==(before.st_size,before.st_mtime_ns)
assert sha(A/'verifier/restore_transport_v2.py')==approved['verifier_sha256']
r={'status':'PASS_CONTROL_TAR_FULL_BYTES107_MEMBERS_UPLOAD_CANDIDATE','at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),'package_id':delivery['package_id'],'path':str(tar),'bytes':len(payload),'sha256':delivery['sha256'],'proposal_sha256':approved['proposed_control_manifest_sha256'],'verifier_sha256':approved['verifier_sha256'],'members':checks,'member_count':107,'unlisted_or_payload_WIP_members':0,'independent_full_tar_and_member_hashes':True,'source_stat_unchanged':True,'B_cloud_roundtrip_separate':True,'full_data_restore':False,'remaining':'Original85extractor hardpin scope; oldcleanZIP andD_runtime have separate validation routes. Partial receipt cannotpassD4569.','no_factor_label_or_source_data_scan':True}
(H/'control_payload_review.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print({k:r[k]for k in ['status','bytes','sha256','member_count','verifier_sha256']})
