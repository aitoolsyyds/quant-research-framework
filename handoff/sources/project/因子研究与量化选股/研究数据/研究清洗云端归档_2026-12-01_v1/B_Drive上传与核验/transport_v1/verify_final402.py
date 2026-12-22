from pathlib import Path
import json,hashlib,collections,datetime,sys
H=Path(__file__).resolve().parent
B=H.parent
M=B.parents[2]/'中控/新中控接手_2026-12-01'
def read(p):return json.loads(Path(p).read_text())
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def main():
 approval=M/'云端归档批准对象全集_v1.json'
 e=read(approval);s=read(H/'state.json');snap=read(H/'cloud_final_pages.json')
 assert snap['complete_pagination'] and len(s['items'])==400
 assert all(r['state']=='METADATA_VERIFIED' for r in s['items'])
 assert not snap['pages'][-1]['structuredContent'].get('next_page_token')
 files=[r for page in snap['pages'] for r in page['structuredContent']['files']]
 counts=collections.Counter(r['title'] for r in files);assert all(n==1 for n in counts.values())
 cloud={r['title']:r for r in files};local={r['name']:r for r in s['items']}
 dm=read(B/'D_runtime_v1/metadata.json');dr=read(B/'D_runtime_v1/roundtrip.json')
 for raw,r in zip(dm,dr['files']):
  m=raw['structuredContent'];assert m['id']==r['file_id']
  local[r['name']]=dict(name=r['name'],size=r['bytes'],file_id=r['file_id'],local_sha256=r['sha256'],cloud_metadata=m)
 assert len(local)==402
 expected={r['name']:r for r in e['objects']};assert len(expected)==e['expected_count']==402
 assert set(local)==set(expected)
 assert set(cloud)-set(expected)=={e['allowed_nonrequired_extra']}
 assert not set(expected)-set(cloud)
 rows=[]
 for name,x in expected.items():
  c=cloud[name];l=local[name];m=l['cloud_metadata']
  assert l['local_sha256']==x['sha256']
  assert int(c['size'])==l['size']==x['bytes']==int(m['size'])
  assert c['id']==l['file_id']==m['id'] and m['title']==name
  assert m['parent_ids']==[e['parent_id']]
  perms=m.get('permissions');assert perms and all(p['type']=='user' and p['role']=='owner' and p['emailAddress']=='contact.invalid' for p in perms)
  rows.append(dict(name=name,file_id=c['id'],bytes=x['bytes'],approved_local_sha256=x['sha256'],parent_id=e['parent_id'],permissions=perms,cloud_checksum_scope='metadata only unless separately listed in bounded full-byte restore receipt'))
 assert sum(r['bytes'] for r in rows)==e['expected_bytes']==22907151941
 receipts=[M/n for n in ['首包云端恢复中控核查_v1.json','D工具包云端往返中控核查_v1.json','恢复控制包云端往返中控验收_v1.json','真实云端两片重组恢复中控验收_v1.json','真实云端数值样本恢复中控验收_v1.json']]
 proof=[]
 for p in receipts:
  r=read(p);proof.append(dict(path=str(p),sha256=sha(p),status=r.get('status'),scope='existing controller independent acceptance; not rerun by B'))
 result=dict(status='PASS402_UPLOAD_METADATA_COMPLETENESS_NOT_FULL_CLOUD_SHA',at=datetime.datetime.now(datetime.timezone.utc).isoformat(),account='contact.invalid',approval_path=str(approval),approval_sha256=sha(approval),snapshot_sha256=sha(H/'cloud_final_pages.json'),pages=len(snap['pages']),cloud_count=len(files),expected_count=402,matched=402,expected_bytes=e['expected_bytes'],missing=0,duplicates=0,unexpected=0,allowed_extra=e['allowed_nonrequired_extra'],unknown=0,inflight=0,workers166='fulfilled2',workers159='fulfilled4 after timeout safety halt',objects=rows,bounded_restore_acceptance=proof,full_payload_cloud_sha_verified=False,cloud_provider_checksums='not exposed by connector normalization',python=sys.version,command='.venv-qlib/bin/python '+str(Path(__file__).resolve()),remaining='controller final independent acceptance; full cloud payload SHA not exhaustively verified')
 (H/'final402_verification.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
 print(json.dumps({k:v for k,v in result.items() if k not in ['objects','bounded_restore_acceptance']},ensure_ascii=False))
if __name__=='__main__':main()

