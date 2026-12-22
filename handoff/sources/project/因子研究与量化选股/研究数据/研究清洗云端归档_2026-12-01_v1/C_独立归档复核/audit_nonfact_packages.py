"""Independent tar headers/receipts audit; seek past all fact payloads, do not rehash GB."""
from pathlib import Path
from collections import Counter
from decimal import Decimal
import hashlib, json, tarfile, time
HERE=Path(__file__).resolve().parent
A=HERE.parent/'A_有效数据归档'
def load(p):return json.loads(Path(p).read_text())
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
started=time.monotonic();closure_sha=sha(A/'closure_manifest_v2.json');plan_sha=sha(A/'package_plan_v2.json')
closure=load(A/'closure_manifest_v2.json');entries={f['source_path']:f for f in closure['files']};plan=load(A/'package_plan_v2.json');state=load(A/'run_state.json')
selected=[p for p in plan['packages'] if p['role']!='facts'];base_sha=sha(A/'closure_manifest.json');base_ids={p['package_id'] for p in load(A/'package_plan.json')['packages']}
class HeaderMeter:
    def __init__(self,f):self.f=f;self.read_bytes=0;self.read_calls=[]
    def read(self,n=-1):
        at=self.f.tell();b=self.f.read(n);self.read_bytes+=len(b);self.read_calls.append((at,len(b)));return b
    def seek(self,*a):return self.f.seek(*a)
    def tell(self):return self.f.tell()
    def seekable(self):return True
results=[];issues=[];all_members=[]
for p in selected:
    package_id=p['package_id'];receipt_path=A/'packages'/(package_id+'.json');receipt=load(receipt_path);archive=Path(receipt['path']);before=archive.stat();members=receipt['members'];expected=[entries[k] for k in p['members']]
    try:
        assert receipt['package_id']==package_id and receipt['closure_sha256']==(base_sha if package_id in base_ids else closure_sha)
        assert receipt['status']=='PACKAGE_COMMITTED_LOCAL_NOT_UPLOADED'
        assert before.st_size==receipt['bytes']<=512*1024**2
        assert receipt['source_stream_passes']==1 and receipt['fact_decodes']==0 and receipt['source_stat_before_after'] and receipt['header_manifest_verified']
        assert len(receipt['sha256'])==64 and all(c in '0123456789abcdef' for c in receipt['sha256'])
        assert len(members)==len(expected)
        for m,e in zip(members,expected):
            if 'HISTORICAL_VALIDATION_ONLY' in e['roles']:assert p['role']=='historical_validation' and e['roles']==['HISTORICAL_VALIDATION_ONLY'] and e['rows'] is None
            assert '/D_数据库恢复准备/' not in e['source_path'], 'D WIP/runtime cannot enter old support packages'
            assert 'facts' not in e['roles']
            for k in ['source_path','restore_relative_path','bytes','mtime_ns','tables','roles']:assert m[k]==e[k],(package_id,k)
            if e['sha256']:assert m['sha256']==e['sha256']
            assert len(m['sha256'])==64
            st=Path(m['source_path']).stat();assert st.st_size==m['bytes'] and st.st_mtime_ns==m['mtime_ns']
        headers=[]
        with archive.open('rb',buffering=0) as raw:
            meter=HeaderMeter(raw)
            with tarfile.open(fileobj=meter,mode='r:') as tf:
                for t in tf:
                    assert t.isfile() and not t.issym() and not t.islnk() and not t.linkname
                    assert not Path(t.name).is_absolute() and '..' not in Path(t.name).parts
                    assert set(t.pax_headers)<={'path','mtime'}
                    assert t.offset_data+t.size<=before.st_size
                    ns=int(Decimal(t.pax_headers['mtime'])*1000000000)
                    headers.append((t.name,t.size,ns))
        assert headers==[(e['restore_relative_path'],e['bytes'],e['mtime_ns']) for e in expected]
        assert len({t[0] for t in headers})==len(headers)
        after=archive.stat();assert (before.st_size,before.st_mtime_ns)==(after.st_size,after.st_mtime_ns)
        all_members.extend(t[0] for t in headers)
        results.append({'package_id':package_id,'status':'PASS_HEADER_RECEIPT_SOURCE_STAT','path':str(archive),'bytes':before.st_size,'mtime_ns':before.st_mtime_ns,'producer_single_stream_sha256':receipt['sha256'],'receipt_sha256':sha(receipt_path),'header_members':len(headers),'logical_header_bytes_read':meter.read_bytes,'independent_full_package_rehash':False})
    except Exception as e:issues.append({'package_id':package_id,'error':repr(e)})
expected_all=[entries[k]['restore_relative_path'] for p in selected for k in p['members']]
assert Counter(all_members)==Counter(expected_all) if not issues else True
assert sha(A/'closure_manifest_v2.json')==closure_sha and sha(A/'package_plan_v2.json')==plan_sha
report={'version':'C-nonfacts-local-package-review.2','status':'PASS_LOCAL_56_NONFACT_PACKAGES_UPLOAD_CANDIDATES' if not issues else 'ISSUES','scope':'56 nonfact packages only; current quality/historical-validation/D old support roles reviewed. D new restore runtime not included; cloud and recovery acceptance separate.','source_closure_sha256':closure_sha,'source_plan_sha256':plan_sha,'pack_code_sha256':sha(A/'pack.py'),'packages':results,'package_ids_eligible_for_controller_upload_release':[p['package_id'] for p in results] if not issues else [],'issues':issues,'total_archive_bytes':sum(p['bytes'] for p in results),'total_nonfact_members':len(all_members),'duplicate_members':len(all_members)-len(set(all_members)),'total_logical_header_bytes_read':sum(p['logical_header_bytes_read'] for p in results),'archive_hash_evidence':'Producer HashRead checks source bytes against inherited hashes; HashWrite covers actual output stream incl headers/padding; C reads headers and source stats only, no independent full package hash. B cloud roundtrip separately pending.','tar_payload_decodes':0,'data_body_rehash_bytes':0,'elapsed_seconds':time.monotonic()-started}
(HERE/'nonfact_package_review_v2.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({k:v for k,v in report.items() if k not in ['packages','package_ids_eligible_for_controller_upload_release']},ensure_ascii=False,indent=2))
