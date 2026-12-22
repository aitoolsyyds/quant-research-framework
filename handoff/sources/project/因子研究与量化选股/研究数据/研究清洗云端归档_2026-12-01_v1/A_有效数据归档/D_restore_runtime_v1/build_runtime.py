from pathlib import Path
import json,hashlib,sys,tarfile
O=Path(__file__).resolve().parent;A=O.parent;D=A.parent/'D_数据库恢复准备';ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究');sys.path.insert(0,str(A));from pack import pack_one
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
manifest=D/'delivery_manifest.json';expected='2e130814a7aeb4287b5fc17902125bd3499a0b10477339c761aa62a196fdb4fc';assert sha(manifest)==expected;d=json.loads(manifest.read_text());assert len(d['files'])==34 and sum(x['bytes'] for x in d['files'])==14199676
entries=[]
for b in d['files']:
 rel=Path(b['relative']);assert not rel.is_absolute() and '..'not in rel.parts;p=D/rel;assert p.is_file() and not p.is_symlink();st=p.stat();assert st.st_size==b['bytes'];entries.append({'source_path':str(p.resolve()),'restore_relative_path':str(p.resolve().relative_to(ROOT)),'bytes':st.st_size,'mtime_ns':st.st_mtime_ns,'sha256':b['sha256'],'tables':[],'roles':['D_FROZEN_RESTORE_RUNTIME_OR_EXPLICIT_PROOF_SUPPLEMENT']})
st=manifest.stat();entries.append({'source_path':str(manifest.resolve()),'restore_relative_path':str(manifest.resolve().relative_to(ROOT)),'bytes':st.st_size,'mtime_ns':st.st_mtime_ns,'sha256':expected,'tables':[],'roles':['D_FROZEN_34_FILE_MANIFEST']});assert len({x['source_path'] for x in entries})==35
receipt,wrote=pack_one(entries,O,'D_restore_runtime_v1',expected);assert receipt['bytes']<=80*1024**2
assert sha(manifest)==expected
with tarfile.open(receipt['path'],'r:') as tf:headers=[(m.name,m.size) for m in tf]
assert headers==[(e['restore_relative_path'],e['bytes']) for e in entries]
out={'status':'D_FROZEN_RUNTIME_SUPPLEMENT_LOCAL_PENDING_CONTROLLER_C','package_id':'D_restore_runtime_v1','path':receipt['path'],'bytes':receipt['bytes'],'sha256':receipt['sha256'],'member_count':35,'frozen_D_files':34,'D_manifest_sha256':expected,'source_member_manifest':entries,'receipt_path':str(O/'D_restore_runtime_v1.json'),'receipt_sha256':sha(O/'D_restore_runtime_v1.json'),'not_in_original85':True,'not_in_4555_closure':True,'recursive_globs':0,'WIP_unlisted_included':0,'upload_by_A':False,'restoration_or_research_acceptance':'No new claim; D/C acceptance separately applies','new_archive_created':wrote}
(O/'runtime_delivery.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:out[k] for k in ['status','bytes','sha256','member_count','D_manifest_sha256']},ensure_ascii=False))
