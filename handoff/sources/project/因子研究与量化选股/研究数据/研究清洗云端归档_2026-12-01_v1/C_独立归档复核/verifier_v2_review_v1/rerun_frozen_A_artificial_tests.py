import sys
sys.dont_write_bytecode=True
sys.path.insert(0,'/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究数据/研究清洗云端归档_2026-12-01_v1/A_有效数据归档/verifier')
from pathlib import Path
import json,hashlib,tarfile,io,tempfile,os
import restore_transport_v2 as v
H=Path(__file__).resolve().parent
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
checks=[]
with tempfile.TemporaryDirectory(prefix='verifier_fixture_',dir=H) as t:
 base=Path(t);counter=[0]
 def fixture(label,rel='safe/member.parquet',bad_hash=False,bad_mtime=False,duplicate=False):
  counter[0]+=1;p=base/(label+str(counter[0]));p.mkdir();objects=p/'objects';objects.mkdir();tar=objects/'test.tar';ns=1796045371342291821;data=b'fixture not market data\x00NA\n0\n-2'*50000
  with tarfile.open(tar,'w',format=tarfile.PAX_FORMAT) as tf:
   for i in range(2 if duplicate else 1):
    info=tarfile.TarInfo(rel);info.size=len(data);info.mtime=ns//10**9;info.pax_headers={'mtime':str(ns//10**9)+'.'+str(ns%10**9).zfill(9)};tf.addfile(info,io.BytesIO(data))
  r={'package_id':label,'bytes':tar.stat().st_size,'sha256':sha(tar),'closure_sha256':'fixture-closure','members':[{'restore_relative_path':rel,'bytes':len(data),'sha256':'0'*64 if bad_hash else hashlib.sha256(data).hexdigest(),'mtime_ns':ns+1 if bad_mtime else ns}]};rp=p/'original_receipt.json';rp.write_text(json.dumps(r));m={'packages':[{'package_id':label,'original_bytes':r['bytes'],'original_sha256':r['sha256'],'closure_sha256':r['closure_sha256'],'original_receipt_sha256':sha(rp),'transport_kind':'DIRECT_EXISTING_TAR_NO_COPY','objects':[{'name':'test.tar','bytes':r['bytes'],'sha256':r['sha256']}]}]};mp=p/'transport.json';mp.write_text(json.dumps(m));v.ACCEPTED_TRANSPORT_SHA=sha(mp)
  return {'manifest_path':mp,'manifest_sha':sha(mp),'package_id':label,'original_receipt':rp,'receipt_sha':sha(rp),'objects_dir':objects,'project_root':base/'project','output_receipt':p/'verified.json','work_dir':p/'attempts'},ns,data
 def reject(label,kwargs,exception=ValueError):
  try:v.verify_extract(**kwargs)
  except exception:assert not Path(kwargs['output_receipt']).exists();checks.append(label+' rejected; no verified receipt')
  else:raise AssertionError(label+' accepted')
 kw,ns,data=fixture('positive');r=v.verify_extract(**kw);out=Path(r['project_root'])/'safe/member.parquet';assert out.read_bytes()==data and out.stat().st_mtime_ns==ns and out.stat().st_nlink==1;assert r['coverage']['status']=='PARTIAL_PACKAGE_SET' and r['actual_cloud_origin_verified'] is False;checks.append('actual streamed member/bytes/hash + exact nsmtime + fresh file + partial D-compatible receipt')
 # Same verified package receipt may aggregate, never invent unextracted members.
 ag=base/'aggregate.json';ar=v.aggregate([(kw['output_receipt'],sha(Path(kw['output_receipt'])))],kw['project_root'],ag);assert len(ar['files'])==1;checks.append('single actual receipt aggregation rehashes restored member/mtime')
 try:v.aggregate([(kw['output_receipt'],sha(Path(kw['output_receipt'])))]*2,kw['project_root'],base/'duplicate_aggregate.json')
 except ValueError:checks.append('duplicate aggregate relative path rejected')
 else:raise AssertionError('duplicate receipt accepted')
 bad=dict(kw,output_receipt=base/'second_receipt.json');reject('existing extracted file not recertified',bad)
 kw2,_,_=fixture('bad_member',rel='bad/member.parquet',bad_hash=True);reject('member SHA mismatch after valid packageSHA',kw2)
 kw3,_,_=fixture('bad_mtime',rel='bad/mtime.parquet',bad_mtime=True);reject('receipt mtime inconsistent with tar exact PAX',kw3)
 kw4,_,_=fixture('duplicate_tar',rel='duplicate/x',duplicate=True);reject('duplicate tar path',kw4)
 kw5,_,_=fixture('traversal',rel='../escape');reject('traversal receipt path',kw5)
 kw6,_,_=fixture('missing',rel='missing/y');(Path(kw6['objects_dir'])/'test.tar').unlink();reject('undownloaded object absent',kw6)
 kw7,_,_=fixture('hardlink',rel='linked/x');target=Path(kw7['project_root'])/'linked/x';target.parent.mkdir(parents=True);os.link(out,target);reject('preexisting source hardlink output',kw7);target.unlink()
 kw8,_,_=fixture('precision_loss',rel='precision/x');old=v.os.utime
 def truncate(path,*,ns,follow_symlinks=False):return old(path,ns=(ns[0]//10**9*10**9,ns[1]//10**9*10**9),follow_symlinks=follow_symlinks)
 try:v.os.utime=truncate;reject('filesystem ns precision loss',kw8)
 finally:v.os.utime=old
 kw9,_,_=fixture('wrong_pin',rel='pin/x');bad=dict(kw9,receipt_sha='0'*64);reject('untrusted original receipt SHA',bad)
 kw10,_,_=fixture('package_mismatch',rel='pkg/x');tar=Path(kw10['objects_dir'])/'test.tar';b=tar.read_bytes();tar.write_bytes(bytes([b[0]^1])+b[1:]);reject('corrupt original tar before any extraction',kw10)
 # Two packages under the same trusted manifest, including actual chunk path.
 a1,_,_=fixture('multiA',rel='multi/a.parquet');a2,_,_=fixture('multiB',rel='multi/b.parquet')
 m1=json.loads(Path(a1['manifest_path']).read_text());m2=json.loads(Path(a2['manifest_path']).read_text());part=m2['packages'][0];tar=Path(a2['objects_dir'])/'test.tar';payload=tar.read_bytes();chunks=[]
 for index,offset in enumerate(range(0,len(payload),65536),1):
  data=payload[offset:offset+65536];name=f'multiB.part{index:04d}';(Path(a2['objects_dir'])/name).write_bytes(data);chunks.append({'index':index,'offset':offset,'name':name,'bytes':len(data),'sha256':hashlib.sha256(data).hexdigest()})
 part.pop('objects');part['chunks']=chunks;part['transport_kind']='CONTIGUOUS_TAR_BYTE_CHUNKS';combined=base/'combined_transport.json';combined.write_text(json.dumps({'packages':m1['packages']+m2['packages']}));pin=sha(combined);v.ACCEPTED_TRANSPORT_SHA=pin
 for kwx in [a1,a2]:kwx.update(manifest_path=combined,manifest_sha=pin,project_root=base/'multi_project')
 ra=v.verify_extract(**a1);rb=v.verify_extract(**a2);rr=v.aggregate([(a1['output_receipt'],sha(Path(a1['output_receipt']))),(a2['output_receipt'],sha(Path(a2['output_receipt'])))],a1['project_root'],base/'multi_verified.json');assert len(rr['files'])==2;checks.append('two actual extracted packages aggregate, chunkSHA->originalSHA->memberSHA path exercised')
 # Execute D unchanged pure interface function on actual verified synthetic >1MiB members.
 import ast
 dpath=H.parent.parent/'D_数据库恢复准备/restore.py';tree=ast.parse(dpath.read_text());node=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='verify_input_set');namespace={'Path':Path,'digest':sha};exec(compile(ast.Module(body=[node],type_ignores=[]),str(dpath),'exec'),namespace)
 required=[{'source':'DO_NOT_READ_ORIGINAL_SOURCE','relative':e['relative'],'bytes':e['bytes'],'mtime_ns':e['mtime_ns'],'sha256':e['sha256']} for e in rr['files']];result=namespace['verify_input_set'](required,Path(rr['project_root']),False,rr);assert result['large_inputs']=='PINNED_EXTRACTION_RECEIPT_PACKAGE_AND_MEMBER_CHECKS';checks.append('D unchanged verify_input_set accepts exact synthetic receipt/member nsmtime; not whole D production acceptance')
 damaged=dict(a2,project_root=base/'damage_project',output_receipt=base/'damage_receipt.json');first=Path(a2['objects_dir'])/chunks[0]['name'];bad=first.read_bytes();first.write_bytes(bytes([bad[0]^1])+bad[1:]);reject('same-size corrupt fragment before original tar exposure',damaged)
report={'status':'PASS_ARTIFICIAL_MEMBER_VERIFIER_V2','checks':checks,'count':len(checks),'production_package_extractions':0,'cloud_origin_verified':False,'fixture_trust_pin':'test process injects synthetic manifestSHA; shipped CLI is hard-pinned to accepted production transportSHA','D_full_dependency_gate_changed':False}
(H/'fixture_validation.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(json.dumps(report,ensure_ascii=False))
