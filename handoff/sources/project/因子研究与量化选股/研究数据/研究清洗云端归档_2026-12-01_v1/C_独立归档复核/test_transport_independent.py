"""Independent public/artificial fixtures calling A's exact transport functions."""
from pathlib import Path
import hashlib,io,json,sys,tarfile
sys.dont_write_bytecode=True
HERE=Path(__file__).resolve().parent
T=HERE.parent/'A_有效数据归档/transport_chunks_v1'
sys.path.insert(0,str(T))
from transport import split_file,reassemble,safe_extract
F=HERE/'transport_artificial_fixture_v1'
if F.exists():raise FileExistsError('preserve existing fixture attempt')
F.mkdir();results=[]
source=F/'artificial.tar';body=bytes(range(251))*79;source.write_bytes(body)
spec={'package_id':'ARTIFICIAL','path':str(source),'bytes':len(body),'sha256':hashlib.sha256(body).hexdigest(),'mtime_ns':source.stat().st_mtime_ns}
r,_=split_file(spec,F/'pieces',limit=8192);paths=[Path(c['path'])for c in r['chunks']]
assert len(paths)==3
out=reassemble(r,paths,F/'ordered.tar');assert out.read_bytes()==body;results.append('ordered exactreassembly PASS')
def rejected(name,fn):
 try:fn();raise AssertionError('not rejected: '+name)
 except (ValueError,FileExistsError):results.append(name+' REJECTED')
rejected('wrong order',lambda:reassemble(r,list(reversed(paths)),F/'wrongorder.tar'))
rejected('missing piece',lambda:reassemble(r,paths[:-1],F/'missing.tar'))
rejected('existing output',lambda:reassemble(r,paths,out))
corrupt=F/'corrupt';corrupt.mkdir();badpaths=[]
for i,p in enumerate(paths):
 b=bytearray(p.read_bytes())
 if i==1:b[2]^=1
 q=corrupt/p.name;q.write_bytes(b);badpaths.append(q)
rejected('same size corrupt piece',lambda:reassemble(r,badpaths,F/'corrupt_output.tar'))
assert not(F/'corrupt_output.tar').exists() and (F/'corrupt_output.tar.pending').exists()
wrong={**r,'original_sha256':'0'*64};rejected('wrong original tar SHA',lambda:reassemble(wrong,paths,F/'bad_original.tar'))
assert not(F/'bad_original.tar').exists()
# Plain successful extraction and two unsafe-header cases use only authored bytes.
tar=F/'safe.tar'
with tarfile.open(tar,'w')as tf:
 info=tarfile.TarInfo('folder/public_fixture.txt');payload=b'artificial public fixture\n';info.size=len(payload);tf.addfile(info,io.BytesIO(payload))
safe_extract(tar,F/'safe_extract');assert(F/'safe_extract/folder/public_fixture.txt').read_bytes()==payload;results.append('safe ordinary extraction PASS')
for kind in ['traversal','symlink']:
 tar=F/(kind+'.tar')
 with tarfile.open(tar,'w')as tf:
  info=tarfile.TarInfo('../escaped.txt'if kind=='traversal'else'link')
  if kind=='symlink':info.type=tarfile.SYMTYPE;info.linkname='/tmp/escape'
  else:info.size=1
  tf.addfile(info,io.BytesIO(b'x')if kind=='traversal'else None)
 rejected(kind+' header',lambda:safe_extract(tar,F/(kind+'_extract')))
report={'status':'PASS_INDEPENDENT_ARTIFICIAL_TRANSPORT_FIXTURES','checks':results,'code_sha256':hashlib.sha256((T/'transport.py').read_bytes()).hexdigest(),'production_source_reads':0,'artificial_fixture_bytes':len(body),'failed_pending_preserved':True}
(HERE/'transport_artificial_fixture_result.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(json.dumps(report,ensure_ascii=False,indent=2))
