from pathlib import Path
import json,hashlib,tarfile,tempfile,os
from pack import pack_one
HERE=Path(__file__).resolve().parent
with tempfile.TemporaryDirectory(prefix='archive_fixture_',dir=HERE) as t:
 r=Path(t);src=r/'source';src.mkdir();out=r/'pack';entries=[]
 for name,data in [('空值NA.txt',b'NA\n0\n-2\n'),('opaque.bin',bytes(range(256))*10000),('empty.txt',b'')]:
  p=src/name;p.write_bytes(data);st=p.stat();entries.append({'source_path':str(p),'restore_relative_path':'fixture/'+name,'bytes':st.st_size,'mtime_ns':st.st_mtime_ns,'sha256':hashlib.sha256(data).hexdigest()})
 a,new=pack_one(entries,out,'fixture','fake-closure');assert new and a['source_stream_passes']==1
 with tarfile.open(a['path']) as tf:
  for m,e in zip(tf,entries):assert tf.extractfile(m).read()==Path(e['source_path']).read_bytes()
 b,new=pack_one(entries,out,'fixture','fake-closure');assert not new and a==b
 bad=[dict(entries[0],sha256='0'*64)]
 try:pack_one(bad,out,'bad_hash','fake-closure')
 except RuntimeError:pass
 else:raise AssertionError('bad hash accepted')
 assert (out/'bad_hash.tar.pending').exists() and not(out/'bad_hash.json').exists()
 changed=[dict(entries[0],mtime_ns=entries[0]['mtime_ns']-1)]
 try:pack_one(changed,out,'drift','fake-closure')
 except RuntimeError:pass
 else:raise AssertionError('changed source accepted')
report={'status':'PASS_ARTIFICIAL_ARCHIVE_MECHANICS_ONLY','cases':['unicode path/raw NA/zero/negative/empty preserved','SHA matched during stream','byte-exact extraction','resume existing receipt no source read','hash mismatch retained pending not committed','source stat drift rejected'],'fact_calculations':0}
(HERE/'fixture_validation.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(json.dumps(report,ensure_ascii=False))
