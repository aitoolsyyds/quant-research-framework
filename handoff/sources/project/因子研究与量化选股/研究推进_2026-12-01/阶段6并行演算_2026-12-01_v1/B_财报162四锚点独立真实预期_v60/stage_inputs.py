"""Read the eight approved inputs once into a content-bound local QA checkpoint."""
from hashlib import sha256
import json
from pathlib import Path
import os
import shutil
import sys
from zoneinfo import ZoneInfo
from datetime import datetime
import pyarrow as pa
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
N=H.parent
C=N/'D_财报162真实供给候选_v58/proposed_real_call_contract.json'
C_SHA='d5abeb061ef0df67a8e4788d691bfaf67432bb11f492340b54bc5bdd0b891104'
PINS={'facts':N/'D_财报四锚点事实质量物化_v57/run_v1','refs':N/'D_财报四锚点真实键恢复_v55/run_v2'}


def sha(b): return sha256(b).hexdigest()


def save(path, data):
    assert not path.exists()
    raw=data if isinstance(data,bytes) else (json.dumps(data,ensure_ascii=False,indent=2)+'\n').encode()
    tmp=path.with_name(path.name+'.partial')
    with tmp.open('xb') as out:
        out.write(raw);out.flush();os.fsync(out.fileno())
    tmp.rename(path)


def main():
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    assert not (H/'checkpoint_started.json').exists() and shutil.disk_usage(H).free >= (8<<30)+(32<<20)
    raw=C.read_bytes()
    assert sha(raw)==C_SHA
    contract=json.loads(raw)
    specs=[*contract['physical_inputs'],*contract['reference_inputs']]
    approved={Path(x['path']):x for x in specs}
    assert len(specs)==len(approved)==8 and sum(x['bytes'] for x in specs)==1_403_273
    assert {p.parent for p in approved}==set(PINS.values())
    meta={}
    for path,pin in approved.items():
        assert path.resolve()==path and path.stat().st_size==pin['bytes']
        s=path.stat()
        meta[path]=(s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns)
    opened=[]
    control={C}
    root=N.parents[1]
    def audit(event,args):
        if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
            return
        p=Path(os.fsdecode(args[0])).resolve()
        if not p.is_relative_to(root) or p.is_relative_to(H):
            return
        if p in control:
            return
        assert p in approved and p not in opened, str(p)
        opened.append(p)
    sys.addaudithook(audit)
    save(H/'checkpoint_started.json',dict(pid=os.getpid(),clock=datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),
         exact_bytes=1403273,contract_sha256=C_SHA,source_replay_not_allowed=True))
    folder=H/'checked_inputs'
    folder.mkdir()
    result=[]
    for p,pin in approved.items():
        b=p.read_bytes()
        post=p.stat(); assert (post.st_dev,post.st_ino,post.st_size,post.st_mtime_ns)==meta[p]
        assert len(b)==pin['bytes'] and sha(b)==pin['sha256']
        shape=None
        if p.suffix=='.parquet':
            assert b[:4]==b[-4:]==b'PAR1'
            t=pq.ParquetFile(pa.BufferReader(b))
            shape=dict(rows=t.metadata.num_rows,row_groups=t.num_row_groups,schema={f.name:str(f.type) for f in t.schema_arrow})
            assert shape==contract['schemas'][p.name] and shape['rows']==722
        elif p.suffix=='.gz':
            assert b.startswith(b'\x1f\x8b')
        elif p.suffix in {'.json','.ndjson'}:
            assert json.loads(b.splitlines()[0]) if p.suffix=='.ndjson' else bool(json.loads(b))
        save(folder/p.name,b)
        row=dict(name=p.name,original_path=str(p),bytes=len(b),sha256=sha(b),schema=shape)
        save(folder/(p.name+'.verified.json'),row)
        result.append(row)
    assert len(opened)==8 and set(opened)==set(approved)
    save(H/'checkpoint_complete.json',dict(status='EXACT_8_INPUTS_ONE_ORIGINAL_OPEN_EACH',pid=os.getpid(),
         original_bytes=sum(z['bytes'] for z in result),contract_sha256=C_SHA,files=result))
    print(json.dumps(dict(status='EXACT_CHECKPOINT_COMPLETE',pid=os.getpid(),bytes=sum(z['bytes'] for z in result),original_opens=len(opened))))


if __name__=='__main__':
    main()
