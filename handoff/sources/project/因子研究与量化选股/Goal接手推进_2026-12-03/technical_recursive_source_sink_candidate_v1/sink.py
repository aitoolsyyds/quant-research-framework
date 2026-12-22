"""Fresh per-source canonical gzip, ready manifests only; never production COMMIT."""
from pathlib import Path
from hashlib import sha256
import gzip,json,os,uuid

def need(ok,label):
    if not ok:raise ValueError(label)
def pin(path):
    path=Path(path).resolve();h=sha256();n=0
    with path.open('rb')as f:
        for block in iter(lambda:f.read(1<<20),b''):n+=len(block);h.update(block)
    return dict(path=str(path),bytes=n,sha256=h.hexdigest())
def save(path,value):
    with path.open('x')as f:json.dump(value,f,indent=2)
    return pin(path)
class SourceSink:
    def __init__(self,codec,root,expected):
        self.c=codec;self.root=Path(root);self.root.mkdir();self.expected=frozenset(expected);self.seen=set();self.entries=[]
    def __call__(self,sid,day,rows):
        wanted={k for k in self.expected if k[0]==day and k[2]==sid}
        keys={tuple(r[k]for k in self.c.KEY)for r in rows}
        need(wanted and keys==wanted and len(keys)==len(rows)and not keys.intersection(self.seen),'EXACT_ONCE_FULL_SOURCE_COMPONENTS')
        name=day+'_'+sha256(sid.encode()).hexdigest();dest=self.root/(name+'.jsonl.gz');need(not dest.exists()and not(self.root/(name+'.READY.json')).exists(),'NO_SOURCE_OVERWRITE');draft=self.root/('.pending_'+uuid.uuid4().hex);h=sha256();raw=sha256();n=0
        with draft.open('xb')as f:
            with gzip.GzipFile(fileobj=f,mode='wb',mtime=0)as z:
                for row in sorted(rows,key=lambda r:tuple(r[k]for k in self.c.KEY)):
                    line=self.c.fiscal.line(row);z.write(line);h.update(line);raw.update(self.c.wire([list(tuple(row[k]for k in self.c.KEY)),row['status'],self.c.raw_payload(row)]));n+=len(line)
        count=0;back=sha256();backraw=sha256();previous=None;seen=set()
        with gzip.open(draft,'rb')as f:
            for line in f:
                row=json.loads(line);key=tuple(row[k]for k in self.c.KEY);need(self.c.fiscal.line(row)==line and key in keys and key not in seen and(previous is None or previous<key),'SOURCE_COMPLETE_CANONICAL_READBACK');seen.add(key);previous=key;back.update(line);backraw.update(self.c.wire([list(key),row['status'],self.c.raw_payload(row)]));count+=1
        need(seen==keys and count==len(rows)and back.hexdigest()==h.hexdigest()and backraw.hexdigest()==raw.hexdigest(),'SOURCE_CRC_RAWBITS_FULL_WIRE');os.link(draft,dest);draft.unlink();entry=dict(source_id=sid,day=day,keys=sorted(map(list,keys)),rows=count,wire_bytes=n,canonical=h.hexdigest(),rawbits_digest=raw.hexdigest(),spool=pin(dest),partial_source_only=True,producer_success=False,formal_credit=0);ready=save(self.root/(name+'.READY.json'),entry);self.entries.append(dict(ready=ready,source_id=sid,day=day,spool=entry['spool']));self.seen.update(keys)
    def finish(self,producer_metadata=None):
        need(self.seen==self.expected,'FULL_EXPECTED_SOURCE_UNION_REQUIRED')
        return save(self.root/'SOURCE_SINK_READY.json',dict(status='COMPLETE_CANONICAL_SOURCE_SINK_NOT_PRODUCTION_COMMIT',entries=self.entries,keys=len(self.seen),producer_metadata=producer_metadata,formal_credit=0))
