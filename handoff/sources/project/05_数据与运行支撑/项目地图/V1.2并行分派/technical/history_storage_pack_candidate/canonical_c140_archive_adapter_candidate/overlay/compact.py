"""Native-scoped shared content and reversible C140 dictionaries."""
from hashlib import sha256
import json
from pathlib import Path

import pyarrow as pa

HISTORIES=('first_range_branches','second_range_certificates')
ASSETS=pa.schema([('id',pa.string()),('kind',pa.string()),('wire',pa.binary())])
REFS=pa.schema([('wire',pa.binary())])


def need(ok,reason):
    if not ok:
        raise ValueError(reason)


def identity(kind,raw):
    return sha256(kind.encode()+b'\0'+raw).hexdigest()


class Book:
    def __init__(self,codec):
        self.codec=codec
        self.items={}
        self.groups={}
        self.pending=[]

    def add(self,k,value):
        raw=self.codec.wire(value)
        ref=identity(k,raw)
        if ref not in self.items:
            self.items[ref]=(k,value)
            self.pending.append(dict(id=ref,kind=k,wire=raw))
            if type(value) is list:
                stamp=self.stamp(k,value)
                self.groups.setdefault((k,stamp),[]).append(ref)
        return ref

    def import_assets(self,rows):
        need(not self.pending,'ASSET_IMPORT_WITH_PENDING')
        for row in rows:
            raw=row['wire']
            value=json.loads(raw)
            need(row['id']==identity(row['kind'],raw) and row['id'] not in self.items
                 and raw==self.codec.wire(value),'ASSET_CONTENT_AND_UNIQUE_ID')
            self.add(row['kind'],value)
        self.pending=[]

    def stamp(self,kind,seq):
        if not seq:
            return b''
        return self.codec.wire(seq[0][0] if kind=='path' else seq[0])

    def prefix(self,k,seq):
        exact=identity(k,self.codec.wire(seq))
        if exact in self.items:
            return [exact,len(seq),None]
        stamp=self.stamp(k,seq)
        # Group-local effort is bounded. Fallback stores the whole exact value.
        refs=self.groups.get((k,stamp),[])[-32:]
        for ref in reversed(refs):
            full=self.items[ref][1]
            n=len(seq)
            if not n<=len(full):
                continue
            if self.codec.wire(full[:n])==self.codec.wire(seq):
                return [ref,n,None]
            if (k=='path' and n and full[n-1][0]==seq[-1][0]
                    and full[n-1][1]>seq[-1][1] and full[:n-1]==seq[:-1]):
                return [ref,n,seq[-1][1]]
        return [self.add(k,seq),len(seq),None]

    def get(self,ref,kind):
        need(ref in self.items and self.items[ref][0]==kind,'TYPED_NATIVE_ASSET_REFERENCE')
        return self.items[ref][1]

    def restore(self,link,kind):
        ref,limit,tail=link
        seq=self.get(ref,kind)
        need(type(seq) is list and type(limit) is int and 0<=limit<=len(seq),'ASSET_PREFIX_LENGTH')
        result=seq[:limit]
        if tail is not None:
            need(kind=='path' and result and type(tail) is int and 0<tail<result[-1][1],'ASSET_PATH_TAIL')
            result[-1]=[result[-1][0],tail]
        return result

    def pack(self,tables):
        evidence=[]
        paths=[]
        for raw in tables.pop('evidence')['wire'].to_pylist():
            value=json.loads(raw)
            need(self.codec.wire(value)==raw,'INPUT_C140_EVIDENCE_WIRE')
            seed=self.add('seed',value.pop('seed_identity')) if type(value.get('seed_identity')) is dict else None
            cert=value.get('certificate')
            links={k:self.prefix(k,cert.pop(k)) for k in HISTORIES
                   if type(cert) is dict and type(cert.get(k)) is list}
            evidence.append(dict(wire=self.codec.wire([value,seed,links])))
        for row in tables.pop('paths').to_pylist():
            spans=[list(x) for x in zip(row['starts'],row['lengths'],strict=True)]
            paths.append(dict(wire=self.codec.wire(self.prefix('path',spans))))
        additions=self.pending
        self.pending=[]
        return tables | dict(evidence_refs=pa.Table.from_pylist(evidence,schema=REFS),
                             path_refs=pa.Table.from_pylist(paths,schema=REFS),
                             shared=pa.Table.from_pylist(additions,schema=ASSETS))

    def expand(self,tables):
        ev=tables.pop('evidence_refs')
        links=tables.pop('path_refs')
        assets=tables.pop('shared')
        need(ev.schema.equals(REFS) and links.schema.equals(REFS) and assets.schema.equals(ASSETS),'COMPACT_APACHE_SCHEMA')
        ev_out=[]
        path_out=[]
        for raw in ev['wire'].to_pylist():
            value,seed,certs=json.loads(raw)
            if seed is not None:
                need('seed_identity' not in value,'SEED_REF_COLLISION')
                value['seed_identity']=self.get(seed,'seed')
            for field,link in certs.items():
                need(field in HISTORIES and isinstance(value.get('certificate'),dict)
                     and field not in value['certificate'],'CERT_REF_COLLISION')
                value['certificate'][field]=self.restore(link,field)
            ev_out.append(dict(wire=self.codec.wire(value)))
        for raw in links['wire'].to_pylist():
            runs=self.restore(json.loads(raw),'path')
            path_out.append(dict(starts=[x[0] for x in runs],lengths=[x[1] for x in runs]))
        return tables | dict(evidence=self.codec.pack('evidence',ev_out),paths=self.codec.pack('paths',path_out))


def read_committed(codec,commit,folder,book,window,*,absorb,visit=None,archive=None):
    pins=commit['tables']
    refs={}
    need(sum(p['bytes'] for p in pins.values())<=128<<20,'COMPACT_ENCODED_PARTITION_CAP')
    expected_names={'facts','clock','contract','envelope','evidence_refs','path_refs','shared'}
    need(set(pins)==expected_names,'COMPACT_EXACT_MEMBER_SET')
    for k,p in pins.items():
        path=Path(p['path'])
        need(path==folder/(k+'.parquet') and (archive is not None or path.resolve()==path),
             'COMPACT_MEMBER_PATH')
        refs[k]=p
    import pyarrow.parquet as pq
    opened={}
    declared=window.arrow_bytes
    for k,p in refs.items():
        path=Path(p['path'])
        if archive is None:
            need(type(p['bytes']) is int and 0<=p['bytes']<=128<<20 and
                 path.stat().st_size==p['bytes'],'COMPACT_STAT_BEFORE_BODY')
            with path.open('rb') as f:
                raw=f.read(p['bytes']+1)
        else:
            raw=archive.read(p,128<<20)
        need(len(raw)==p['bytes'] and sha256(raw).hexdigest()==p['sha256'],'COMPACT_MEMBER_PIN')
        reader=pq.ParquetFile(pa.BufferReader(raw),pre_buffer=False)
        declared+=sum(reader.metadata.row_group(i).total_byte_size for i in range(reader.num_row_groups))
        opened[k]=reader
    need(declared<=128<<20,'COMPACT_PREDECODE_FOOTER_CAP')
    tables={k:r.read(use_threads=False) for k,r in opened.items()}
    for reader in opened.values():
        reader.close()
    if absorb:
        book.import_assets(tables['shared'].to_pylist())
    out=book.expand(tables)
    need(sum(t.nbytes for t in out.values())+window.arrow_bytes<=128<<20,'COMPACT_EXPANDED_ARROW_CAP')
    count=0
    h=sha256()
    keys=set()
    states={}
    for row in codec.decode(out,window):
        key=tuple(row[x] for x in codec.KEY)
        need(key not in keys,'COMPACT_DUPLICATE_KEY')
        keys.add(key)
        states[row['status']]=states.get(row['status'],0)+1
        h.update(codec.fiscal.line(row))
        if visit is not None:
            visit(row)
        count+=1
    need(count==commit['keys'] and h.hexdigest()==commit['canonical'] and states==commit['states'],
         'COMPACT_FULL_WIRE_OR_COUNT_DRIFT')
    return keys,states
