"""Price wire: A71 float bits, D107 envelopes and one ordered shared locator window."""
from hashlib import sha256
import json
from pathlib import Path
import os
from types import ModuleType

import pyarrow as pa
import pyarrow.parquet as pq

NUM=Path(__file__).resolve().parents[1]
VERSION='PRICE265_TYPED_SHARED_WINDOW_V1'
UPSTREAM={
 'A_月度61无损存储校准_v71/codec.py':'27b813f19f62cf3bf50e87cf83500169f06b4a00aada2d533a6b7aff6e9b7fe1',
 'D_财报共享依赖列式存储校准_v107/fiscal_codec.py':'15ff8e5be0e9cdf5e76b4e0e33ee2c957dfbe761bdf9f7501b1f87fc96db9ebc'}


def pinned_code(member, digest):
    path=NUM/member
    raw=path.read_bytes()
    if sha256(raw).hexdigest()!=digest:
        raise ValueError('EXACT_UPSTREAM_CODE')
    mod=ModuleType(path.stem)
    mod.__file__=str(path)
    exec(compile(raw,str(path),'exec'),vars(mod))
    return mod


monthly,fiscal=(pinned_code(k,v) for k,v in UPSTREAM.items())
wire=fiscal.wire
need=fiscal.require
Intern=fiscal.Intern
KEY=('period_id','security_id','source_id','component_id')
CONTRACT=('source_version','project_version','route_id','parameters','raw_kind','scalar_kind',
          'unit','output_unit','unit_basis','input_basis','input_role_units','history_profile','origin','input_frequency','score_frequency')
CLOCK=('observation_endpoint','signal_available_at','latest_input_available_at',
       'qualification_asof_at','actual_available_at','actual_published_at')
EVIDENCE=('seed_identity','certificate','reason_codes','prefix_bars')
EXTRACTED=frozenset(KEY+CONTRACT+CLOCK+EVIDENCE+('raw','status','dependency_locators'))
INDEX=pa.uint32()
ARROW_READ_CAP=256<<20
SCHEMAS={
 'window':pa.schema([('security_id',pa.string()),('locator',pa.string())]),
 'facts':pa.schema([*( (x,pa.string()) for x in KEY),('status',pa.string()),('raw_tag',pa.uint8()),
          ('raw_bits',pa.uint64()),('raw_integer',pa.int64()),('deps_tag',pa.uint8()),('path',INDEX),
          ('contract',INDEX),('clock',INDEX),('evidence',INDEX),('envelope',INDEX)]),
 'paths':pa.schema([('starts',pa.list_(INDEX)),('lengths',pa.list_(INDEX))]),
 **{x:pa.schema([('wire',pa.binary())]) for x in ('contract','clock','evidence','envelope')}}


def pack(name, rows):
    return pa.Table.from_pylist(rows,schema=SCHEMAS[name])


def indexed(rows,i):
    need(type(i) is int and 0<=i<len(rows),'INDEX_OUT_OF_BOUNDS')
    return rows[i]


def exact_fields(row,names):
    return {k:row[k] for k in names if k in row}


def window(native_atoms):
    atoms=Intern()
    for sid,locators in sorted(native_atoms.items()):
        need(type(sid) is str and bool(sid),'WINDOW_NATIVE_KEY')
        for x in locators:
            need(type(x) is str,'WINDOW_ATOM_IS_STRING')
            atoms.add((sid,x))
    return pack('window',[dict(security_id=sid,locator=v) for sid,v in atoms.rows])


def raw_payload(row):
    x=row.get('raw')
    if x is None:
        return int('raw' in row),None,None
    if type(x) is float:
        return 2,monthly.fbits(x),None
    need(type(x) is int and -(1<<63)<=x<(1<<63),'RAW_INT64_OR_FLOAT64')
    return 3,None,x


class Window:
    """Stable native-coordinate IDs. A committed year binds the exact encoded window hash."""
    def __init__(self, table):
        need(table.schema.equals(SCHEMAS['window']),'WINDOW_SCHEMA')
        self.arrow_bytes=table.nbytes
        self.coordinates=table.to_pylist()
        self.ids={(x['security_id'],x['locator']):i for i,x in enumerate(self.coordinates)}
        need(len(self.ids)==len(self.coordinates) and all(type(x['locator']) is str and x['security_id'] for x in self.coordinates),
             'UNIQUE_EXACT_WINDOW_ATOMS')

    def spans(self, sid, locators):
        indexes=[]
        for loc in locators:
            n=self.ids.get((sid,loc))
            need(n is not None,'ATOM_NOT_IN_NATIVE_WINDOW')
            if indexes and indexes[-1][0]+indexes[-1][1]==n:
                indexes[-1][1]+=1
            else:
                indexes.append([n,1])
        return tuple(tuple(x) for x in indexes)

    def expand(self, sid, starts, lengths):
        ordered=[]
        for start,length in zip(starts,lengths,strict=True):
            need(type(start) is type(length) is int and 0<=start<start+length<=len(self.coordinates),
                 'EXACT_ORDERED_SPAN_BOUND')
            for i in range(start,start+length):
                coordinate=self.coordinates[i]
                need(coordinate['security_id']==sid,'EXACT_NATIVE_WINDOW_REFERENCE')
                ordered.append(coordinate['locator'])
        return ordered


def encode(rows, locators):
    data=[]
    books={name:Intern() for name in ('contract','clock','evidence','envelope','paths')}
    titles=dict(contract=CONTRACT,clock=CLOCK,evidence=EVIDENCE)
    keys=set()
    canonical=sha256()
    for row in rows:
        key=tuple(row[x] for x in KEY)
        need(all(type(k) is str for k in key) and key not in keys,'UNIQUE_PRICE_WIRE_KEY')
        keys.add(key)
        status=row['status']
        need(status in ('FINITE','SOURCE_NULL','HELD'),'PRICE_PRODUCER_STATE')
        typ,bits,integer=raw_payload(row)
        need((typ>=2)==(status=='FINITE'),'RAW_STATUS_TYPE')
        atoms=row.get('dependency_locators')
        path=None
        tag=int('dependency_locators' in row)
        if atoms is not None:
            need(type(atoms) is list and all(type(x) is str for x in atoms),'ORDERED_LOCATOR_STRING_PATH')
            tag=2
            path=books['paths'].add(locators.spans(key[1],atoms))
        fact=dict(zip(KEY,key,strict=True),status=status,raw_tag=typ,raw_bits=bits,raw_integer=integer,
                  deps_tag=tag,path=path)
        for name,names in titles.items():
            fact[name]=books[name].add(wire(exact_fields(row,names)))
        fact['envelope']=books['envelope'].add(wire({k:v for k,v in row.items() if k not in EXTRACTED}))
        data.append(fact)
        canonical.update(fiscal.line(row))
    tables={'facts':pack('facts',data)}
    for k,book in books.items():
        if k=='paths':
            tables[k]=pack(k,[dict(starts=[x[0] for x in spans],lengths=[x[1] for x in spans]) for spans in book.rows])
        else:
            tables[k]=pack(k,[dict(wire=b) for b in book.rows])
    return tables,canonical.hexdigest()


def decode(tables, locators):
    need(set(tables)==set(SCHEMAS)-{'window'},'EXACT_PRICE_TABLE_SET')
    for k,table in tables.items():
        need(table.schema.equals(SCHEMAS[k]),'INEXACT_SCHEMA '+k)
    names=dict(contract=CONTRACT,clock=CLOCK,evidence=EVIDENCE,envelope=None)
    support={name:tables[name].to_pylist() for name in names}
    paths=tables['paths'].to_pylist()
    seen=set()
    for batch in tables['facts'].to_batches(max_chunksize=4096):
        for record in batch.to_pylist():
            key=tuple(record[x] for x in KEY)
            need(all(type(k) is str for k in key) and key not in seen,'EXACT_STORED_KEYS')
            seen.add(key)
            row={x:record[x] for x in (*KEY,'status')}
            for name,allowed in names.items():
                x=json.loads(indexed(support[name],record[name])['wire'])
                need(type(x) is dict and not set(x).intersection(row) and
                     (set(x)<=set(allowed) if allowed is not None else not set(x).intersection(EXTRACTED)),
                     'ENVELOPE_FIELD_COLLISION_OR_SCOPE')
                row.update(x)
            tag,bits,n=map(record.get,('raw_tag','raw_bits','raw_integer'))
            need(tag in (0,1,2,3) and (bits is not None)==(tag==2) and (n is not None)==(tag==3) and
                 row['status'] in ('FINITE','SOURCE_NULL','HELD') and (row['status']=='FINITE')==(tag>=2),
                 'EXACT_TYPED_RAW')
            if tag:
                row['raw']=monthly.fvalue(bits) if tag==2 else n if tag==3 else None
                if tag==2:
                    need(monthly.fbits(row['raw'])==bits,'EXACT_FINITE_FLOAT_BITS')
            dep,ref=record['deps_tag'],record['path']
            need(dep in (0,1,2) and (ref is not None)==(dep==2),'EXACT_DEPENDENCY_PRESENCE')
            if dep==1:
                row['dependency_locators']=None
            if dep==2:
                path=indexed(paths,ref)
                row['dependency_locators']=locators.expand(key[1],path['starts'],path['lengths'])
            yield row


def identity(path):
    with path.open('rb') as f:
        from hashlib import file_digest
        return dict(path=str(path),bytes=path.stat().st_size,sha256=file_digest(f,'sha256').hexdigest())


def parquet_footer(ref, name, cap, *, read_payload=None):
    """Keep the bounded compressed buffer used later for decode."""
    p=Path(ref['path'])
    need(p.is_absolute() and 0<ref['bytes']<=cap,'EXACT_TABLE_PIN_OR_CAP')
    if read_payload is None:
        need(p.resolve()==p and p.stat().st_size==ref['bytes'],'EXACT_TABLE_PIN_OR_CAP')
        with p.open('rb') as f:
            blob=f.read(ref['bytes']+1)
    else:
        blob=read_payload(ref,cap)
    need(len(blob)==ref['bytes'] and sha256(blob).hexdigest()==ref['sha256'],'EXACT_TABLE_PAYLOAD')
    pf=pq.ParquetFile(pa.BufferReader(blob))
    need(pf.schema_arrow.equals(SCHEMAS[name]),'EXACT_TABLE_SCHEMA')
    declared=sum(pf.metadata.row_group(i).total_byte_size for i in range(pf.num_row_groups))
    need(declared>=0,'NONNEGATIVE_PARQUET_FOOTER')
    return pf,declared


def read_partition(refs, cap, *, resident=0, limits=ARROW_READ_CAP, observe=lambda event:None, read_payload=None):
    """Complete the aggregate footer pass before any table is decoded."""
    need(limit_ok(limits,resident) and sum(r['bytes'] for r in refs.values())<=cap,
         'PREOPEN_PARTITION_COMPRESSED_OR_RESIDENT_CAP')
    readers={}
    declared=resident
    for name,ref in refs.items():
        reader,nbytes=parquet_footer(ref,name,cap,read_payload=read_payload)
        readers[name]=reader
        declared+=nbytes
    need(declared<=limits,'PREDECODE_CUMULATIVE_FOOTER_CAP')
    observe('all_parquet_footers_admitted')
    decoded={}
    live=resident
    for name,reader in readers.items():
        table=reader.read(use_threads=False)
        live+=table.nbytes
        need(live<=limits,'ACTUAL_DECODED_ARROW_CUMULATIVE_CAP')
        observe('parquet_table_decoded:'+name)
        decoded[name]=table
    return decoded


def limit_ok(cap,resident):
    return type(cap) is type(resident) is int and 0<=resident<=cap<=ARROW_READ_CAP


def table_from_pin(ref, name, cap, *, read_payload=None):
    return read_partition({name:ref},cap,read_payload=read_payload)[name]


def write_parquet(path, table):
    with path.open('xb') as f:
        pq.write_table(table,f,compression='zstd',use_dictionary=True,write_statistics=True,row_group_size=32768)
        f.flush()
        os.fsync(f.fileno())
    return identity(path)


def publish_year(folder, year, rows, window_pin, input_identity, cap, *, locators=None,
                 expected_canonical=None, observe=lambda event:None):
    folder.mkdir()
    if locators is None:
        locators=Window(table_from_pin(window_pin,'window',cap))
    tables,hash_expected=encode(rows,locators)
    need(expected_canonical is None or hash_expected==expected_canonical,'EXACT_SOURCE_CANONICAL')
    key_count=tables['facts'].num_rows
    need(sum(t.nbytes for t in tables.values())+locators.arrow_bytes<=ARROW_READ_CAP,
         'ENCODER_ARROW_CUMULATIVE_CAP')
    observe('year_encoded_arrow')
    refs={}
    for name,table in tables.items():
        refs[name]=write_parquet(folder/(name+'.parquet'),table)
        need(sum(x['bytes'] for x in refs.values())<=cap,'YEAR_ENCODED_CAP')
        observe('year_table_written:'+name)
    obj=dict(version=VERSION,year=year,window=window_pin,tables=refs,input=input_identity,
             canonical=hash_expected,keys=key_count)
    del tables, table
    # Verify the pending year from its physical file pins before publishing the commit.
    verify_payload(obj,cap,locators=locators,observe=observe)
    dest=folder/'COMMIT.json'
    draft=dest.with_suffix('.pending')
    with draft.open('xb') as f:
        f.write(fiscal.line(obj))
        f.flush()
        os.fsync(f.fileno())
    os.link(draft,dest)
    draft.unlink()
    return obj


def verify_payload(obj, cap, *, locators=None, observe=lambda event:None):
    need(obj['version']==VERSION and set(obj['tables'])==set(SCHEMAS)-{'window'}
         and sum(x['bytes'] for x in obj['tables'].values())<=cap,'EXACT_COMMIT_TABLE_SET_OR_CAP')
    if locators is None:
        tabs=read_partition({'window':obj['window'],**obj['tables']},cap,observe=observe)
        locators=Window(tabs.pop('window'))
    else:
        tabs=read_partition(obj['tables'],cap,resident=locators.arrow_bytes,observe=observe)
    delta=sha256()
    count=0
    for row in decode(tabs,locators):
        need(row['period_id'][:4]==obj['year'],'OBSERVATION_YEAR_OUTSIDE_COMMIT')
        delta.update(fiscal.line(row))
        count+=1
    need((count,delta.hexdigest())==(obj['keys'],obj['canonical']),'EXACT_COMPLETE_WIRE_ROUNDTRIP')
    observe('full_wire_verified')
    return tabs,locators


def resume_year(folder, *, authority, window_pin, cap):
    ready=folder/'COMMIT.json'
    need(ready.is_file(),'NO_PUBLISHED_COMMIT')
    obj=json.loads(ready.read_bytes())
    need(obj['input']==authority and obj['window']==window_pin,'NO_STALE_YEAR_OR_WINDOW_RESUME')
    need(all(Path(ref['path'])==folder/(k+'.parquet') for k,ref in obj['tables'].items()),
         'ONLY_EXPECTED_YEAR_MEMBERS')
    verify_payload(obj,cap)
    return obj
