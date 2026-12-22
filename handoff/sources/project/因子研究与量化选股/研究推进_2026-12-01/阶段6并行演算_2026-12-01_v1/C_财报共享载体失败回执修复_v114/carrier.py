"""One-pass prepared fiscal history carrier, with separate physical rows and native postings."""
import argparse
import gzip
import hashlib
import importlib.util
import json
import os
import resource
import shutil
import sqlite3
import sys
import traceback
import zlib
from collections import Counter,defaultdict
from contextlib import closing
from itertools import pairwise
from functools import lru_cache
from pathlib import Path
from types import FunctionType

import pyarrow as pa

HERE=Path(__file__).resolve().parent
N=HERE.parent
C110=N/'C_财报162全历史预期样本与共享载体规划_v110'
C109=N/'C_财报162首201001月独立预期_v109'
P_PATH=N/'C_财报47余额增长事前独立预期_v102/prepare.py'
P_SHA='76180ebb78ac482717306b18a6244d1f97960de08c9e1152cfee25ea68e71dc6'
C110_CARRIER_SHA='1802e31ee3fe184f34936453a2105c12f1700549706160b5d64d2da2fb21be2b'
C110_SCHEDULE_SHA='6b5c39989141b7fa1a4292e2bb15b2d0b9088b629d521c10ebd990d0187bee7a'
C109_RELEASE_SHA='19c2a72ee41b54bb608ce234e65bf89eb9e3f022405ca935141b5f923e2bbfda'
C109_RELEASE=N.parents[1]/'中控/新中控接手_2026-12-01/C109财报162首201001月2916键独立预期准备放行_v1.json'
LIMITS=dict(rss_bytes=2<<30,threads=2,output_bytes=128<<20,control_bytes=64<<20,reserve_bytes=8<<30)
VERSION='C113_PHYSICAL_FISCAL_VERSION_CHUNKS_V2'
CHUNK_RAW_CAP=512<<10
ORD='parquet_physical_ordinal'
ROLES=('keys','report_context','facts','quality')

def need(ok,reason):
    if not ok:
        raise ValueError(reason)

def sha(data):
    return hashlib.sha256(data).hexdigest()

def wire(x):
    return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),default=str,allow_nan=False).encode()

def manifest_pin(p):
    with p.open('rb') as f:
        return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.file_digest(f,'sha256').hexdigest())

def write(path,body):
    with path.open('xb') as out:
        out.write(wire(body)+b'\n')

def rss_bytes():
    n=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return n if sys.platform=='darwin' else n*1024

class Control:
    def __init__(self):
        self.bytes=0
        self.pins={}
    def read(self,path,digest,expected=None):
        path=Path(path)
        need(path.is_absolute() and path.resolve()==path and path not in self.pins,'CONTROL_PATH_OR_REPEAT')
        size=path.stat().st_size
        need(size<=LIMITS['control_bytes']-self.bytes,'CONTROL_BUDGET')
        if expected is not None:
            need(size==expected,'CONTROL_SIZE_DRIFT')
        blob=path.read_bytes()
        need(len(blob)==size and sha(blob)==digest,'CONTROL_SHA_DRIFT:'+path.name)
        self.pins[path]=dict(path=str(path),bytes=size,sha256=digest)
        self.bytes+=size
        return blob
    def obj(self,desc):
        return json.loads(self.read(Path(desc['path']),desc['sha256'],desc['bytes']))

def frozen_prepare(buf):
    need(sha(buf)==P_SHA,'C102_READER_PIN_DRIFT')
    name='_c111_independent_prepared'
    spec=importlib.util.spec_from_file_location(name,P_PATH)
    p=importlib.util.module_from_spec(spec)
    sys.modules[name]=p
    exec(compile(buf,str(P_PATH),'exec'),vars(p))
    return p

def all_pins(reference,parts):
    return [reference,*(p['files'][r] for p in parts for r in ROLES)]

def selected_ids(e,targets):
    return tuple(sorted(targets & ({e['decoded_native_id']} |
                                    {c['requested_native_id'] for c in e['candidate_native_states']})))

def retain_notices(ref,targets):
    """Preserve candidate links without promoting them to a mapped notice."""
    return [note for note in ref['notices']['selected']
            if targets & ({note['snapshot_notice_native_id']} | set(note.get('candidate_security_ids',())))]

def check_resources(out,caps,reserve_for_next=0):
    size=sum(x.stat().st_size for x in out.iterdir() if x.is_file())
    need(size+reserve_for_next<=caps['output_bytes'],'CARRIER_OUTPUT_CAP')
    need(rss_bytes()<=caps['rss_bytes'],'CARRIER_RSS_CAP')
    need(shutil.disk_usage(out).free>=caps['reserve_bytes']+reserve_for_next,'DISK_RESERVE')
    return size

SCHEMA='''
CREATE TABLE chunks(
 id INTEGER PRIMARY KEY,
 part TEXT NOT NULL,
 raw_sha TEXT NOT NULL,
 nrows INTEGER NOT NULL,
 raw_bytes INTEGER NOT NULL,
 payload BLOB NOT NULL
);
CREATE TABLE physical(
 part TEXT NOT NULL, ordinal INTEGER NOT NULL, chunk INTEGER NOT NULL, row_in_chunk INTEGER NOT NULL,
 PRIMARY KEY(part,ordinal), UNIQUE(chunk,row_in_chunk), FOREIGN KEY(chunk) REFERENCES chunks(id)
) WITHOUT ROWID;
CREATE TABLE postings(
 native TEXT NOT NULL, chunk INTEGER NOT NULL, PRIMARY KEY(native,chunk), FOREIGN KEY(chunk) REFERENCES chunks(id)
) WITHOUT ROWID;
CREATE TABLE part_receipts(
 part TEXT PRIMARY KEY, retained INTEGER NOT NULL, chunks INTEGER NOT NULL
) WITHOUT ROWID;
'''

def insert_chunk(db,out,caps,part,ids,rows):
    buf=b''.join(line for _,line in rows)
    need(0<len(buf)<=CHUNK_RAW_CAP,'CARRIER_RAW_CHUNK_BOUND')
    packed=zlib.compress(buf,4)
    # Include headroom for the SQLite metadata transaction and rollback journal.
    # Never retry a failed chunk on the original input stream.
    check_resources(out,caps,len(packed)+(1<<20))
    with db:
        cur=db.execute('INSERT INTO chunks(part,raw_sha,nrows,raw_bytes,payload) VALUES(?,?,?,?,?)',
                       (part,sha(buf),len(rows),len(buf),packed))
        i=cur.lastrowid
        db.executemany('INSERT INTO physical VALUES(?,?,?,?)',
                       ((part,ordinal,i,position) for position,(ordinal,_) in enumerate(rows)))
        db.executemany('INSERT INTO postings VALUES(?,?)',((target,i) for target in ids))
    check_resources(out,caps)

def append_part(db,out,caps,part,triples,targets,fields):
    buffers=defaultdict(list)
    sizes=Counter()
    logical_bytes=0
    retained=0
    nchunks=0
    last=-1
    for f,q,e in triples:
        ordinal=f[ORD]
        need(type(ordinal) is int and ordinal==q[ORD]==e[ORD] and ordinal>last and
             e['source_key_locator']['part_id']==part,'PHYSICAL_ROW_ORDER_OR_BINDING')
        last=ordinal
        need(all(k in f and k in q and 'domain__'+k in q for k in fields),'ALL_30_FIELDS_REQUIRED')
        ids=selected_ids(e,targets)
        need(bool(ids),'SELECTED_ROW_WITHOUT_CARRIER_NATIVE')
        line=wire(dict(fact=f,quality=q,evidence=e))+b'\n'
        need(len(line)<=CHUNK_RAW_CAP,'CARRIER_ONE_RECORD_TOO_LARGE')
        logical_bytes+=len(line)
        if sizes[ids]+len(line)>CHUNK_RAW_CAP:
            insert_chunk(db,out,caps,part,ids,buffers.pop(ids))
            sizes[ids]=0
            nchunks+=1
        buffers[ids].append((ordinal,line))
        sizes[ids]+=len(line)
        retained+=1
    for ids,rows in sorted(buffers.items()):
        insert_chunk(db,out,caps,part,ids,rows)
        nchunks+=1
    with db:
        db.execute('INSERT INTO part_receipts VALUES(?,?,?)',(part,retained,nchunks))
    return retained,nchunks,logical_bytes

def extraction(p,origin):
    if origin=='REAL':
        return p.extract_part
    need(origin=='ARTIFICIAL','UNKNOWN_CARRIER_ORIGIN')
    def pick(keys,lines,part,targets,_):
        return p.picks(keys,lines,part,targets,'ARTIFICIAL')
    return FunctionType(p.extract_part.__code__,vars(p)|{'picks':pick})

def committed_counts(path):
    counts=dict(physical=None,chunks=None,postings=None)
    try:
        # Open a read-only committed view. Do not create or recover a database.
        with closing(sqlite3.connect(path.as_uri()+'?mode=ro',uri=True)) as db:
            row=db.execute(
                'SELECT (SELECT count(*) FROM physical),'
                '(SELECT count(*) FROM chunks),(SELECT count(*) FROM postings)'
            ).fetchone()
        return dict(status='observed',counts=dict(zip(counts,row,strict=True)))
    except (OSError,sqlite3.Error) as error:
        return dict(status='unknown',counts=counts,error_type=type(error).__name__,error=str(error))


def read_failure_ledger(path):
    started,returned={},{}
    observation='complete_events'
    error_message=None
    try:
        with path.open('rb') as stream:
            for line in stream:
                event=json.loads(line)
                name=event['path']
                if event['event']=='STARTED':
                    need(name not in started and type(event['bytes']) is int and event['bytes']>=0,
                         'INVALID_STARTED_EVENT')
                    started[name]=event
                elif event['event']=='RETURNED':
                    need(name in started and name not in returned and event['role']==started[name]['role'] and
                         type(event['bytes_read']) is int and event['bytes_read']>=0,'INVALID_RETURNED_EVENT')
                    returned[name]=event
                else:
                    raise ValueError('UNKNOWN_READ_EVENT')
    except FileNotFoundError:
        # The log is created before the reader is constructed.
        observation='not_started_ledger_not_created'
    except (OSError,ValueError,TypeError,KeyError) as error:
        observation='partial_prefix'
        error_message=f'{type(error).__name__}: {error}'
    unconfirmed=sorted(set(started)-set(returned))
    bytes_returned=sum(e['bytes_read'] for e in returned.values())
    return dict(
        status=observation,error=error_message,
        started_objects=len(started),started_declared_bytes=sum(e['bytes'] for e in started.values()),
        returned_objects=len(returned),returned_observed_bytes=bytes_returned,
        observed_actual_bytes=None if unconfirmed or observation=='partial_prefix' else bytes_returned,
        started_without_return=unconfirmed,
        started_events=list(started.values()),returned_events=list(returned.values()))


def build(out,origin,targets,parts,reference,expected_pins,caps,p,body_cap,control):
    ps=[tuple(part['physical_ordinal_range']) for part in parts]
    need(len(parts)==len({part['part_id'] for part in parts}) and
         all(a<=b for a,b in ps) and all(a[1]<b[0] for a,b in pairwise(sorted(ps))),'PART_AXES_OVERLAP_OR_DUPLICATE')
    need(all_pins(reference,parts)==expected_pins and len(expected_pins)==len({d['path'] for d in expected_pins}) and
         sum(d['bytes'] for d in expected_pins)==body_cap,'EXACT_PREPARED_ONCE_SET')
    need(caps['threads']==2 and caps['output_bytes']>2<<20,'OUTPUT_CAP_CANNOT_FIT_METADATA')
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    out.mkdir()
    state=dict(origin=origin,prepared_pins=expected_pins,snapshot_id=reference['sha256'],
               targets=sorted(targets),version=VERSION,control=control,pid=os.getpid())
    rss_start=rss_bytes()
    records=Counter()
    ledger_path=out/'prepared_read_ledger.jsonl'
    try:
        check_resources(out,caps,caps['output_bytes'])
        write(out/'STARTED.json',state)
        selector=extraction(p,origin)
        with ledger_path.open('x') as log:
            reader=p.Reader(expected_pins,body_cap,log)
            ref=json.loads(gzip.decompress(reader.read(reference,'reference_snapshot')))
            need(ref['origin']=='REFERENCE_SNAPSHOT_ONLY' and ref['report_catalog_complete'] is False and
                 ref['qualification_asserted'] is False,'REFERENCE_SCOPE')
            write(out/'sample_reference.json',dict(calendar=ref['calendar'],notices=retain_notices(ref,targets)))
            del ref
            db=sqlite3.connect(out/'carrier.sqlite')
            try:
                db.execute('PRAGMA foreign_keys=ON')
                db.execute('PRAGMA journal_mode=DELETE')
                db.execute('PRAGMA synchronous=FULL')
                max_pages=(caps['output_bytes']-(2<<20))//db.execute('PRAGMA page_size').fetchone()[0]
                db.execute(f'PRAGMA max_page_count={max_pages}')
                db.executescript(SCHEMA)
                for part in parts:
                    r,c,b=append_part(db,out,caps,part['part_id'],selector(reader,part,p.ALL_MONEY,targets),targets,p.ALL_MONEY)
                    records.update(rows=r,chunks=c,logical_bytes=b,parts=1)
                    check_resources(out,caps)
                    if records['parts']%25==0:
                        print(f'C114_PARTS_DONE pid={os.getpid()} parts={records["parts"]} selected={records["rows"]}',flush=True)
                need(reader.opened==set(reader.pins) and reader.total==body_cap,'INCOMPLETE_PREPARED_PASS')
                physical=db.execute('SELECT count(*) FROM physical').fetchone()[0]
                posted=db.execute('SELECT count(*) FROM postings').fetchone()[0]
                represented=db.execute('SELECT count(DISTINCT native) FROM postings').fetchone()[0]
                need(physical==records['rows'] and db.execute('PRAGMA quick_check').fetchone()==('ok',),'CARRIER_DB_READBACK')
            finally:
                db.close()
        check_resources(out,caps,1<<16)
        checkpoint=dict(status='CARRIER_READY',format=VERSION,origin=origin,snapshot_id=reference['sha256'],
                        body=manifest_pin(out/'carrier.sqlite'),reference=manifest_pin(out/'sample_reference.json'),
                        ledger=manifest_pin(out/'prepared_read_ledger.jsonl'),targets=sorted(targets),represented_natives=represented,
                        physical_rows=physical,chunk_postings=posted,counts=records,fields=p.ALL_MONEY,
                        prepared_objects=len(reader.opened),prepared_bytes=reader.total,cumulative_arrow_bytes=reader.decode_bytes,
                        resource_baseline_rss=rss_start,peak_rss=rss_bytes(),parent_control=control,pid=os.getpid(),
                        raw_table_reads=0,production_answer_reads=0,formula_calls=0,effects=False)
        pending=out/'CARRIER_READY.pending'
        write(pending,checkpoint)
        pending.rename(out/'CARRIER_READY.json')
    except BaseException as error:
        try:
            db_state=committed_counts(out/'carrier.sqlite')
            read_state=read_failure_ledger(ledger_path)
            write(out/'FAILURE.json',dict(
                error_type=type(error).__name__,error=str(error),
                original_traceback=''.join(traceback.format_exception(error)),
                pid=os.getpid(),committed_ready=False,restart_requires_original_reads_review=True,
                committed_database=db_state,any_committed_rows=db_state['counts']['physical'],
                completed_part_rows=records['rows'],reader=read_state,
                ledger_path=str(ledger_path),automatic_retry=False))
        except Exception as receipt_error:
            print(f'C114_FAILURE_RECEIPT_ERROR {type(receipt_error).__name__}: {receipt_error}',file=sys.stderr,flush=True)
        raise
    print(f'C114_BODY_DONE pid={os.getpid()} rows={physical} prepared_objects={len(reader.opened)}',flush=True)
    return checkpoint

class Carrier:
    """Owned sparse carrier reader. Use C109 AtDate for clocked formula selection."""
    def __init__(self,ready_pin,origin):
        ready=Path(ready_pin['path'])
        raw=ready.read_bytes()
        need(len(raw)==ready_pin['bytes'] and sha(raw)==ready_pin['sha256'],'READER_READY_PIN')
        self.doc=json.loads(raw)
        need(self.doc['format']==VERSION and self.doc['status']=='CARRIER_READY' and self.doc['origin']==origin,'READER_ORIGIN_OR_VERSION')
        location=ready.parent
        for descriptor in (self.doc['body'],self.doc['reference']):
            path=Path(descriptor['path'])
            need(path.parent==location and path.resolve()==path and manifest_pin(path)==descriptor,'CARRIER_MEMBER_PIN')
        self.reference=json.loads(Path(self.doc['reference']['path']).read_bytes())
        p=Path(self.doc['body']['path'])
        self.db=sqlite3.connect(p.as_uri()+'?mode=ro&immutable=1',uri=True)
    def close(self):
        self.db.close()
    def records(self,sid):
        need(sid in self.doc['targets'],'UNDECLARED_SAMPLE_NATIVE')
        query=('SELECT x.part,x.ordinal,x.chunk,x.row_in_chunk FROM postings p '
               'JOIN physical x ON x.chunk=p.chunk WHERE p.native=? ORDER BY x.ordinal,x.part')

        @lru_cache(maxsize=8)
        def lines_for(i,part):
            descriptor=self.db.execute(
                'SELECT part,raw_sha,nrows,raw_bytes,payload FROM chunks WHERE id=?',(i,)).fetchone()
            need(descriptor is not None and descriptor[0]==part,'CARRIER_CHUNK_PART')
            _,digest,nrows,num,data=descriptor
            need(0<num<=CHUNK_RAW_CAP,'CARRIER_CHUNK_RAW_SIZE')
            dec=zlib.decompressobj()
            raw=dec.decompress(data,num+1)
            need(dec.eof and not dec.unused_data and len(raw)==num and sha(raw)==digest,'CARRIER_CHUNK_PIN')
            lines=raw.splitlines()
            need(len(lines)==nrows,'CARRIER_CHUNK_LENGTH')
            return lines

        last=-1
        for part,ordinal,chunk,position in self.db.execute(query,(sid,)):
            lines=lines_for(chunk,part)
            need(ordinal>last and 0<=position<len(lines),'CARRIER_PHYSICAL_ORDER_OR_POSITION')
            last=ordinal
            row=json.loads(lines[position])
            f,q,e=(row[k] for k in ('fact','quality','evidence'))
            need(f[ORD]==q[ORD]==e[ORD]==ordinal and e['source_key_locator']['part_id']==part and
                 selected_ids(e,{sid})==(sid,),'CARRIER_PHYSICAL_OR_POSTING_DRIFT')
            yield row


def load_release(path,digest):
    c=Control()
    a=json.loads(c.read(path,digest))
    need(a['status']=='ROOT_RELEASED_C114_558_NATIVE_CARRIER_MATERIALIZATION_ONLY','C111_SCOPE_NOT_ADOPTED')
    need(a['caps']==LIMITS and a['prepared_objects']==709 and a['prepared_bytes']==350760923 and
         a['source_table_reads']==a['expectation_formula_calls']==a['effects']==0,'C111_RELEASE_LIMITS')
    out=Path(a['run_directory'])
    need(out.parent==HERE and out.resolve()==out and not out.exists(),'C111_EXCLUSIVE_OUTPUT_ROOT')
    for key,expected in [('c110_read_plan',C110_CARRIER_SHA),('c110_schedule',C110_SCHEDULE_SHA)]:
        need(a[key]['sha256']==expected,'C110_EXACT_SCOPE')
    plan=c.obj(a['c110_read_plan'])
    schedule=c.obj(a['c110_schedule'])
    need(a['output_schema']==VERSION and a['union_natives']==558 and plan['union_natives']==558,'C111_UNION_AXIS')
    selected=set(plan['union_native_ids'])
    need(len(selected)==558 and selected=={i for m in schedule['months'] for i in m['sample_native_ids']} and
         a['union_ids_sha256']==sha(wire(sorted(selected))),'C111_EXACT_UNION')
    need(Path(a['code_manifest']['path'])==HERE/'delivery_manifest.json','C114_EXACT_CODE_MANIFEST_PATH')
    own=c.obj(a['code_manifest'])
    need(own['status']=='C114_PUBLIC_ARTIFICIAL_READY' and own['real_prepared_opens']==0,'CODE_NOT_FROZEN')
    for name in ('carrier.py','release_template.json'):
        need(Path(own['members'][name]['path'])==HERE/name,'C114_EXACT_ENTRYPOINT_PATH')
        c.obj(own['members'][name]) if name.endswith('.json') else c.read(Path(own['members'][name]['path']),
                 own['members'][name]['sha256'],own['members'][name]['bytes'])
    prior=json.loads(c.read(C109_RELEASE,C109_RELEASE_SHA))
    old=c.obj(prior['prepared_read_plan'])
    parts,refs=old['prepared_reads']['parts'],old['reference_snapshot']
    need(len(parts)==177 and all_pins(refs,parts)==plan['authority_input_pins'],'C111_EXACT_SOURCE_BODY_PINS')
    need(all(Path(x['path']).stat().st_size==x['bytes'] for x in plan['authority_input_pins']),'PREPARED_MEMBER_SIZE')
    model=frozen_prepare(c.read(P_PATH,P_SHA))
    return a,out,parts,refs,plan['authority_input_pins'],{f'SHARADAR:{i}' for i in selected},model,dict(read_bytes=c.bytes,pins=list(c.pins.values()))

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--release',type=Path,required=True)
    ap.add_argument('--release-sha256',required=True)
    args=ap.parse_args()
    a,out,parts,refs,pins,targets,model,control=load_release(args.release,args.release_sha256)
    print(f'C114_BODY_START pid={os.getpid()} root={out}',flush=True)
    build(out,'REAL',targets,parts,refs,pins,a['caps'],model,a['prepared_bytes'],control)

if __name__=='__main__':
    main()
