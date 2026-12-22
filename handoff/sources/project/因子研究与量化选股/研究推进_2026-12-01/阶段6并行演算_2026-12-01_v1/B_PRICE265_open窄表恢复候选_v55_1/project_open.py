"""Materialize exactly the B54 open column and observation keys. No factor dependencies."""
from contextlib import contextmanager
from datetime import date, datetime
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
from shutil import disk_usage
import sys
from time import monotonic
import traceback
from types import ModuleType
from uuid import uuid4
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

H = Path(__file__).resolve().parent
N = H.parent
B54 = N / 'B_PRICE265原生供给与open读集_v54'
B51 = N / 'B_首批61真实行情输入物化_v51'
A34 = N / 'A_四ID决策资格单RG投影_v34' / 'project.py'
B54_MANIFEST = 'a161bc3c54270aeab1007123e9e8725591d4d61262c038567d4a6b44b563bddb'
B54_PLAN = 'e5ff35143b13bd1ab11dc325c7aae5064085882ba3014c91f987e090b393f928'
B51_MANIFEST = '4bbad48be93231a5b6973776e14e5cf3711c97b98504524552a3eb942fc8148b'
B51_RUN = '6b9fcf3a7a1c49dd83be12172ccff099'
A34_SHA = 'd8f98a41919badd8addb47a4933b9c0c8b39bf5dde25c462888330546e87b17a'
MIB = 2**20
CAP = dict(control=64*MIB,source_footer=4*MIB,source_body=80*MIB,cache_physical=16*MIB,
           decoded=9_955_100,decoded_cache_keys=4*MIB,selected=40_187,output=8*MIB,rss=1024*MIB,
           disk_reserve=8192*MIB)
SOURCE_COLS = ('open','source_row_id','permaticker','date')
KEY_COLS = ('native_security_id','date','source_row_id')
OPEN_SCHEMA = pa.schema([('permaticker',pa.int64()),('date',pa.date32()),
                         ('source_row_id',pa.int64()),('open',pa.float64())])


def need(predicate, reason):
    if not predicate:
        raise ValueError(reason)


def digest(buffer):
    return sha256(memoryview(buffer)).hexdigest()


def open_digest(table):
    """B54 open_content_sha: Arrow IPC over the exact ordered four columns."""
    canonical = pa.Table.from_arrays([table[k].combine_chunks() for k in OPEN_SCHEMA.names],schema=OPEN_SCHEMA)
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink,OPEN_SCHEMA) as writer:
        writer.write_table(canonical)
    return digest(sink.getvalue())


def encode(obj):
    return (json.dumps(obj,ensure_ascii=False,separators=(',',':'))+'\n').encode()


def identity(st):
    return (st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns)


def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss


class Records:
    def __init__(self, out):
        self.out = out
        self.control = []
        self.control_bytes = 0
        self.ledger_bytes = 0
        self.start_disk = disk_usage(out).free
        need(self.start_disk >= CAP['disk_reserve']+CAP['output'],'DISK_PREFLIGHT')
        self.log = (out/'range_ledger.jsonl').open('xb')

    def read(self, file, sha, exact_size=None):
        size = file.stat().st_size
        need(self.control_bytes+size <= CAP['control'],'PRE_READ_CONTROL_CAP')
        need(exact_size is None or size == exact_size,'CONTROL_SIZE_DRIFT:'+str(file))
        raw = file.read_bytes()
        need(len(raw)==size and digest(raw)==sha,'CONTROL_SHA_DRIFT:'+str(file))
        self.control_bytes += size
        self.control.append(dict(path=str(file),bytes=size,sha256=sha))
        return raw

    def event(self, **row):
        line = encode(row)
        need(self.ledger_bytes+len(line) <= CAP['output']//2,'LEDGER_PREWRITE_CAP')
        self.log.write(line)
        self.log.flush()
        self.ledger_bytes += len(line)

    def write(self, file, raw):
        n = sum(p.stat().st_size for p in self.out.rglob('*') if p.is_file())
        need(n+len(raw)<=CAP['output'],'OUTPUT_PREWRITE_CAP')
        need(disk_usage(self.out).free>=CAP['disk_reserve']+len(raw),'OUTPUT_DISK_RESERVE')
        with file.open('xb') as f:
            f.write(raw)
            f.flush()
            os.fsync(f.fileno())


def group_chunks(md, rg, cols):
    by_name = {md.row_group(rg).column(i).path_in_schema:md.row_group(rg).column(i)
               for i in range(md.row_group(rg).num_columns)}
    result = []
    for name in cols:
        col = by_name[name]
        offset = min(x for x in (col.dictionary_page_offset,col.data_page_offset) if x and x>0)
        result.append(dict(column=name,offset=offset,compressed_bytes=col.total_compressed_size))
    return result


def ranges(chunks):
    merged = []
    for lo, hi in sorted((x['offset'],x['offset']+x['compressed_bytes']) for x in chunks):
        need(lo < hi and (not merged or merged[-1][1] <= lo),'PHYSICAL_SPAN_OVERLAP')
        if merged and merged[-1][1] == lo:
            merged[-1] = (merged[-1][0],hi)
        else:
            merged.append((lo,hi))
    return merged


def meter_type(a34, callback):
    class Meter(a34.Guarded):
        def read(self,n=-1):
            start = self.tell()
            size = self.size-start if n<0 else min(n,self.size-start)
            need(size>=0,'NEGATIVE_READ_RANGE')
            if self.phase=='BODY' and size:
                need(all(start+size<=x[0] or x[1]<=start for x in self.seen),'DUPLICATE_SOURCE_BYTE')
            buf = super().read(n)
            if size:
                need(len(buf)==size,'PHYSICAL_READ_TRUNCATED')
                if self.phase=='BODY':
                    self.seen.append((start,start+size))
                callback(self.phase,start,buf)
            return buf
    return Meter


@contextmanager
def opened(a34, path, expected, counters, rec, kind):
    before = identity(path.stat())
    need(before[2:] == (expected['bytes'],expected['mtime_ns']),'SOURCE_STAT_DRIFT:'+str(path))
    active = {'rg':None}
    phase_keys = (kind+'_physical',kind+'_physical') if kind=='cache' else ('source_footer','source_body')
    rec.event(event='file_start',kind=kind,path=str(path),identity=before)
    def log(phase,offset,buf):
        key = phase_keys[0 if phase=='FOOTER' else 1]
        counters[key] += len(buf)
        need(counters[key]<=CAP[key],'AGGREGATE_IO_CAP:'+key)
        rec.event(event='read',kind=kind,path=str(path),phase=phase,rg=active['rg'],
                  offset=offset,bytes=len(buf),sha256=digest(buf))
    with path.open('rb',buffering=0) as f:
        need(identity(os.fstat(f.fileno()))==before,'SOURCE_OPEN_HANDLE_DRIFT')
        meter = meter_type(a34,log)(f,before[2],CAP[phase_keys[0]]-counters[phase_keys[0]],
                                   CAP[phase_keys[1]]-counters[phase_keys[1]])
        meter.seen = []
        md, _ = a34.footer(meter)
        if kind=='cache':
            meter.caps['BODY'] = CAP['cache_physical']-counters['cache_physical']
        yield meter, md, active
        need(identity(os.fstat(f.fileno()))==before,'SOURCE_OPEN_HANDLE_CHANGED')
    after = identity(path.stat())
    need(after==before,'SOURCE_CHANGED_DURING_PROJECTION')
    rec.event(event='file_end',kind=kind,path=str(path),identity=after)


def read_rg(parquet, meter, active, md, rg, cols, planned, rec, kind):
    chunks = group_chunks(md,rg,cols)
    n = md.row_group(rg).num_rows
    need(planned is None or (chunks,n)==(planned['chunks'],planned['rows']),'FROZEN_ROW_GROUP_LAYOUT_DRIFT')
    meter.ranges = ranges(chunks)
    need(all(4 <= lo < hi <= meter.size-8-md.serialized_size for lo,hi in meter.ranges),'CHUNK_OUTSIDE_DATA_SEGMENT')
    meter.seen = []
    active['rg'] = rg
    table = parquet.read_row_group(rg,columns=list(cols),use_threads=False)
    actual = ranges([dict(offset=start,compressed_bytes=end-start) for start,end in meter.seen])
    need(table.num_rows==n and actual==meter.ranges,'ROW_GROUP_RANGE_OR_ROW_UNDERREAD')
    rec.event(event='row_group',kind=kind,path=active['path'],rg=rg,columns=list(cols),rows=n,
              compressed_bytes=sum(c['compressed_bytes'] for c in chunks))
    return table


def bind_public(rec):
    def members(root, sha):
        return {x['relative_path']:x for x in json.loads(rec.read(root/'delivery_manifest.json',sha))['files']}
    b54 = members(B54,B54_MANIFEST)
    b51 = members(B51,B51_MANIFEST)
    def load(root, member, file):
        p = member[file]
        return json.loads(rec.read(root/file,p['sha256'],p['bytes']))
    plan = load(B54,b54,'open_projection_plan.json')
    need(b54['open_projection_plan.json']['sha256']==B54_PLAN,'B54_PLAN_PIN')
    parent = load(B51,b51,'prepared_input_v1/input_manifest.json')
    done = load(B51,b51,'prepared_input_v1/completion.json')
    quote = b51['prepared_input_v1/observed_prices.parquet']
    need(parent['run_id']==done['run_id']==plan['original_cache_pin']['original_run_id']==B51_RUN
         and done['state']=='EXHAUSTED_SUCCESS'
         and plan['original_cache_pin']['sha256']==quote['sha256']==parent['parquet']['sha256']
         and plan['original_cache_pin']['bytes']==quote['bytes']==parent['parquet']['bytes'],'B51_ADOPTED_ARTIFACT_BINDING')
    files = plan['files']
    groups = [g for f in files for g in f['row_groups']]
    need(tuple(plan['columns'])==SOURCE_COLS and 197642 not in plan['native_ids']
         and len(files)==len({f['source']['path'] for f in files})==14 and len(groups)==160
         and sum(len(g['chunks']) for g in groups)==640
         and sum(g['rows'] for g in groups)==CAP['decoded']
         and sum(g['compressed_bytes'] for g in groups)==78_581_244
         and plan['selected_rows_upper_reused_B51_manifest']==CAP['selected'],'EXACT_B54_SCOPE')
    a34 = ModuleType('_b55_a34_pinned')
    a34.__file__ = str(A34)
    exec(compile(rec.read(A34,A34_SHA),str(A34),'exec'),vars(a34))
    return a34, plan, parent


def declared_cache_groups(parent):
    groups = parent['parquet_output_row_groups']
    need(type(groups) is int and groups>0,'B51_CACHE_ROW_GROUP_COUNT_CONTROL_SCHEMA')
    return groups


def cache_keys(a34, path, parent, bounds, rec, counters):
    expected_groups = declared_cache_groups(parent)
    before = path.stat()
    expected = dict(bytes=parent['parquet']['bytes'],mtime_ns=before.st_mtime_ns)
    keys = {}
    ordinals = set()
    observed = 0
    with opened(a34,path,expected,counters,rec,'cache') as (meter,md,active):
        need(md.num_rows==parent['row_counts']['selected']
             and md.num_row_groups==expected_groups,'B51_CACHE_FOOTER_SHAPE')
        active['path']=str(path)
        meter.phase = 'BODY'
        parquet = pq.ParquetFile(pa.PythonFile(meter,mode='r'),metadata=md,pre_buffer=False)
        for rg in range(md.num_row_groups):
            need(counters['decoded_cache_keys']+md.row_group(rg).num_rows*21<=CAP['decoded_cache_keys'],'B51_PROJECTED_KEYS_PREDECODE_CAP')
            t=read_rg(parquet,meter,active,md,rg,KEY_COLS,None,rec,'cache')
            counters['decoded_cache_keys'] += t.nbytes
            need(counters['decoded_cache_keys']<=CAP['decoded_cache_keys'],'B51_PROJECTED_KEYS_DECODED_CAP')
            for pid, day, ordinal in zip(*(t[c].to_pylist() for c in KEY_COLS)):
                need(type(pid) is int and type(day) is date and type(ordinal) is int and ordinal>=0,'B51_NATIVE_DATE_ORDINAL_TYPE')
                observed += 1
                if pid not in bounds or not bounds[pid][0]<=day<=bounds[pid][1]:
                    continue
                need((pid,day) not in keys and ordinal not in ordinals,'B51_PROJECTED_KEY_DUPLICATE')
                keys[pid,day]=ordinal
                ordinals.add(ordinal)
        parquet.close()
    need(observed==parent['row_counts']['selected'] and 0<len(keys)<=CAP['selected'],'B51_NEEDED_KEYS_BOUND')
    return keys


def source_project(a34, plan, bounds, expected, rec, counters, ledger):
    """A fresh ledger exists before input. Publish completion only on full exhaustion."""
    items = []
    seen = set()
    ledger['complete'] = False
    for entry in plan['files']:
        source=entry['source'];path=Path(source['path'])
        with opened(a34,path,source,counters,rec,'source') as (meter,md,active):
            need((md.num_rows,md.num_row_groups)==(source['rows'],source['row_groups']),'TYPED_FOOTER_SHAPE')
            need(len(entry['row_groups'])==len({g['row_group'] for g in entry['row_groups']}),'DUPLICATE_PLANNED_RG')
            active['path']=str(path)
            meter.phase='BODY'
            parquet=pq.ParquetFile(pa.PythonFile(meter,mode='r'),metadata=md,pre_buffer=False)
            for g in entry['row_groups']:
                need(counters['decoded']+g['rows']<=CAP['decoded'],'SOURCE_PREDECODE_BUDGET')
                t=read_rg(parquet,meter,active,md,g['row_group'],SOURCE_COLS,g,rec,'source')
                counters['decoded']+=t.num_rows
                mask=pa.array([False]*len(t),type=pa.bool_())
                for pid in g['usable_native_ids']:
                    lo,hi=bounds[pid]
                    this=pc.and_(pc.equal(t['permaticker'],pid),pc.and_(pc.greater_equal(t['date'],lo),pc.less_equal(t['date'],hi)))
                    mask=pc.or_kleene(mask,this)
                selected=t.filter(pc.fill_null(mask,False)).select(OPEN_SCHEMA.names)
                for pid,d,o in zip(*(selected[c].to_pylist() for c in OPEN_SCHEMA.names[:3])):
                    k=(pid,d)
                    need(k in expected and expected[k]==o and k not in seen,'SOURCE_NOT_EXACT_B51_NEEDED_KEY:'+str(k))
                    seen.add(k)
                if len(selected):
                    items.append(selected)
                need(len(seen)<=CAP['selected'] and rss()<=CAP['rss'],'SELECTED_OR_RSS_CAP')
                rec.event(event='selection',kind='source',path=str(path),rg=g['row_group'],
                          selected_rows=len(selected),decoded_total=counters['decoded'],selected_total=len(seen))
            parquet.close()
    need(seen==set(expected),'EXACT_B51_NEEDED_KEYS_NOT_EXHAUSTED')
    table=pa.concat_tables(items)
    need(table.schema.equals(OPEN_SCHEMA,check_metadata=False),'EXACT_OPEN_SCHEMA')
    ledger.update(complete=True,selected=len(seen))
    return table


def main():
    need(not (H/'started.json').exists(),'B55_ALREADY_STARTED_PRESERVE_AND_DIAGNOSE')
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    rec=Records(H)
    counters=dict(source_footer=0,source_body=0,cache_physical=0,decoded_cache_keys=0,decoded=0)
    run_id=uuid4().hex
    ledger=dict(run_id=run_id,complete=False)
    started=monotonic()
    try:
        a34,plan,parent=bind_public(rec)
        bounds={int(k):tuple(date.fromisoformat(s) for s in v) for k,v in plan['source_input_ranges'].items()}
        rec.write(H/'started.json',encode(dict(pid=os.getpid(),argv=sys.argv,python=sys.executable,run_id=run_id,
            timestamp=datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),budgets=CAP,plan_sha256=B54_PLAN,
            controls=rec.control,disk_free=rec.start_disk,**{'complete':False})))
        print(json.dumps(dict(stage='STARTED',pid=os.getpid(),run_id=run_id)),flush=True)
        expected=cache_keys(a34,B51/'prepared_input_v1/observed_prices.parquet',parent,bounds,rec,counters)
        print(json.dumps(dict(stage='PROJECTED_B51_KEYS',keys=len(expected),physical_bytes=counters['cache_physical'])),flush=True)
        table=source_project(a34,plan,bounds,expected,rec,counters,ledger)
        need(ledger['run_id']==run_id and ledger['complete'] is True
             and counters['source_body']==78_581_244 and counters['decoded']==CAP['decoded'],'SOURCE_RUN_NOT_EXHAUSTED')
        pending=H/'uncommitted'
        pending.mkdir()
        sink=pa.BufferOutputStream()
        pq.write_table(table,sink,compression='zstd',row_group_size=4096)
        encoded=sink.getvalue()
        val_sha=open_digest(table)
        rec.write(pending/'open_observed.parquet',memoryview(encoded))
        with (pending/'open_observed.parquet').open('rb') as f:
            written=f.read()
        need(len(written)==len(encoded) and digest(written)==digest(encoded),'WRITTEN_B55_BYTE_DIGEST_DRIFT')
        actual=pq.read_table(pa.BufferReader(written),use_threads=False)
        need(actual.schema.equals(OPEN_SCHEMA,check_metadata=False) and open_digest(actual)==val_sha
             and rss()<=CAP['rss'],'OPEN_OUTPUT_READBACK_TYPED_VALUE_DIGEST')
        receipt=dict(state='EXHAUSTED_SUCCESS',origin='REAL',open_plan_sha256=B54_PLAN,projection_run_id=run_id,
                     b51_projection_run_id=B51_RUN,projection_rows=len(table),open_content_sha256=val_sha,
                     open_parquet_sha256=digest(written),open_parquet_bytes=len(written),reads=counters,
                     range_ledger_bytes=rec.ledger_bytes,b51_key_columns=KEY_COLS,source_columns=SOURCE_COLS,
                     pid=os.getpid(),rss_bytes=rss(),seconds=monotonic()-started,thread_cap=2,
                     arrow_nulls=actual['open'].null_count,
                     nonnull_nan=int(pc.sum(pc.fill_null(pc.is_nan(actual['open']),False)).as_py() or 0),
                     original_price_cache_sha_reused_from_accepted_manifest=True,
                     original_price_cache_whole_sha_rehashed=False,other_source_body_bytes=0,
                     factor_rows=0,labels=0,effects=0)
        rec.log.flush()
        os.fsync(rec.log.fileno())
        rec.write(pending/'completion.json',encode(receipt))
        need(not (H/'prepared_open_v1').exists(),'ALREADY_COMMITTED')
        pending.rename(H/'prepared_open_v1')
        return receipt
    except BaseException:
        if (H/'started.json').exists():
            rec.write(H/'failure.json',encode(dict(run_id=run_id,pid=os.getpid(),counters=counters,
                     ledger=ledger,error=traceback.format_exc(),retry_started=False)))
        raise
    finally:
        rec.log.close()


if __name__=='__main__':
    print(json.dumps(main(),ensure_ascii=False))
