"""Materialize exactly the D56 fact and quality candidates, without evaluating formulas."""
from bisect import bisect_right
from collections import Counter
import csv
from datetime import date, datetime, timezone
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import resource
import shutil
import struct
import zipfile

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

HERE=Path(__file__).resolve().parent
BASE=HERE.parent
D56=BASE/'D_财报事实质量页脚补齐_v56'
D55=BASE/'D_财报四锚点真实键恢复_v55'
M56='a7b15a33daee7f15f5b2817d71f4e6df69dd75318ef1fabfd62da69f8a5f3c28'
M55='7fa6d69c0540e5be5bad2e9efc5a905a33d55a7819f64933bfda79ee70b5ba23'
ORD='parquet_physical_ordinal'
TIME=pa.timestamp('us',tz='UTC')
BODY_CAP=768<<20
FOOTER_CAP=4<<20
CONTROL_CAP=64<<20
RSS_CAP=1<<30
OUTPUT_CAP=16<<20
RESERVE=8<<30
BODY_EXPECTED=731211952
FOOTER_EXPECTED=4123266

def need(ok, reason):
    if not ok:
        raise ValueError(reason)

def sha(data):
    return hashlib.sha256(data).hexdigest()

def rss():
    n=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return n if os.uname().sysname=='Darwin' else n*1024

def json_bytes(value):
    return (json.dumps(value,ensure_ascii=False,separators=(',',':'))+'\n').encode()

def install(path,data):
    tmp=path.with_name(path.name+'.tmp')
    with tmp.open('xb') as out:
        out.write(data)
        out.flush()
        os.fsync(out.fileno())
    tmp.replace(path)
    return dict(file=path.name,bytes=len(data),sha256=sha(data))

def checkpoint(path,value):
    return install(path,json_bytes(value))

class Meter:
    def __init__(self):
        self.controls=[]
        self.footers=[]
        self.pages=[]
        self.groups=[]
        self.body=0
        self.footer_bytes=0
        self.control_bytes=0

    def control(self,path,pin=None):
        length=path.stat().st_size
        need(self.control_bytes+length<=CONTROL_CAP,'control cap before read')
        data=path.read_bytes()
        need(len(data)==length,'short control')
        h=sha(data)
        self.control_bytes+=length
        self.controls.append(dict(path=str(path),bytes=length,sha256=h))
        if pin is not None:
            need((length,h)==(pin['bytes'],pin['sha256']),f'control binding {path}')
        return data

    def manifest(self,folder,expected):
        raw=self.control(folder/'delivery_manifest.json')
        need(sha(raw)==expected,f'manifest drift {folder}')
        return {str((folder/e['path']).resolve()):e for e in json.loads(raw)['files']}

def stat_pin(path,pin):
    s=path.stat()
    need((s.st_size,s.st_mtime_ns)==(pin['bytes'],pin['mtime_ns']),f'source stat drift {path}')

class SelectedPages(io.RawIOBase):
    """Arrow may read only the released column chunks of the assigned physical group."""
    def __init__(self,path,entry,meter):
        self.src=path.open('rb',buffering=0)
        self.path=path
        self.base=entry['source_pin']['path']
        self.m=meter
        self.role=entry['kind']
        self.remaining=set()
        self.rg=None

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self.src.tell()

    def seek(self,offset,whence=0):
        return self.src.seek(offset,whence)

    def read(self,n=-1):
        if n==0:
            return b''
        pos=self.tell()
        need((pos,n) in self.remaining,f'nonplan page request {self.base}:{self.rg}:{pos}+{n}')
        need(self.m.body+n<=BODY_CAP,'source body cap before read')
        data=self.src.read(n)
        self.m.body+=len(data)
        self.m.pages.append([self.base,self.role,self.rg,pos,len(data)])
        self.remaining.remove((pos,n))
        need(len(data)==n,'short selected page')
        return data

    def readinto(self,b):
        z=self.read(len(b))
        b[:len(z)]=z
        return len(z)

    def close(self):
        self.src.close()
        super().close()

def get_metadata(path,entry,caches,meter):
    ref=entry['footer_reference']
    if 'member' in ref:
        packed=caches[ref['file']].read(ref['member'])
        need(len(packed)==ref['member_bytes'] and sha(packed)==ref['sha256'],'cached footer binding')
    else:
        off=ref['offset_to_footer']
        n=ref['footer_body_bytes']+8
        need(off+n==entry['source_pin']['bytes'] and meter.footer_bytes+n<=FOOTER_CAP,'open footer bounds')
        with path.open('rb',buffering=0) as f:
            f.seek(off)
            body=f.read(n)
        meter.footer_bytes+=len(body)
        meter.footers.append([entry['source_pin']['path'],off,len(body),sha(body)])
        need(len(body)==n and struct.unpack('<I4s',body[-8:])==(n-8,b'PAR1'),'source footer mismatch')
        packed=b'PAR1'+body
    return pq.ParquetFile(pa.BufferReader(packed)).metadata

def scan_role(path,entry,caches,meter):
    pin=entry['source_pin']
    stat_pin(path,pin)
    metadata=get_metadata(path,entry,caches,meter)
    groups=[]
    projected=0
    with SelectedPages(path,entry,meter) as raw:
        file=pq.ParquetFile(pa.PythonFile(raw),metadata=metadata,pre_buffer=False)
        names=[metadata.schema.column(i).name for i in range(metadata.num_columns)]
        expected=entry['columns']
        column_indexes=[names.index(n) for n in expected]
        for g in entry['groups']:
            rg=metadata.row_group(g['row_group'])
            actual=[]
            for i in column_indexes:
                col=rg.column(i)
                actual.append([min(x for x in (col.data_page_offset,col.dictionary_page_offset)
                                   if x is not None and x>0),col.total_compressed_size,col.total_uncompressed_size])
            need(actual==g['spans_by_column'] and rg.num_rows==g['rows'],'metadata group span drift')
            raw.remaining={(s,n) for s,n,_ in actual}
            raw.rg=g['row_group']
            table=file.read_row_group(raw.rg,columns=expected,use_threads=False)
            need(not raw.remaining and table.num_rows==g['rows'] and set(table.column_names)==set(expected),
                 'projection schema, row count or byte proof')
            table=table.select(expected)
            projected+=table.num_rows
            wanted=pa.array(g['selected_ordinals'],type=pa.int64())
            filtered=table.filter(pc.is_in(table[ORD],value_set=wanted))
            ordinals=filtered[ORD].to_pylist()
            need(len(ordinals)==len(set(ordinals)) and set(ordinals)==set(g['selected_ordinals']),
                  'filtered actual ordinal differs')
            groups.append(filtered)
            meter.groups.append([pin['path'],entry['kind'],raw.rg,table.num_rows,len(ordinals)])
            del table
            need(rss()<=RSS_CAP,'RSS after filtering')
    stat_pin(path,pin)
    data=pa.concat_tables(groups).sort_by(ORD)
    need(data.num_rows==entry['required_ordinal_count'],'per-role candidate count changed')
    return data,projected

def ipc_bytes(table):
    sink=pa.BufferOutputStream()
    opt=pa.ipc.IpcWriteOptions(compression='zstd')
    with pa.ipc.new_file(sink,table.schema,options=opt) as out:
        out.write_table(table)
    return sink.getvalue().to_pybytes()

def parquet_bytes(table):
    sink=pa.BufferOutputStream()
    pq.write_table(table,sink,compression='zstd')
    return sink.getvalue().to_pybytes()

def calendar(data):
    reader=csv.DictReader(io.StringIO(gzip.decompress(data).decode('utf-8-sig')))
    c=next((s for s in ('date','session_date','session') if s in reader.fieldnames),reader.fieldnames[0])
    days,clocks=[],[]
    for r in reader:
        days.append(date.fromisoformat(r[c]))
        clocks.append(datetime.fromisoformat(r['close']).astimezone(timezone.utc))
    need(days==sorted(set(days)),'calendar session sequence')
    return days,clocks

def next_model(fact,quality,days,clocks):
    filing=fact['date']
    rp=fact['reportperiod']
    pd=fact['public_date']
    if fact['dimension'] not in ('ARY','ARQ') or fact['revision_state']!='AR' or fact['history_use_restriction']!=0:
        return None,'AR_SOURCE_ROLE_NOT_ELIGIBLE'
    if not filing or not rp or not pd or pd!=filing or filing<rp:
        return None,'UNRESOLVED_FILING_REPORT_DATE_CONTEXT'
    if any(quality.get(key)!=0 or quality.get('domain__'+key)!=0 for key in ('date','reportperiod','dimension')):
        return None,'UNRESOLVED_FILING_DATE_FIELD_QUALITY'
    i=bisect_right(days,filing)
    if i==len(days):
        return None,'NO_STRICTLY_NEXT_NASDAQ_SESSION_IN_BOUND_CALENDAR'
    return clocks[i],'AR_FILING_DAY_STRICT_NEXT_NASDAQ_CLOSE_ASSUMPTION'

def lex(x):
    return x.isoformat() if hasattr(x,'isoformat') else x

def identity_report(fact,quality,locator,evidence,notices,days,clocks):
    raw_native=fact['native_security_id']
    sid='SHARADAR:'+str(raw_native) if raw_native is not None else None
    source_matches=all(lex(fact[f])==locator[k] for f,k in
        [('ticker','k0'),('dimension','k1'),('date','k2'),('reportperiod','k3')])
    clock,clock_status=next_model(fact,quality,days,clocks)
    candidates=[]
    for requested in locator['candidate_security_ids']:
        identity=evidence[requested]
        matches=[r for r in identity['master_rows'] if r['current_ticker']==fact['ticker']]
        if not source_matches:
            state='HELD_FACT_AND_KEY_LEXEME_CONFLICT'
        elif sid is None or fact['native_key_state']!='EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME':
            state='HELD_DECODED_NATIVE_UNRESOLVED'
        elif requested!=sid:
            state='HELD_DECODED_NATIVE_DIFFERS'
        elif len(matches)==1:
            state='DIRECT_NATIVE_MATCH_SNAPSHOT_ENTITY_CURRENCY_ONLY'
        else:
            state='HELD_RELATED_TICKER_HISTORICAL_ENTITY_NOT_PROVEN'
        current=matches[0] if len(matches)==1 else None
        candidates.append(dict(requested_native_id=requested,relation_state=state,
            identical_decoded_native=bool(requested==sid),current_snapshot_ticker_match=bool(current),
            snapshot_currency=current['currency_snapshot'] if current else None,
            snapshot_cik_candidate=current['cik_candidate'] if current else None,
            snapshot_identity_source_record=current['csv_record_number'] if current else None,
            historical_currency_and_identity_proven=False))
    note_refs=[x['source_csv_record_number'] for x in notices if (sid is not None and sid==x['snapshot_notice_native_id'])
               or set(locator['candidate_security_ids']).intersection(x['candidate_security_ids'])]
    return dict(parquet_physical_ordinal=fact[ORD],source_ar_public_date=lex(fact['public_date']),
        ticker=fact['ticker'],actual_published_at=None,actual_available_at=None,
        research_assumed_available_at=lex(clock),availability_model_status=clock_status,
        decoded_native_id=sid,native_key_state=fact['native_key_state'],source_key_context_equal=source_matches,
        candidate_native_states=candidates,notice_candidate_source_record_numbers=note_refs,
        notice_scope_resolved=False,source_key_locator=locator)

def assemble_inputs(meter):
    m56=meter.manifest(D56,M56)
    m55=meter.manifest(D55,M55)
    path=D56/'complete_numeric_readset.json'
    plan=json.loads(meter.control(path,m56[str(path)]))
    need(plan['status']=='COMPLETE_EXACT_FACT_QUALITY_PROJECTION_PLAN_NO_VALUE_PAGE_READ'
         and plan['expected_numeric_quality_column_pages_bytes']==BODY_EXPECTED,'D56 plan state')
    paths={}
    for name,pin in plan['scoped_reference_inputs'].items():
        path=Path(pin['path'])
        need(pin==m55[str(path)] and path.parent==D55/'run_v2','scoped reference pin')
        paths[name]=meter.control(path,pin)
    loc_path=D55/'run_v2/candidate_locators.ndjson'
    locs=[json.loads(line) for line in meter.control(loc_path,m55[str(loc_path)]).splitlines()]
    locators={r[ORD]:r for r in locs}
    need(len(locs)==len(locators)==722,'locator cardinality')
    cache_names={r['footer_reference']['file'] for r in plan['files'] if 'file' in r['footer_reference']}
    caches={}
    for name in sorted(cache_names):
        path=D56/name
        caches[name]=zipfile.ZipFile(io.BytesIO(meter.control(path,m56[str(path)])))
    sides={k:set() for k in ('facts','quality')}
    pairs={}
    root=Path(plan['g5_root'])
    for e in plan['files']:
        role=e['kind']
        part=e['part_id']
        pair=pairs.setdefault(part,{})
        need(role not in pair,'duplicate role')
        pair[role]=e
        path=root/e['source_pin']['path']
        need(path.resolve()==path and path.is_relative_to(root) and path.name==role+'.parquet','source path role')
        stat_pin(path,e['source_pin'])
        for g in e['groups']:
            s=set(g['selected_ordinals'])
            need(not sides[role].intersection(s),'duplicated ordinal preflight')
            sides[role].update(s)
            need(all(locators[o]['part_id']==part for o in s),'locator and role part mismatch')
    need(len(pairs)==175 and sides['facts']==sides['quality']==set(locators),'exact two-sided preflight')
    return plan,pairs,root,locators,caches,paths

def run():
    out=HERE/'run_v1'
    need(shutil.disk_usage(HERE).free>=RESERVE+OUTPUT_CAP,'disk reserve')
    out.mkdir(exist_ok=False)
    parts=out/'committed'
    parts.mkdir()
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    m=Meter()
    status='FAILED_RETAINED'
    committed=[]
    out_bytes=0
    error=None
    start=datetime.now(timezone.utc).isoformat()
    checkpoint(out/'started.json',dict(pid=os.getpid(),started_utc=start))
    print(json.dumps(dict(stage='START',pid=os.getpid())),flush=True)
    try:
        plan,pairs,root,locators,caches,refs=assemble_inputs(m)
        routes=json.loads(refs['ticker_routes.json'])
        evidence=json.loads(refs['identity_route_evidence.json'])
        notices=json.loads(refs['notice_candidates.json'])['selected']
        need(set(routes)==set(evidence) and len(routes)==14,'reference scope')
        days,clocks=calendar(refs['XNAS_alias_schedule_1971_2026.csv.gz'])
        fact_tables=[]
        quality_tables=[]
        records=[]
        proj=Counter()
        numeric=set(plan['role_columns']['facts'][7:37])
        print(json.dumps(dict(stage='PLAN_AND_SCOPED_REFERENCE_PRECHECK_OK',pairs=len(pairs),
                              logical_source_body=BODY_EXPECTED,scope='no factor formula')),flush=True)
        for i,(part,pair) in enumerate(sorted(pairs.items()),1):
            sliced={}
            for role in ('facts','quality'):
                one=pair[role]
                table,n=scan_role(root/one['source_pin']['path'],one,caches,m)
                sliced[role]=table
                proj[role]+=n
            f,q=sliced['facts'],sliced['quality']
            ords=f[ORD].to_pylist()
            need(ords==q[ORD].to_pylist(),'decoded facts and quality ordinals differ')
            need(all(f.schema.field(n).type==pa.decimal256(76,18) for n in numeric),'fact serialization changed decimal')
            evidence_fields=['ticker','dimension','date','reportperiod','public_date','revision_state',
                             'history_use_restriction','native_security_id','native_key_state',ORD]
            quality_fields=[k for r in ('date','reportperiod','dimension') for k in (r,'domain__'+r)]
            for fact,quality in zip(f.select(evidence_fields).to_pylist(),q.select(quality_fields).to_pylist(),strict=True):
                records.append(identity_report(fact,quality,locators[fact[ORD]],evidence,notices,days,clocks))
            # Both filtered Arrow IPC objects are written before publishing the same commit.
            fb,qb=ipc_bytes(f),ipc_bytes(q)
            out_bytes+=len(fb)+len(qb)
            need(out_bytes<OUTPUT_CAP-(4<<20) and shutil.disk_usage(HERE).free>=RESERVE,'commit space cap')
            filef=install(parts/f'{part}_facts.arrow',fb)
            fileq=install(parts/f'{part}_quality.arrow',qb)
            comm=dict(part_id=part,ordinals=ords,facts=filef,quality=fileq)
            checkpoint(parts/f'{part}.json',comm)
            committed.append(comm)
            fact_tables.append(f)
            quality_tables.append(q)
            if i%50==0:
                print(json.dumps(dict(stage='PART_PROGRESS',parts=i,source_bytes=m.body,selected=len(records))),flush=True)
        for c in caches.values():
            c.close()
        fact=pa.concat_tables(fact_tables).sort_by(ORD)
        qual=pa.concat_tables(quality_tables).sort_by(ORD)
        original_ord=fact[ORD].to_pylist()
        need(original_ord==qual[ORD].to_pylist()==sorted(locators) and len(records)==722,'global ordinal join')
        need(m.body==BODY_EXPECTED and m.footer_bytes==FOOTER_EXPECTED and len(m.pages)==42713 and len(m.groups)==706,
             'complete actual byte and group totals')
        need(proj=={'facts':2513472,'quality':2513472},'physical row totals')
        facts=install(out/'candidate_facts.parquet',parquet_bytes(fact))
        quality=install(out/'candidate_field_quality.parquet',parquet_bytes(qual))
        recs=sorted(records,key=lambda r:r[ORD])
        native=install(out/'identity_clock_notice.ndjson',b''.join(json_bytes(r) for r in recs))
        clock_table=pa.table({ORD:pa.array(original_ord,type=pa.int64()),
             'actual_published_at':pa.nulls(722,type=TIME),'actual_available_at':pa.nulls(722,type=TIME),
             'research_assumed_available_at':pa.array([
                 datetime.fromisoformat(x['research_assumed_available_at']) if x['research_assumed_available_at'] else None
                 for x in recs],type=TIME),
             'availability_model_status':pa.array([x['availability_model_status'] for x in recs])})
        clock=install(out/'candidate_clock.parquet',parquet_bytes(clock_table))
        result=dict(status='COMPLETE_722_CANDIDATE_FACT_QUALITY_MATERIALIZATION_ONLY',
              fact_rows=722,quality_rows=722,ordinal_unique_bidirectional_match=True,parts=len(committed),
              output=[facts,quality,native,clock],physical_rows_by_role=proj,
              total_candidate_states=Counter(x['relation_state'] for rec in recs for x in rec['candidate_native_states']),
              reviewed_related_input_candidates=sum(not s['current_snapshot_ticker_match']
                    for rec in recs for s in rec['candidate_native_states']),
              availability_model_states=Counter(x['availability_model_status'] for x in recs),
              actual_published_at_nonnull=0,actual_available_at_nonnull=0,
              audience_scope='physical ARY/ARQ facts and evidence only',
              real_source_keys_and_full_references_reads=0,formula_or_effect_runs=0)
        checkpoint(out/'result.json',result)
        status=result['status']
        print(json.dumps(result,ensure_ascii=False),flush=True)
    except BaseException as exc:
        error=dict(type=type(exc).__name__,text=str(exc))
        raise
    finally:
        pages=gzip.compress(json_bytes(dict(pages=m.pages,footer_reads=m.footers,decoded_groups=m.groups)),compresslevel=5)
        ledger=install(out/'exact_source_ledger.json.gz',pages)
        checkpoint(out/'execution.json',dict(status=status,pid=os.getpid(),started_utc=start,
               finished_utc=datetime.now(timezone.utc).isoformat(),body_source_bytes=m.body,footer_source_bytes=m.footer_bytes,
               control_with_cached_footers_bytes=m.control_bytes,control=m.controls,committed_parts=len(committed),
               actual_source_ranges=len(m.pages),actual_footer_ranges=len(m.footers),read_ledger=ledger,
               rss_bytes=rss(),threads=[pa.cpu_count(),pa.io_thread_count()],error=error))
        need(sum(x.stat().st_size for x in out.rglob('*') if x.is_file())<OUTPUT_CAP,'final output cap')

if __name__=='__main__':
    run()
