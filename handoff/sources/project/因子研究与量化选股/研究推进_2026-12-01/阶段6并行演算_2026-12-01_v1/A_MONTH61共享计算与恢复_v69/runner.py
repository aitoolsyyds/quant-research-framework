"""Bounded MONTH61 calibration. Only fixture mode is released in A69."""
import argparse
from collections import Counter, defaultdict
from contextlib import ExitStack, contextmanager
from decimal import Decimal
import fcntl
import gzip
import io as binary
import json
import os
from pathlib import Path
import resource
import shutil
import sys
import time
from uuid import uuid4

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from supply import (A68, ART, B52, CLOCK, CTL, CUTOFF, Engine, HOME, MAX_DAYS, MAX_OBS, MIB,
                    N, PINS, REAL, SCOPE, check, members, module, sha, standard_key, wire)

CAP = dict(control=64*MIB, a68_encoded_plus_decode=128*MIB, active_arrow=128*MIB,
           output=256*MIB, rss=1024*MIB, disk=8*1024*MIB, threads=2)
RUNTIME = N.parent/'阶段5顺序数据验收/B_全局清洗底座/engine_comparison_v1/runtime'
BOARD = N.parents[1]


def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)


def sync_dir(path):
    fd=os.open(path,os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def put(path,b):
    with path.open('xb') as f:
        f.write(b)
        f.flush()
        os.fsync(f.fileno())
    sync_dir(path.parent)


def save(path,obj):
    put(path,wire(obj)+b'\n')


def fp(b):
    return dict(bytes=len(b),sha256=sha(b))


def fresh_bytes(path,b,pin):
    expect={'sha256':pin} if isinstance(pin,str) else {k:pin[k] for k in ('bytes','sha256')}
    actual=fp(b)
    check(all(actual[k]==v for k,v in expect.items()),'A69_READER_PIN:'+str(path))
    return b


class Reads:
    def __init__(self,mode,root):
        self.mode,self.root=mode,root
        self.allowed={}
        self.categories={}
        self.events=[]
        self.bytes=Counter()
        self.cache={}
        sys.addaudithook(self.audit)

    def register(self,mapping,category='control'):
        for path,pin in mapping.items():
            path=Path(path)
            check(path==path.resolve(),'A69_LINK_OR_NONCANONICAL_INPUT')
            if path in self.allowed:
                check(self.allowed[path]==pin and self.categories[path]==category,'A69_CHANGED_READ_CLASS')
            else:
                self.allowed[path]=pin
                self.categories[path]=category

    def audit(self,event,args):
        if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
            return
        p=Path(os.fsdecode(args[0])).absolute()
        if not p.is_relative_to(BOARD):
            return
        if args[2]&(os.O_CREAT|os.O_WRONLY|os.O_TRUNC|os.O_RDWR):
            check(p.is_relative_to(self.root),'A69_WRITE_OUTSIDE_OWNED_RUN')
            return
        if p.is_relative_to(self.root):
            return
        # Imported public computation code may use the existing installed Polars files.
        category=self.categories.get(p)
        if category is None and (p.is_relative_to(RUNTIME) and p.suffix in {'.py','.pyc','.so'}):
            category='control'
        if category is None and p in {HOME/'supply.py',HOME/'runner.py',HOME/'fixture.py'}:
            category='control'
        check(category is not None,'A69_UNLISTED_OPEN:'+str(p))
        check(self.mode==REAL or category=='control','A69_FIXTURE_CANNOT_OPEN_REAL_PAYLOAD')
        size=p.stat().st_size
        if category=='control':
            check(self.bytes[category]+size<=CAP['control'],'A69_CONTROL_CAP')
        elif category in ('a68','a68_public'):
            check(self.bytes[category]+size<=CAP['a68_encoded_plus_decode'],'A69_ENCODED_INPUT_CAP')
            check(not any(x['path']==str(p) for x in self.events),'A69_A68_INPUT_OPENED_TWICE')
        self.bytes[category]+=size
        self.events.append(dict(path=str(p),category=category,bytes=size))

    def read(self,path):
        path=Path(path)
        if path in self.cache:
            return self.cache[path]
        before=path.stat()
        b=path.read_bytes()
        after=path.stat()
        check((before.st_size,before.st_mtime_ns,before.st_ino)==(after.st_size,after.st_mtime_ns,after.st_ino)
              and len(b)==before.st_size,'A69_INPUT_CHANGED_DURING_READ')
        fresh_bytes(path,b,self.allowed[path])
        if self.categories[path]=='control':
            self.cache[path]=b
        return b

    def json(self,path):
        return json.loads(self.read(path))


def owned(path,pin=None):
    b=path.read_bytes()
    return b if pin is None else fresh_bytes(path,b,pin)


def encode_refs(sessions,refs):
    rf=dict(refs['rf'],rows=[dict(r,value=None if r['value'] is None else str(r['value'])) for r in refs['rf']['rows']])
    check(all(r['value'] is None or type(r['value']) is Decimal for r in refs['rf']['rows']),'A69_DECIMAL_REFERENCE_DTO')
    return dict(sessions=sessions,references=dict(refs,rf=rf))


def decode_refs(doc):
    rf=doc['references']['rf']
    for r in rf['rows']:
        if r['value'] is not None:
            r['value']=Decimal(r['value'])
    return doc['sessions'],doc['references']


def verify_targets(targets,source_ids,*,real):
    requested=set()
    clocks={}
    for item in targets:
        n,p,e,score,q=(item[k] for k in ('native_security_id','period_id','observation_end','score_at','qualification_model_clock'))
        check(type(n)is int and n>0 and len(p)==6 and p==e[:7].replace('-','') and score==q
              and item.get('actual_published_at') is None and item['raw_keys']==61,'A69_TARGET_AXIS')
        check((p not in clocks or clocks[p]==(e,score)) and (n,p) not in requested,'A69_DUPLICATE_OR_INCONSISTENT_TARGET')
        requested.add((n,p))
        clocks[p]=(e,score)
    key_axis=sorted((p,n,s,'raw') for n,p in requested for s in source_ids)
    if real:
        early=[k for k in key_axis if k[0]<=CUTOFF]
        late=[k for k in key_axis if k[0]>CUTOFF]
        check((len(requested),len({k[0] for k in requested}),len(early),len(late))==(267,90,5856,10431)
              and len([x for x in targets if x['native_security_id'] in (641563,641950)])==38,
              'A69_EXACT_CALIBRATION_SCOPE')
        check(sha(wire(early))=='e2ce15270ea337cc0422c1aded3e531056b8ce5214cfbbcd6804c017ed2f2eb3'
              and sha(wire(late))=='ce2a093b9b69b6025f58b075468a662121f5f6aba2a146ea4407acf463a55d7c',
              'A69_FROZEN_PREFIX_AND_REMAINDER_AXES')
    return key_axis


def controls(engine,rx):
    frozen=members(rx.json(A68/'delivery_manifest.json'))
    member_receipt=rx.json(CTL/'A68校准输入交付成员中控核验_v1.json')
    check(member_receipt['manifest_sha256']==PINS[A68/'delivery_manifest.json']
          and member_receipt['members']==52 and member_receipt['observations']==260754,'A69_A68_FROZEN_MEMBERS')
    take=lambda n:rx.json(A68/'materialized_v1'/n)
    rel=['CACHE_COMPLETE.json','prepared_manifest.json','targets.json','conversion_contract.json']
    rx.register({A68/'materialized_v1'/n:frozen['materialized_v1/'+n] for n in rel})
    done,plan,axis,contract=(take(n) for n in rel)
    check(done['complete'] is True and done['formula_calls']==plan['formula_runs']==0
          and done['run_id']==axis['run_id']==plan['run_id'] and axis['contract']==CLOCK
          and done['priced_observations']==260754 and len(plan['output_parts'])==14,'A69_COMPLETED_A68_ONLY')
    check(done['prepared_manifest']['sha256']==frozen['materialized_v1/prepared_manifest.json']['sha256']
          and any(c['path']==str(A68/'materialized_v1/targets.json')
                  and c['sha256']==frozen['materialized_v1/targets.json']['sha256'] for c in plan['control_pins']),
          'A69_INTERNAL_CACHE_BINDINGS')
    check(set(axis['source_ids'])==set(engine.catalog)==set(plan['source_ids']), 'A69_EXACT_SOURCE_UNION')
    keys=verify_targets(axis['targets'],axis['source_ids'],real=True)
    check(sha(wire(keys))==axis['expected_key_sha256'],'A69_A68_KEY_DIGEST')
    expected_units=engine.descriptor['units']
    expected_price={f:expected_units['open/high/low/close'] if f in ('high','low','close') else expected_units[f]
                    for f in engine.units}
    check(expected_price==contract['pricing'] and contract['source_file']==engine.descriptor['source']
          and contract['published_at'] is contract['available_at'] is None
          and contract['qualification_score_model']==CLOCK,'A69_A68_UNIT_SNAPSHOT_AND_CLOCK')
    rx.register({A68/'projection_domain.py':frozen['projection_domain.py']})
    projection=module('_a69_a68_schema',A68/'projection_domain.py',rx.read(A68/'projection_domain.py'))
    return plan,axis,contract,frozen,projection,keys


def real_inputs(engine,rx,release_path,phase):
    plan,axis,contract,frozen,project,keys=controls(engine,rx)
    check(release_path is not None and release_path.parent==CTL and release_path.suffix=='.json',
          'A69_REAL_CALIBRATION_AWAITING_CONTROLLER_RUN_RELEASE')
    # Future controller release is read only after binding exact metadata, before any market bytes.
    # C76 QA and its independent expectation are pins only in this runner, never math inputs.
    pin_release=release_path.stat().st_size
    check(pin_release<2*MIB, 'A69_CONTROLLER_RELEASE_SIZE')
    # A non-fixed name/hash is deliberate because the real run remains unreleased in this delivery.
    rx.register({release_path:{'bytes':pin_release,'sha256':os.environ.get('A69_CONTROLLER_RELEASE_SHA256')}})
    release=rx.json(release_path)
    check(release['scope_profile']==SCOPE and release['real_calculation_released'] is True
          and release['a68_manifest_sha256']==PINS[A68/'delivery_manifest.json']
          and release['target_axis_sha256']==axis['expected_key_sha256']
          and release['expected_keys']==16287
          and isinstance(release['independent_input_qa_sha256'],str) and len(release['independent_input_qa_sha256'])==64
          and isinstance(release['independent_expectations_sha256'],str) and len(release['independent_expectations_sha256'])==64,
          'A69_REAL_CALIBRATION_AWAITING_CONTROLLER_RUN_RELEASE')
    check(phase!='baseline' or release.get('baseline_comparison_released') is True,'A69_BASELINE_NOT_RELEASED')

    fixed=defaultdict(dict)
    for r in plan['public_references']:
        p=A68/'materialized_v1'/r['relative_path']
        check(p==Path(r['path']) and frozen[str(p.relative_to(A68))]['sha256']==r['sha256'],
              'A69_REFERENCE_COPY_IDENTITY')
        check(engine.m52['public_reference_buffers/'+p.name]['sha256']==r['sha256'],'A69_FF3_VINTAGE_DRIFT')
        rx.register({p:{k:r[k] for k in ('bytes','sha256')}},'a68_public')
        fixed[p.name]=dict(pin={k:r[k] for k in ('bytes','sha256')},path=p)
    sessions,refs=engine.references({n:rx.read(x['path']) for n,x in fixed.items()},{n:x['pin'] for n,x in fixed.items()})
    check(rx.bytes['a68_public']==301548 and len(fixed)==3,'A69_REFERENCE_EXACT_THREE')
    max_obs=axis['max_observation_end_by_native']

    def quotes():
        decoded=0
        for entry in plan['output_parts']:
            pin=entry['payload']
            path=A68/'materialized_v1'/pin['relative_path']
            check(path==Path(pin['path']) and pin['sha256']==frozen[str(path.relative_to(A68))]['sha256'],'A69_A68_PART_PIN')
            rx.register({path:{k:pin[k] for k in ('bytes','sha256')}},'a68')
            b=rx.read(path)
            table=pq.ParquetFile(pa.BufferReader(b)).read(use_threads=False)
            decoded+=table.nbytes
            rx.bytes['a68_decoded_arrow']=decoded
            check(rx.bytes['a68']+decoded<=CAP['a68_encoded_plus_decode'] and table.schema.equals(project.SCHEMA)
                  and len(table)==entry['selected_rows'],'A69_A68_ENCODED_AND_DECODED_TYPED_CAP')
            check(project.exact_hash(table)==entry['logical_row_and_value_sha256'],'A69_A68_LOGICAL_ROWS')
            yield table
        check(rx.bytes['a68']==8916884,'A69_A68_EXACT_ENCODED_CACHE_FOOTPRINT')

    ns=contract['carrier_namespace']['2']['mappings']
    namespace=dict(overlay_ids=sorted(map(int,ns)),overlay_tickers={k:v['source_ticker'] for k,v in ns.items()},
          separation={k:v['ordinary_observation_start'] for k,v in ns.items()},
          carriers={f'{1 if x["source"]=="typed" else 2}:{x["group"]}':
                dict(start=x['initial_carrier_rg_ordinal'],rows=x['source_group_rows']) for x in plan['output_parts']})
    return dict(targets=axis['targets'],sources=axis['source_ids'],sessions=sessions,refs=refs,schema=project.SCHEMA,
                namespace=namespace,quotes=quotes(),expected_rows=260754,max_observed=max_obs,
                parent_identity=dict(a68=PINS[A68/'delivery_manifest.json'],release=sha(rx.read(release_path)),
                       input_qa=release['independent_input_qa_sha256'],independent_expected=release['independent_expectations_sha256'],
                       keys_sha256=axis['expected_key_sha256']))


def output_guard(work,extra=0):
    used=sum(p.stat().st_size for p in work.rglob('*') if p.is_file())
    check(used+extra<CAP['output'] and rss()<CAP['rss'] and shutil.disk_usage(work).free>=CAP['disk'],
          'A69_OUTPUT_RSS_OR_DISK_CAP')


def input_stage(root,engine,rx,src,code_hash,logical_hash):
    temp=root/('prepare_'+uuid4().hex)
    temp.mkdir()
    partitions=defaultdict(list)
    amounts=Counter()
    observed_bytes=0
    count=0
    target_native={n for n in map(int,src['max_observed'])}
    seen_original=set()
    for table in src['quotes']:
        check(table.schema.equals(src['schema']),'A69_EXACT_PROJECTION_SCHEMA')
        for n in pc.unique(table['native_security_id']).to_pylist():
            check(n in target_native,'A69_NONTARGET_CACHE_NATIVE')
            t=table.filter(pc.equal(table['native_security_id'],n))
            check(pc.max(t['date']).as_py().isoformat()<=src['max_observed'][str(n)],'A69_PRICE_PAST_NATIVE_STOP')
            for o in t['source_row_id'].to_pylist():
                check(type(o)is int and o not in seen_original,'A69_UNIQUE_ORIGINAL_ORDINAL')
                seen_original.add(o)
            partitions[n].append(t)
            amounts[n]+=len(t)
            count+=len(t)
            observed_bytes+=t.nbytes
        check(count<=MAX_OBS and observed_bytes+table.nbytes<=CAP['active_arrow'] and rss()<CAP['rss'],
              'A69_CALIBRATION_300K_OR_ACTIVE_ARROW_CAP')
    check(count==src['expected_rows'] and all(n<=MAX_DAYS for n in amounts.values()),'A69_CACHE_TOTAL_OR_NATIVE_LIMIT')
    parts={}
    for n in sorted(target_native):
        t=pa.concat_tables(partitions.pop(n)) if n in partitions else pa.Table.from_batches([],schema=src['schema'])
        stream=pa.BufferOutputStream()
        pq.write_table(t,stream,compression='zstd')
        payload=stream.getvalue().to_pybytes()
        path=temp/f'{n}.parquet'
        output_guard(root,len(payload)+MIB)
        put(path,payload)
        parts[str(n)]=dict(fp(payload),rows=len(t),arrow_bytes_at_write=t.nbytes,logical_sha256=logical_hash(t),path=path.name)
    dto=wire(encode_refs(src['sessions'],src['refs']))
    output_guard(root,len(dto)+MIB)
    put(temp/'references.json',dto)
    identity=dict(scope_profile=SCOPE,origin=engine.origin,parent=src['parent_identity'],
        input_pins=engine.bindings,adapter_sha256=code_hash,targets=src['targets'],source_ids=src['sources'],
        namespace=src['namespace'],native_parts=parts,reference_dto=fp(dto),observations=count)
    run_id=sha(wire(identity))
    save(temp/'input_manifest.json',dict(identity=identity,run_id=run_id))
    output_guard(root)
    os.rename(temp,root/'input')
    sync_dir(root)
    return dict(identity=identity,run_id=run_id)


class CompressedBudget:
    def __init__(self,max_bytes):
        self.remaining=max_bytes


class CappedStream:
    def __init__(self,raw,budget):
        self.raw,self.budget=raw,budget

    def write(self,data):
        check(len(data)<=self.budget.remaining,'A69_COMPRESSED_SHARD_OUTPUT_CAP')
        count=self.raw.write(data)
        self.budget.remaining-=count
        return count

    def flush(self):
        return self.raw.flush()


class YearPart:
    """Write canonical rows with one capped gzip stream per active year."""
    def __init__(self,root,year,stack,budget):
        self.path=root/year
        self.path.mkdir()
        self.raw=stack.enter_context((self.path/'features.jsonl.gz').open('xb',buffering=0))
        self.gz=stack.enter_context(gzip.GzipFile(filename='',fileobj=CappedStream(self.raw,budget),mode='wb',mtime=0,compresslevel=6))
        self.keys=set()
        self.states=Counter()

    def write(self,row):
        k=standard_key(row)
        check(k not in self.keys,'A69_DUPLICATE_YEAR_KEY')
        self.keys.add(k)
        self.gz.write(wire(row)+b'\n')
        self.states[row['state']]+=1


def verify_year(directory,year,expected,identity,*,existing):
    part=directory/'features.jsonl.gz'
    check(part.stat().st_size<CAP['output'],'A69_VERIFY_COMPRESSED_SHARD_CAP')
    payload=owned(part)
    pin=fp(payload)
    known=set()
    complete=Counter()
    check(len(payload)<CAP['output'] and rss()<CAP['rss'],'A69_VERIFY_COMPRESSED_SHARD_CAP')
    from hashlib import sha256
    plain=sha256()
    with gzip.open(binary.BytesIO(payload),'rb') as f:
        for line in f:
            plain.update(line)
            row=json.loads(line)
            k=standard_key(row)
            check(k in expected and k not in known and row['typed_supply_manifest_hash']==identity
                  and row['scope_profile']==SCOPE,'A69_UNEXPECTED_COMMITTED_KEY_OR_IDENTITY')
            known.add(k)
            complete[row['state']]+=1
    check(known==expected,'A69_INCOMPLETE_YEAR_KEYS')
    actual=dict(year=year,run_id=identity,keys=len(known),key_sha256=sha(wire(sorted(known))),
       states=dict(complete),plain_sha256=plain.hexdigest(),compressed=pin,readback='COMPLETE')
    if existing:
        check(json.loads(owned(directory/'commit.json'))==actual,'A69_COMMITTED_SHARD_DRIFT')
    else:
        save(directory/'commit.json',actual)
    return actual


def run_phase(engine,rx,root,input_meta,phase,project):
    attempt=root/('attempt_'+phase+'_'+uuid4().hex)
    attempt.mkdir()
    identity=input_meta['identity']
    rid=input_meta['run_id']
    check(sha(wire(identity))==rid and identity['origin']==engine.origin
          and identity['input_pins']==engine.bindings and identity['scope_profile']==SCOPE,
          'A69_RESUME_IDENTITY_PIN')
    destination=root/('baseline' if phase=='baseline' else 'shards')
    destination.mkdir(exist_ok=True)
    by_year=defaultdict(set)
    for key in verify_targets(identity['targets'],identity['source_ids'],real=engine.origin==REAL):
        by_year[key[0][:4]].add(key)
    completed={}
    committed={p.name for p in destination.iterdir()}
    check(committed<=by_year.keys(),'A69_UNKNOWN_COMMITTED_YEAR')
    for year in sorted(committed):
        completed[year]=verify_year(destination/year,year,by_year[year],rid,existing=True)
    pre={y for y in by_year if y<=CUTOFF[:4]}
    if phase=='resume':
        check(pre<=completed.keys() and (root/'prefix_receipt.json').is_file(),'A69_PREFIX_NOT_COMMITTED')
        prefix=json.loads(owned(root/'prefix_receipt.json'))
        check(prefix['run_id']==rid and prefix['phase']=='prefix'
              and all(completed[y]==prefix['completed'][y] for y in pre),'A69_PREFIX_RECEIPT_DRIFT')
    elif phase=='prefix':
        check(committed<=pre,'A69_CANNOT_REENTER_PREFIX_AFTER_RESUME')
    pending=sorted((pre if phase=='prefix' else set(by_year))-completed.keys())
    if not pending:
        receipt=dict(status='NO_NEW_YEARS',phase=phase,completed=completed,run_id=rid,formula_contexts=0,
                     recovered_from_complete_durable_shards=True,actual_external_reads=dict(rx.bytes),pid=os.getpid())
        marker=root/(phase+'_receipt.json')
        if not marker.exists():
            save(marker,receipt)
        return receipt
    grouped=defaultdict(list)
    for row in identity['targets']:
        if row['period_id'][:4] in pending:
            grouped[row['native_security_id']].append(row)
    readback=binary.BytesIO(owned(root/'input/references.json',identity['reference_dto']))
    sessions,refs=decode_refs(json.load(readback))
    decoded=encoded=context_calls=0
    committed_and_inputs=sum(p.stat().st_size for p in root.rglob('*') if p.is_file())
    budget=CompressedBudget(CAP['output']-committed_and_inputs-2*MIB)
    check(budget.remaining>0,'A69_PENDING_SHARD_SPACE')
    with ExitStack() as stack:
        writers={y:YearPart(attempt,y,stack,budget) for y in pending}
        for n,targets in sorted(grouped.items()):
            spec=identity['native_parts'][str(n)]
            check(spec['path']==f'{n}.parquet','A69_OWNED_NATIVE_PATH')
            b=owned(root/'input'/spec['path'],spec)
            table=pq.ParquetFile(pa.BufferReader(b)).read(use_threads=False)
            check(len(table)==spec['rows'] and len(table)<=MAX_DAYS and table.schema.equals(project.SCHEMA) and project.exact_hash(table)==spec['logical_sha256']
                  and table.nbytes+len(b)<CAP['active_arrow'],'A69_CHECKPOINT_NATIVE_SHARD')
            decoded+=table.nbytes
            encoded+=len(b)
            context_calls+=1
            for row in engine.calculate(n,table,sessions,refs,identity['namespace'],
                                        sorted(targets,key=lambda t:t['period_id']),rid):
                writers[row['period_id'][:4]].write(row)
            output_guard(root)
            if context_calls%10==0 or context_calls==len(grouped):
                print(json.dumps(dict(stage='A69_CONTEXTS',pid=os.getpid(),phase=phase,
                       finished=context_calls,total=len(grouped),source_opens=rx.bytes['a68'])),flush=True)
    for y in pending:
        with (attempt/y/'features.jsonl.gz').open('rb') as f:
            os.fsync(f.fileno())
        completed[y]=verify_year(attempt/y,y,by_year[y],rid,existing=False)
        os.rename(attempt/y,destination/y)
        sync_dir(destination)
        print(json.dumps(dict(stage='A69_COMMITTED_YEAR',pid=os.getpid(),phase=phase,year=y,
                               keys=completed[y]['keys'])),flush=True)
    output_guard(root)
    reads=rx.bytes
    receipt=dict(phase=phase,run_id=rid,pid=os.getpid(),completed=completed,context_native_shards_read=context_calls,
                 decoded_native_cache_arrow_bytes=decoded,encoded_native_cache_bytes=encoded,formula_contexts=context_calls,
                 years_newly_committed=pending,actual_external_reads=dict(reads),read_events=rx.events,
                 original_quote_store_opens=0,actual_publication_known=False,
                 combined_scope_keys=sum(y['keys'] for y in completed.values()),peak_rss_bytes=rss(),
                 artifacts='gzip JSONL canonical, fixed float64 and inclusive exact leaf lists',
                 elapsed_seconds=time.monotonic()-START)
    save(root/(phase+'_receipt.json'),receipt)
    return receipt


@contextmanager
def exclusive(root):
    root.mkdir(exist_ok=True)
    with (root/'run.lock').open('a+b') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        try:
            yield
        finally:
            fcntl.flock(lock,fcntl.LOCK_UN)


START=time.monotonic()


def main():
    ap=argparse.ArgumentParser()
    group=ap.add_mutually_exclusive_group(required=True)
    group.add_argument('--fixture',action='store_true')
    group.add_argument('--real',action='store_true')
    ap.add_argument('--run-dir',type=Path,required=True)
    ap.add_argument('--phase',choices=['prefix','resume','baseline','preflight'],required=True)
    ap.add_argument('--release',type=Path)
    args=ap.parse_args()
    active=ART if args.fixture else REAL
    root=args.run_dir.resolve()
    check(root.is_relative_to(HOME) and root!=HOME,'A69_OWNED_OUTPUT_PATH')
    check(not args.fixture or args.release is None,'A69_ARTIFICIAL_CANNOT_USE_REAL_RELEASE')
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    check(shutil.disk_usage(HOME).free>CAP['disk']+CAP['output'],'A69_INITIAL_DISK_RESERVE')
    started=False
    with exclusive(root):
        rx=Reads(active,root)
        try:
            engine=Engine(rx,active)
            code=['runner.py','supply.py']+(['fixture.py'] if args.fixture else [])
            code_buffers={f:(HOME/f).read_bytes() for f in code}
            versions={f:sha(b) for f,b in code_buffers.items()}
            digest=sha(wire(versions))
            if args.phase=='preflight':
                plan,axis,_,frozen,_,keys=controls(engine,rx)
                out=dict(status='CODE_METADATA_ONLY_NO_REAL_CALCULATION',scope=SCOPE,clock=CLOCK,
                         target_security_months=len(axis['targets']),expected_keys=len(keys),
                         pre_cutoff_keys=sum(k[0]<=CUTOFF for k in keys),after_cutoff_keys=sum(k[0]>CUTOFF for k in keys),
                         pins=engine.bindings,codes=versions,
                         input_cache_candidates={p['payload']['relative_path']:{key:p['payload'][key] for key in ('sha256','bytes')}
                               for p in plan['output_parts']},
                         physical_cache_footprint=dict(compressed=plan['prepared_counts']['output_part_bytes'],
                            arrow_bytes_at_a68_write=plan['prepared_counts']['prepared_arrow_bytes'],
                            a69_post_decode_bytes_requires_real_read=True,public_ref_bytes=sum(p['bytes'] for p in plan['public_references'])),
                         release_required_from='C76 signed input acceptance and independent expectations, then controller scope release',
                         ledger=rx.events,counts=dict(rx.bytes),actual_result_open=0,actual_formula_calls=0,
                         rss_bytes=rss(),pid=os.getpid())
                save(root/'preflight.json',out)
                print(json.dumps(dict(stage='A69_METADATA_PASS',pid=os.getpid(),keys=len(keys),numeric_opens=0)),flush=True)
                return
            _,_,_,_,project,_=controls(engine,rx)
            if args.real:
                check(args.release is not None,'A69_REAL_CALCULATION_AWAITING_CONTROLLER_RUN_RELEASE')
            if (root/'input/input_manifest.json').exists():
                stored=json.loads(owned(root/'input/input_manifest.json'))
                check(stored['identity']['adapter_sha256']==digest,'A69_RESTART_CODE_DRIFT')
                if args.real:
                    release_path=args.release.resolve()
                    check(release_path.parent==CTL and release_path.suffix=='.json'
                          and release_path.stat().st_size<2*MIB,'A69_CONTROLLER_RELEASE_PATH')
                    release_sha=stored['identity']['parent']['release']
                    rx.register({release_path:release_sha})
                    check(sha(rx.read(release_path))==release_sha,'A69_RESTART_RELEASE_DRIFT')
                    check(args.phase!='baseline' or rx.json(release_path).get('baseline_comparison_released') is True,'A69_BASELINE_NOT_RELEASED')
            else:
                check(args.phase in ('prefix','baseline'),'A69_MISSING_PREPARED_INPUT')
                if args.fixture:
                    fixture=module('_a69_fixture',HOME/'fixture.py',code_buffers['fixture.py'])
                    src=fixture.fixture_inputs(engine,project.SCHEMA)
                else:
                    src=real_inputs(engine,rx,args.release.resolve(),args.phase)
                started=True
                stored=input_stage(root,engine,rx,src,digest,project.exact_hash)
                del src
            result=run_phase(engine,rx,root,stored,args.phase,project)
            print(json.dumps(dict(stage='A69_PHASE_COMPLETE',pid=os.getpid(),run_id=result['run_id'],phase=args.phase,
                       keys=sum(y['keys'] for y in result['completed'].values()),context_calls=result['formula_contexts'],
                       peak_rss=rss())),flush=True)
        except BaseException:
            import traceback
            save(root/('failed_'+args.phase+'_'+uuid4().hex+'.json'),dict(pid=os.getpid(),origin=active,
                 phase=args.phase,numeric_source_bytes=dict(rx.bytes),read_events=rx.events,
                 preparing_new_input=started,traceback=traceback.format_exc(),peak_rss=rss()))
            raise


if __name__=='__main__':
    main()
