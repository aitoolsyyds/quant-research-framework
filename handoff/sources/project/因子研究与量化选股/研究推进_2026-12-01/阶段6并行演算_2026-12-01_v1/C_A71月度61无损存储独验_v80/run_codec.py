"""Encode five released A70 result shards exactly once and verify the full wire."""
import argparse
import ast
from bisect import bisect_right
from collections import Counter
from hashlib import sha256
import gzip
import json
import os
from pathlib import Path
import resource
import shutil
import sys
import time
import traceback
from uuid import uuid4

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from codec import (CARRIER_NAMES, Decoder, Encoder, Geometry, SCHEMAS, STATES, VERSION,
                   need, parquet_table, restore_table, row_key)

H=Path(__file__).resolve().parent
P=H.parent
A66=P/'A_正式月度61网格与列式原型_v66'
A68=P/'A_MONTH61校准输入物化_v68'
A70=P/'A_月度61真实校准_v70'
C76=P/'C_A68月度61真实校准预期_v76'
SRC70=P/'A_MONTH61共享计算与恢复_v69'/'real_calibration_v70'/'shards'
DESCRIPTOR=P.parent/'阶段5顺序数据验收/G2_既有行情注册适配_v1/source_descriptor.json'
MIB=2**20
CAP=dict(input=128*MIB,control=32*MIB,rss=1024*MIB,output=128*MIB,disk=8192*MIB)
PINS={
    A66/'delivery_manifest.json':'ea8acad0e6ca15c2c8b1875cc475408ab9f04a1b45f2241a1be70dae57d05b28',
    A68/'delivery_manifest.json':'7479dc9027569d80b5a0a70dd3e219869d06f5006d1ca7dcd37604086cd89f55',
    A70/'delivery_manifest.json':'fbe5f51feb5e3ef27d2eaf78e91d497133f82e55ff13aed55cad307f8c0bcd95',
    C76/'delivery_manifest.json':'a1e5c2ca5f9cb2a25bba12e69b0a5bf58c7a24868f7251d32c9ce6dbec3c1861',
    DESCRIPTOR:'4672ac12721d4ec08c5e04e5870fd3b1472fb27685adbbcd0c389ed114257674',
}
PRODUCTION=H/'pilot_v1'
SOURCE_KEYS=16287
SOURCE_INPUT=86638814
C76_INPUT=11341104
DECLARED_YEARS={'2010','2019','2020','2024','2025'}


def canonical(x):
    return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def digest(data):
    return sha256(data).hexdigest()


def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)


def identity(path):
    s=path.stat()
    return (s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns)


def synchronize(path):
    fd=os.open(path,os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def record(path,obj):
    with path.open('xb') as f:
        f.write(canonical(obj)+b'\n')
        f.flush()
        os.fsync(f.fileno())
    synchronize(path.parent)


def output_usage():
    return sum(p.stat().st_size for p in H.rglob('*') if p.is_file())


def limits():
    need(rss()<CAP['rss'] and shutil.disk_usage(H).free>=CAP['disk'],'MEMORY_OR_DISK_CAP')
    return CAP['output']-output_usage()


class Meter:
    """Count bytes returned by actual reads, including failed partial attempts."""
    def __init__(self,raw,trace):
        self.raw,self.trace=raw,trace
        self.hash=sha256()

    def read(self,n=-1):
        b=self.raw.read(n)
        self.trace['read_bytes']+=len(b)
        self.hash.update(b)
        return b


class Inputs:
    def __init__(self):
        self.ledger=[]
        self.seen=set()

    def begin(self,path,expected,kind):
        need(path==path.resolve() and path not in self.seen,'DUPLICATE_OR_NONCANONICAL_READ:'+str(path))
        state=identity(path)
        if isinstance(expected,dict):
            need(state[2]==expected['bytes'],'SOURCE_SIZE_DRIFT:'+str(path))
        need(self.bytes_for(kind)+state[2]<=CAP[kind],'READ_CAP:'+kind)
        trace=dict(path=str(path),kind=kind,identity_before=list(state),read_bytes=0,opened=False,completed=False)
        self.ledger.append(trace)
        self.seen.add(path)
        return state,trace

    def bytes_for(self,kind):
        return sum(r['read_bytes'] for r in self.ledger if r['kind']==kind)

    def finish(self,expected,path,state,trace,digest):
        trace['sha256']=digest
        trace['identity_after']=list(identity(path))
        need(trace['identity_after']==list(state) and trace['read_bytes']==state[2],'SOURCE_CHANGED_DURING_READ')
        need(digest==(expected['sha256'] if isinstance(expected,dict) else expected),'SOURCE_SHA_DRIFT:'+str(path))
        trace['completed']=True

    def read(self,path,pin,kind='control'):
        state,trace=self.begin(path,pin,kind)
        with path.open('rb',buffering=0) as f:
            trace['opened']=True
            m=Meter(f,trace)
            body=m.read(state[2]+1)
        self.finish(pin,path,state,trace,m.hash.hexdigest())
        return body

    def doc(self,path,pin):
        return json.loads(self.read(path,pin))


def entries(m):
    return {r['relative_path']:r for r in m['files']}


def load_reuse(io,m66):
    env={'json':json}
    for name,symbol in [('local_io.py','canonical'),('compact_codec_v2.py','Intern'),
                        ('compact_physical_atoms.py','delta')]:
        b=io.read(A66/name,m66[name])
        fn=[n for n in ast.parse(b).body if getattr(n,'name',None)==symbol]
        need(len(fn)==1,'A66_CALLABLE_SHAPE:'+symbol)
        exec(compile(ast.Module(body=fn,type_ignores=[]),str(A66/name),'exec'),env)
    # The frozen V4 adapter is provenance. It contains an older B53-specific data-opening main.
    io.read(A66/'sort_atom_axis.py',m66['sort_atom_axis.py'])
    return env['canonical'],env['delta'],env['Intern']


def controls(io):
    full={p:io.doc(p,pin) for p,pin in PINS.items() if p.name=='delivery_manifest.json'}
    base=entries(full[A66/'delivery_manifest.json'])
    qa=entries(full[C76/'delivery_manifest.json'])
    cache=entries(full[A68/'delivery_manifest.json'])
    m70=full[A70/'delivery_manifest.json']
    parts=sorted((c for c in m70['part_commits'] if c['kind']=='resume'),key=lambda c:c['year'])
    need({p['year'] for p in parts}==DECLARED_YEARS and sum(p['rows'] for p in parts)==SOURCE_KEYS and
         sum(p['payload']['bytes'] for p in parts)==SOURCE_INPUT,'RELEASED_SINGLE_BRANCH_SCOPE')
    truth=[]
    for part in parts:
        year=part['year'];root=SRC70/year
        path=root/'features.jsonl.gz'
        need(Path(part['payload']['path'])==path and Path(part['commit']['path'])==root/'commit.json',
             'ONLY_A70_RESUMED_PARTS')
        committed=io.doc(root/'commit.json',part['commit'])
        need(committed['plain_sha256']==part['plain_sha256'] and committed['key_sha256']==part['key_sha256']
             and committed['keys']==part['rows'] and committed['run_id']==m70['run_id']
             and committed['states']==part['states'] and
             all(committed['compressed'][f]==part['payload'][f] for f in ('bytes','sha256')),'A70_FROZEN_COMMIT_BINDING')
        truth.append(dict(part,source=str(path),expected=committed))
    original=io.doc(DESCRIPTOR,PINS[DESCRIPTOR])
    limit=original['source']['source_rows']
    prefix=original['source_row_group_prefix']
    if prefix[-1]==limit:
        prefix=prefix[:-1]
    version=io.doc(A68/'materialized_v1/conversion_contract.json',cache['materialized_v1/conversion_contract.json'])
    p68=io.doc(A68/'materialized_v1/prepared_manifest.json',cache['materialized_v1/prepared_manifest.json'])
    c76_contract=io.doc(C76/'source_namespaces.json',qa['source_namespaces.json'])
    need(c76_contract==version and version['source_file']==original['source']
         and len(prefix)==original['source']['source_row_groups'],'PINNED_NAMESPACE_AND_ORIGINAL_SOURCE')
    ranges={'1':[],'2':[]}
    for r in p68['output_parts']:
        target=ranges['1' if r['source']=='typed' else '2']
        need(len(target)==r['group'],'EXACT_CARRIER_RG_SEQUENCE')
        target.append([r['initial_carrier_rg_ordinal'],r['source_group_rows']])
    need(len(ranges['1'])==13 and len(ranges['2'])==1,'A68_DUAL_CARRIER_RANGES')
    contract=dict(codec=VERSION,target=A70.name,source_snapshot=version['source_file'],
                  carrier_namespace=version['carrier_namespace'],carrier_ranges=ranges,
                  original_prefix=prefix,original_limit=limit,run_id=m70['run_id'],
                  clock_model=version['qualification_score_model'])
    reuse=load_reuse(io,base)
    return reuse,truth,contract,qa['verified_observations.parquet']


def observation_index(io,pin,contract):
    path=C76/'verified_observations.parquet'
    need(pin['bytes']==C76_INPUT,'EXACT_C76_OBSERVATION_COORDINATE_COPY')
    body=io.read(path,pin,'input')
    fields=['source_namespace_id','carrier_physical_ordinal','source_row_id','native_security_id','date',
       'assumed_available_at','carrier_row_group','carrier_row_offset','original_row_group','original_row_offset']
    t=pq.ParquetFile(pa.BufferReader(body)).read(columns=fields,use_threads=False)
    need(len(t)==260754 and set(t.column_names)==set(fields),'EXACT_C76_COORDINATE_PROJECTION')
    xy={}
    geometry=Geometry(contract,xy)
    for batch in t.to_batches(max_chunksize=8192):
        for ns,co,o,n,d,at,cg,cf,og,of in zip(*[
            (pc.cast(batch[name],pa.int64()).to_pylist() if name=='assumed_available_at'
                else pc.cast(batch[name],pa.int32()).to_pylist() if name=='date'
                else batch[name].to_pylist()) for name in fields],strict=True):
            k=ns,co
            need(k not in xy,'C76_DUPLICATE_CARRIER_COORDINATE')
            xy[k]=(o,n,d,at)
            need(geometry.tuple_for(geometry.pack(ns,co,0))[:7]==(ns,cg,cf,co,og,of,o),'C76_SOURCE_COORDINATE_MISMATCH')
    return xy,dict(rows=len(xy),columns=fields,encoded_bytes=len(body),arrow_bytes=t.nbytes,
                   namespace_counts=Counter(ns for ns,co in xy),source_prices_selected=0)


def read_source(io,part,codec):
    p=Path(part['source'])
    pin=part['payload']
    state,trace=io.begin(p,pin,'input')
    keys=set()
    states=Counter()
    n,plain=0,sha256()
    with p.open('rb',buffering=0) as f:
        trace['opened']=True
        m=Meter(f,trace)
        with gzip.GzipFile(fileobj=m,mode='rb') as gz:
            for line in gz:
                plain.update(line)
                row=json.loads(line)
                k=row_key(row)
                need(k not in keys and k[0][:4]==part['year'] and row['origin']=='REAL'
                     and row['typed_supply_manifest_hash']==part['expected']['run_id'],'SOURCE_KEY_ORIGIN_DRIFT')
                keys.add(k)
                states[row['state']]+=1
                codec.add(row)
                n+=len(line)
                if len(keys)%512==0:
                    limits()
                    print(json.dumps(dict(stage='A71_STREAM',year=part['year'],rows=len(keys),
                      pid=os.getpid(),compressed_read=trace['read_bytes'],rss_bytes=rss())),flush=True)
    io.finish(pin,p,state,trace,m.hash.hexdigest())
    expected=part['expected']
    proof=dict(keys=len(keys),plain_sha256=plain.hexdigest(),uncompressed_bytes=n,
               key_sha256=digest(canonical(sorted(keys))),state_counts=dict(states))
    need(proof['keys']==expected['keys'] and proof['plain_sha256']==expected['plain_sha256']
         and proof['key_sha256']==expected['key_sha256'] and proof['state_counts']==expected['states'],
         'A70_EXACT_SOURCE_PLAIN_AND_KEY_BINDINGS')
    return proof


def encode_year(folder,reuse,geometry,part,io):
    t=time.monotonic()
    encoder=Encoder(reuse,geometry)
    proof=read_source(io,part,encoder)
    packed={}
    for name,rows in encoder.tables():
        need(name not in packed,'DUPLICATE_TABLE_NAME')
        path=folder/(name+'.parquet')
        packed[name]=dict(path=path.name,**parquet_table(path,name,rows,limits()-MIB))
        del rows
    need(set(packed)==set(SCHEMAS),'EXACT_CODEC_TABLES')
    ret=dict(stage='COMPLETED_ENCODING_AWAIT_DECODE',year=part['year'],source_input=part['payload'],
             source_proof=proof,tables=packed,leaf_references=dict(encoder.paths_used),
             source_ids=dict(encoder.rows_by_source),encode_elapsed_s=time.monotonic()-t,peak_rss_bytes=rss())
    record(folder/'encoded.json',ret)
    return ret


def load_decoded(folder,encoded,contract):
    data={}
    need(set(encoded['tables'])==set(SCHEMAS),'EXACT_CODEC_TABLES')
    for name,pin in encoded['tables'].items():
        need(pin['path']==name+'.parquet','OUTPUT_PART_PATH')
        path=folder/pin['path']
        before=identity(path)
        need(before[2]==pin['bytes'] and before[2]<CAP['output'],'OUTPUT_PART_SIZE')
        b=path.read_bytes()
        need(len(b)==pin['bytes'] and digest(b)==pin['sha256'] and identity(path)==before,'OUTPUT_PART_HASH')
        table=restore_table(path,name,b)
        need(len(table)==pin['rows'],'OUTPUT_PART_ROW_COUNT')
        data[name]=table.to_pylist()
        limits()
    return Decoder(data,contract)


def verify_owned(folder,encoded,contract,out=None):
    t=time.monotonic()
    d=load_decoded(folder,encoded,contract)
    proof=encoded['source_proof']
    keys=set()
    states=Counter()
    raw_bytes=0
    plain=sha256()
    try:
        for row in d.rows():
            wave=canonical(row)+b'\n'
            plain.update(wave)
            raw_bytes+=len(wave)
            k=row_key(row)
            need(k not in keys and k[0][:4]==encoded['year'],'DECODE_KEY_DUPLICATE')
            keys.add(k)
            states[row['state']]+=1
            if out is not None:
                out.write(wave)
    finally:
        d.path.cache_clear()
        d.graph.cache_clear()
        d.state_list.cache_clear()
    actual=dict(keys=len(keys),state_counts=dict(states),plain_sha256=plain.hexdigest(),
                key_sha256=digest(canonical(sorted(keys))),uncompressed_bytes=raw_bytes)
    need(actual==proof,'DECODED_WIRE_PLAIN_SHA_OR_AXIS_MISMATCH')
    return dict(proof=actual,decode_elapsed_s=time.monotonic()-t,peak_rss_bytes=rss(),
                decoded_input_bytes=sum(x['bytes'] for x in encoded['tables'].values()),original_input_reopens=0)


def prepare_mode():
    need(not PRODUCTION.exists(),'EXISTING_ATTEMPT_DO_NOT_REOPEN_A70')
    need(shutil.disk_usage(H).free>=CAP['disk']+CAP['output'],'INITIAL_DISK_RESERVE')
    PRODUCTION.mkdir()
    start=time.monotonic()
    io=Inputs()
    run_id='A71_'+uuid4().hex
    done=[]
    stage='controls'
    record(PRODUCTION/'started.json',dict(run_id=run_id,pid=os.getpid(),command=[sys.executable,*sys.argv],
           cap=CAP,shard_root=str(SRC70),synthetic_required_before_production=True))
    try:
        reuse,parts,contract,c76=controls(io)
        record(PRODUCTION/'format_contract.json',contract)
        stage='coordinate_projection'
        index,index_stats=observation_index(io,c76,contract)
        geometry=Geometry(contract,index)
        record(PRODUCTION/'coordinate_projection.json',index_stats)
        folder=PRODUCTION/'committed'
        folder.mkdir()
        for part in parts:
            year=part['year']
            stage='encode_'+year
            attempt=PRODUCTION/('staging_'+year)
            attempt.mkdir()
            record(attempt/'attempt.json',dict(year=year,input_pin=part['payload'],run_id=run_id,
                   original_source_open_was_attempted_only_after_this_marker=True,pid=os.getpid()))
            packed=encode_year(attempt,reuse,geometry,part,io)
            print(json.dumps(dict(stage='A71_ENCODE',pid=os.getpid(),year=year,rows=packed['source_proof']['keys'],
                   bytes=sum(x['bytes'] for x in packed['tables'].values()),rss_bytes=rss())),flush=True)
            stage='roundtrip_'+year
            verified=verify_owned(attempt,packed,contract)
            complete=dict(year=year,status='COMMITTED_LOSSLESS_FULL_WIRE',run_id=run_id,
                   codec_version=VERSION,**verified,**{k:v for k,v in packed.items() if k not in ('stage','year','peak_rss_bytes')})
            record(attempt/'commit.json',complete)
            os.rename(attempt,folder/year)
            synchronize(folder)
            done.append(complete)
            print(json.dumps(dict(stage='A71_YEAR_COMMITTED',year=year,pid=os.getpid(),
                    plain_sha256=verified['proof']['plain_sha256'],rows=verified['proof']['keys'],
                    decode_elapsed_s=verified['decode_elapsed_s'])),flush=True)
        numeric=[r for r in io.ledger if r['kind']=='input']
        need(len(numeric)==6 and len({x['path'] for x in numeric})==6 and all(x['completed'] for x in numeric)
            and sum(x['read_bytes'] for x in numeric)==SOURCE_INPUT+C76_INPUT,'EXACT_ONE_KNOWN_READ_PER_SOURCE')
        need(sum(x['proof']['keys'] for x in done)==SOURCE_KEYS and limits()>0,'TOTAL_SCOPE_CAP')
        source_states=Counter()
        leaves=Counter()
        source_ids=set()
        for r in done:
            source_states.update(r['proof']['state_counts'])
            leaves.update(r['leaf_references'])
            source_ids.update(r['source_ids'])
        need(len(source_ids)==61 and set(source_states)==set(STATES),'EXACT_READBACK_SOURCE_UNION')
        record(PRODUCTION/'runtime.json',dict(status='A71_COMPLETE_CANDIDATE_PENDING_INDEPENDENT_QA',run_id=run_id,
            pid=os.getpid(),command=[sys.executable,*sys.argv],years=[x['year'] for x in done],
            original_gzip_bytes=SOURCE_INPUT,c76_coordinate_input_bytes=C76_INPUT,full_wire_keys=SOURCE_KEYS,
            sources=len(source_ids),states=dict(source_states),leaves=dict(leaves),read_ledger=io.ledger,
            read_categories={name:io.bytes_for(name) for name in ('input','control')},coordinate_projection=index_stats,
            encode_elapsed_s=sum(x['encode_elapsed_s'] for x in done),
            decode_elapsed_s=sum(x['decode_elapsed_s'] for x in done),
            encoded_table_bytes=sum(x['decoded_input_bytes'] for x in done),
            plain_bytes=sum(x['proof']['uncompressed_bytes'] for x in done),
            elapsed_s=time.monotonic()-start,peak_rss_bytes=rss(),output_bytes_at_finish=output_usage(),
            free_bytes_at_finish=shutil.disk_usage(H).free,original_quote_store_reads=0,original_A68_part_reads=0,
            A70_baseline_reads=0,effects=0,math_calls=0,
            elapsed_scope='Single local instrumented read, parse, encode, durable write and owned streaming readback. OS/device read throughput and cold cache not measured.'))
        print(json.dumps(dict(stage='A71_PILOT_COMPLETE',pid=os.getpid(),run_id=run_id,
                  keys=SOURCE_KEYS,elapsed_s=time.monotonic()-start,peak_rss_bytes=rss())),flush=True)
    except BaseException:
        record(PRODUCTION/'failed.json',dict(pid=os.getpid(),stage=stage,run_id=run_id,completed_years=[x['year'] for x in done],
                  read_ledger=io.ledger,elapsed_s=time.monotonic()-start,peak_rss_bytes=rss(),traceback=traceback.format_exc(),
                  recovery='No automatic A70 reopen. Existing committed years are durable. An encoded complete staging year may be verified from owned Parquet using --recover; inspect the observed ledger before any other action.'))
        raise


def recover(year,sink):
    # Writes only to the requested stream and inputs only owned codec artifacts.
    contract=json.loads((PRODUCTION/'format_contract.json').read_bytes())
    d=PRODUCTION/'committed'/year
    if not d.is_dir():
        d=PRODUCTION/('staging_'+year)
    e=json.loads((d/'encoded.json').read_bytes())
    need(e['year']==year and contract['codec']==VERSION,'RECOVERY_YEAR_BINDING')
    return verify_owned(d,e,contract,out=sink)


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--encode-once',action='store_true')
    parser.add_argument('--recover',choices=sorted(DECLARED_YEARS))
    parser.add_argument('--emit-canonical-to-stdout',action='store_true')
    args=parser.parse_args()
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    need(args.encode_once!=bool(args.recover) and (not args.emit_canonical_to_stdout or args.recover),
         'CHOOSE_ONE_CODEC_MODE')
    if args.encode_once:
        prepare_mode()
    else:
        print(json.dumps(recover(args.recover,sys.stdout.buffer if args.emit_canonical_to_stdout else None),ensure_ascii=False),
              file=sys.stderr if args.emit_canonical_to_stdout else sys.stdout)


if __name__=='__main__':
    main()
