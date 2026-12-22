"""Select physical Parquet encodings for already frozen A71 Arrow tables."""
import argparse
from collections import Counter
from hashlib import sha256
import gc
import json
import os
from pathlib import Path
import resource
import shutil
import sys
import time
import traceback
from types import ModuleType

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
P=H.parent
A71=P/'A_月度61无损存储校准_v71'
A70=P/'A_月度61真实校准_v70'
A71_SHA='1067f5c992ab73e9ada96838f188d56bae3d88b4bfe391d17c213183d9ee672a'
A70_SHA='fbe5f51feb5e3ef27d2eaf78e91d497133f82e55ff13aed55cad307f8c0bcd95'
MIB=2**20
CAP=dict(codec=32*MIB,control=32*MIB,rss=1024*MIB,output=128*MIB,disk=8192*MIB)
YEAR_AXIS=('2010','2019','2020','2024','2025')
TARGETS={'coordinates','paths','dictionaries'}
OUT=H/'variant_v1'
BASE_BYTES=9879650
NUM='DELTA_BINARY_PACKED'
PREFIX='DELTA_BYTE_ARRAY'


def need(ok,why):
    if not ok:
        raise ValueError(why)


def digest(data):
    return sha256(data).hexdigest()


def canonical(x):
    return json.dumps(x,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()


def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)


def ident(p):
    t=p.stat()
    return t.st_dev,t.st_ino,t.st_size,t.st_mtime_ns


def output_space():
    need(rss()<CAP['rss'] and shutil.disk_usage(H).free>=CAP['disk'],'RSS_OR_DISK_RESERVE')
    used=sum(p.stat().st_size for p in H.rglob('*') if p.is_file())
    return CAP['output']-used


def sync_dir(p):
    fd=os.open(p,os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write(p,data):
    need(len(data)+4096<=output_space(),'A72_OUTPUT_LIMIT')
    with p.open('xb') as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    sync_dir(p.parent)


def save(p,obj):
    write(p,canonical(obj)+b'\n')


class Input:
    def __init__(self):
        self.reads=[]
        self.seen=set()
        self.sums=Counter()

    def read(self,p,pin,category='control'):
        p=Path(p)
        need(p==p.resolve() and p not in self.seen,'FOREIGN_OR_DUPLICATED_INPUT')
        before=ident(p)
        need(self.sums[category]+before[2]<=CAP[category],'READ_LIMIT:'+category)
        expected=pin if isinstance(pin,str) else pin['sha256']
        if isinstance(pin,dict):
            need(pin['bytes']==before[2],'CHANGED_INPUT_SIZE')
        self.seen.add(p)
        ledger=dict(path=str(p),category=category,bytes=0,opens=0,stat_before=list(before),verified=False)
        self.reads.append(ledger)
        with p.open('rb',buffering=0) as f:
            ledger['opens']=1
            data=f.read(before[2]+1)
        self.sums[category]+=len(data)
        ledger.update(bytes=len(data),sha256=digest(data),stat_after=list(ident(p)))
        need(ledger['sha256']==expected and len(data)==before[2] and list(before)==ledger['stat_after'],
             'CHANGED_INPUT_SHA_OR_STAT:'+str(p))
        ledger['verified']=True
        return data

    def json(self,p,pin,category='control'):
        return json.loads(self.read(p,pin,category))


def controls(reader):
    m71=reader.json(A71/'delivery_manifest.json',A71_SHA)
    c={r['relative_path']:r for r in m71['files']}
    shared=reader.json(A71/'shared_coordinates_v1/commit.json',c['shared_coordinates_v1/commit.json'])
    p=A71/'pilot_v1/format_contract.json'
    fmt=reader.json(p,c['pilot_v1/format_contract.json'])
    need(fmt['codec']=='MONTH61_WIRE_DUAL_CARRIER_SORTED_ATOM_V1','FROZEN_CODEC')
    m70=reader.json(A70/'delivery_manifest.json',A70_SHA)
    commit={r['year']:r for r in m70['part_commits'] if r['kind']=='resume'}
    need(tuple(sorted(commit))==YEAR_AXIS and tuple(sorted(shared['years']))==YEAR_AXIS,'CALIBRATION_YEARS')
    for yr,d in shared['years'].items():
        need(all(d['proof'][f]==commit[yr][f] for f in ('plain_sha256','key_sha256'))
             and d['proof']['keys']==commit[yr]['rows'] and d['proof']['state_counts']==commit[yr]['states'],
             'A70_COMMIT_COMPATIBILITY')
        for k,v in d['retained'].items():
            rel=f'pilot_v1/committed/{yr}/{k}.parquet'
            need(Path(v['absolute_path'])==A71/rel and v['sha256']==c[rel]['sha256'],'RETAINED_A71_PART')
    need(shared['effective_encoded_bundle_bytes']==BASE_BYTES,'A71_ACTIVE_BUNDLE_BYTES')
    need(shared['coordinate_union']['sha256']==c['shared_coordinates_v1/coordinates.parquet']['sha256'],'A71_ACTIVE_COORDS')
    code_path=A71/'codec.py'
    code=reader.read(code_path,c['codec.py'])
    codec=ModuleType('_a72_frozen_a71')
    codec.__file__=str(code_path)
    exec(compile(code,str(code_path),'exec'),vars(codec))
    return codec,fmt,shared


def describe(file):
    schema=file.schema
    return [dict(path=schema.column(i).path,physical_type=schema.column(i).physical_type,
                 logical_type=str(schema.column(i).logical_type),max_rep=schema.column(i).max_repetition_level,
                 encodings=sorted({e for g in range(file.num_row_groups)
                     for e in file.metadata.row_group(g).column(i).encodings}))
            for i in range(len(schema))]


def data_table(body):
    f=pq.ParquetFile(pa.BufferReader(body))
    t=f.read(use_threads=False)
    return t,describe(f)


def equal_array(a,b):
    if not a.type.equals(b.type) or len(a)!=len(b):
        return False
    typ=a.type
    if pa.types.is_floating(typ):
        return a.view({16:pa.uint16(),32:pa.uint32(),64:pa.uint64()}[typ.bit_width]).equals(
               b.view({16:pa.uint16(),32:pa.uint32(),64:pa.uint64()}[typ.bit_width]))
    if pa.types.is_list(typ) or pa.types.is_large_list(typ):
        return pc.list_value_length(a).equals(pc.list_value_length(b)) and equal_array(a.flatten(),b.flatten())
    return a.equals(b)


def exact_table(a,b):
    return a.schema.equals(b.schema,check_metadata=True) and a.shape==b.shape and all(
        equal_array(x.combine_chunks(),y.combine_chunks()) for x,y in zip(a.columns,b.columns,strict=True))


def config(label,level,*,dictionary=False,encoding=None):
    v=dict(label=label,level=level,dictionary=dictionary)
    if encoding is not None:
        v['column_encoding']=encoding
    return v


def plans(kind,cols):
    phys={x['path']:x['physical_type'] for x in cols}
    if kind=='coordinates':
        num={c:NUM for c,p in phys.items() if p in ('INT32','INT64')}
        need(set(num)=={'namespace','carrier','original','native','date','assumed_clock_ns'},'COORDINATE_PHYSICAL_SCHEMA')
        return [config('zstd_15',15),config('integer_delta_zstd_3',3,encoding=num),
                config('integer_delta_zstd_9',9,encoding=num),config('integer_delta_zstd_15',15,encoding=num)]
    if kind=='paths':
        need(phys=={'atoms.list.element':'INT32','names.list.element':'INT32'},'NESTED_PATH_PHYSICAL_SCHEMA')
        return [config('zstd_15',15),
                *[config(f'ordered_list_delta_zstd_{l}',l,encoding={x:NUM for x in phys}) for l in (3,9,15)]]
    if kind=='dictionaries':
        need(phys=={'family':'BYTE_ARRAY','index':'INT32','bytes':'BYTE_ARRAY'},'DICTIONARY_PHYSICAL_SCHEMA')
        enc={'family':PREFIX,'index':NUM,'bytes':PREFIX}
        return [config('existing_dictionary_zstd_15',15,dictionary=True),
                config('prefix_and_index_delta_zstd_9',9,encoding=enc),
                config('prefix_and_index_delta_zstd_15',15,encoding=enc),
                config('prefix_bytes_only_zstd_9',9,encoding={'bytes':PREFIX}),
                config('string_dictionary_and_binary_prefix_zstd_9',9,dictionary=['family'],
                       encoding={'index':NUM,'bytes':PREFIX})]
    return []


def attempt(t,kind,settings):
    start=time.monotonic()
    choice=dict(settings)
    sink=pa.BufferOutputStream()
    kwargs=dict(compression='zstd',compression_level=choice['level'],use_dictionary=choice['dictionary'],
                 row_group_size=32768,write_statistics=kind in ('facts','coordinates'))
    if 'column_encoding' in choice:
        kwargs['column_encoding']=choice['column_encoding']
    try:
        pq.write_table(t,sink,**kwargs)
        body=sink.getvalue()
        serialized_s=time.monotonic()-start
        read_start=time.monotonic()
        back,phys=data_table(body)
        decode_s=time.monotonic()-read_start
        cmp=time.monotonic()
        need(exact_table(t,back),'ARROW_TYPED_VALUE_OR_BIT_MISMATCH')
        achieved={x['path']:x['encodings'] for x in phys}
        requested=choice.get('column_encoding',{})
        need(all(p in achieved and e in achieved[p] for p,e in requested.items()),'PHYSICAL_ENCODING_NOT_RECORDED')
        return body,dict(settings=choice,status='ACCEPTED_EXACT_TABLE',encoded_bytes=len(body),physical=phys,
            encode_wall_s=serialized_s,decode_wall_s=decode_s,exact_compare_s=time.monotonic()-cmp,rss_bytes=rss())
    except (ValueError,TypeError,NotImplementedError,OverflowError,OSError) as e:
        return None,dict(settings=choice,status='RETAIN_FAILURE_NO_CAST_OR_FALLBACK',
           error_type=type(e).__name__,error=str(e),elapsed_wall_s=time.monotonic()-start,rss_bytes=rss())


def codec_table(reader,codec,kind,original_path,original_pin,ownfolder,matrix):
    encoded=reader.read(original_path,original_pin,'codec')
    reader.reads[-1]['role']='A71_ACTIVE_ORIGINAL_TABLE'
    start=time.monotonic()
    table,original_phys=data_table(encoded)
    decode_time=time.monotonic()-start
    need(table.schema.equals(codec.SCHEMAS[kind],check_metadata=True) and len(table)==original_pin['rows'],
         'ORIGINAL_SHARED_TABLE_SCHEMA_OR_AXIS')
    base=dict(path=str(original_path),bytes=len(encoded),sha256=original_pin['sha256'],rows=len(table),
              physical=original_phys,arrow_bytes=table.nbytes,decode_wall_s=decode_time)
    match=base
    trial=[]
    winner_buf=None
    winner_result=None
    for plan in plans(kind,original_phys):
        body,result=attempt(table,kind,plan)
        trial.append(result)
        if body is not None and len(body)<match['bytes']:
            winner_buf=body
            winner_result=result
            match=dict(bytes=len(body))
        output_space()
    decision='UNCHANGED_A71_REFERENCE'
    file_check=None
    if winner_buf is not None:
        path=ownfolder/(kind+'.parquet')
        write_start=time.monotonic()
        write(path,winner_buf)
        writer_s=time.monotonic()-write_start
        sheet=dict(path=str(path),bytes=len(winner_buf),sha256=digest(winner_buf),rows=len(table),
                   physical=winner_result['physical'],arrow_bytes=table.nbytes,actual_flush_s=writer_s,
                   settings=winner_result['settings'])
        owned=reader.read(path,sheet,'codec')
        reader.reads[-1]['role']='A72_WINNER_READBACK_ONCE'
        returned,back_phys=data_table(owned)
        need(exact_table(table,returned) and back_phys==sheet['physical'],'DURABLE_EXACT_ARROW_VALUES')
        file_check='SCHEMA_AND_ALL_LOGICAL_VALUES_AND_FLOAT_BITS_EXACT'
        table=returned
        match=sheet
        decision='ADOPT_EXACT_SMALLER_PHYSICAL_ENCODING'
    matrix[kind]=dict(decision=decision,input=base,reencoding_trials=trial,selected=match,own_readback=file_check,
                      physical_path_is_footer_verified=True)
    return table,match


def verify_wire(codec,fmt,coordinates,fields,expected,year):
    started=time.monotonic()
    decoder=codec.Decoder(dict(coordinates=coordinates,**fields),fmt)
    plain=sha256();keys=set();states=Counter();count=0
    try:
        for row in decoder.rows():
            k=codec.row_key(row)
            need(k not in keys and k[0][:4]==year,'DUPLICATED_OR_OUT_OF_SCOPE_KEY')
            keys.add(k)
            states[row['state']]+=1
            raw=canonical(row)+b'\n'
            plain.update(raw)
            count+=len(raw)
    finally:
        decoder.graph.cache_clear()
        decoder.path.cache_clear()
        decoder.state_list.cache_clear()
    actual=dict(keys=len(keys),key_sha256=digest(canonical(sorted(keys))),plain_sha256=plain.hexdigest(),
                state_counts=dict(states),uncompressed_bytes=count)
    need(actual==expected,'FULL_A70_ORIGINAL_WIRE_MISMATCH')
    return dict(wire=actual,decode_and_canonical_verify_wall_s=time.monotonic()-started,rss_bytes=rss())


def run():
    need(not OUT.exists() and shutil.disk_usage(H).free>=CAP['disk']+CAP['output'],'EXISTING_ATTEMPT_OR_PRESTART_DISK')
    need((H/'artificial_native.exit').read_text().strip()=='0','PUBLIC_SYNTHETIC_REQUIRED_FIRST')
    OUT.mkdir()
    reader=Input()
    started=time.monotonic()
    stage='control'
    years={}
    matrix={}
    bundle={}
    try:
        codec,fmt,shared=controls(reader)
        stage='coordinates'
        shared_dir=OUT/'common'
        shared_dir.mkdir()
        coord,sheet=codec_table(reader,codec,'coordinates',A71/'shared_coordinates_v1/coordinates.parquet',
                               shared['coordinate_union'],shared_dir,matrix)
        coord_rows=coord.to_pylist()
        del coord
        bundle['coordinates']=sheet
        save(shared_dir/'coordinate_commit.json',dict(selection=matrix['coordinates'],codec=fmt['codec']))
        print(json.dumps(dict(stage='A72_COORD',pid=os.getpid(),bytes=sheet['bytes'],rss_bytes=rss())),flush=True)
        for y,row in shared['years'].items():
            stage='year_'+y
            working=OUT/y
            working.mkdir()
            report={}
            content={}
            picked={}
            for kind,part in row['retained'].items():
                need(kind in codec.SCHEMAS and kind!='coordinates','EXPECTED_A71_TABLE_REUSE')
                table,ref=codec_table(reader,codec,kind,Path(part['absolute_path']),part,working,report)
                content[kind]=table.to_pylist()
                picked[kind]=ref
                del table
                output_space()
            need(set(content)==set(codec.SCHEMAS)-{'coordinates'},'EXACT_YEAR_RELATIONAL_DAG_SCHEMA')
            verified=verify_wire(codec,fmt,coord_rows,content,row['proof'],y)
            bundle[y]=picked
            matrix[y]=report
            years[y]=verified
            save(working/'commit.json',dict(status='FULL_ORIGINAL_A70_WIRE_VERIFIED',year=y,output=picked,year_proof=verified))
            del content
            gc.collect()
            pa.default_memory_pool().release_unused()
            print(json.dumps(dict(stage='A72_YEAR_PLAIN_MATCH',pid=os.getpid(),year=y,rows=verified['wire']['keys'],
                   plain_sha256=verified['wire']['plain_sha256'],rss_bytes=rss())),flush=True)
        original=[e for e in reader.reads if e.get('role')=='A71_ACTIVE_ORIGINAL_TABLE']
        own=[e for e in reader.reads if e.get('role')=='A72_WINNER_READBACK_ONCE']
        need(len(original)==36 and sum(f['bytes'] for f in original)==BASE_BYTES and
             len({e['path'] for e in original})==36 and all(e['opens']==1 and e['verified'] for e in original+own),
             'EXACT_ONCE_A71_SHARED_READSET')
        effective=bundle['coordinates']['bytes']+sum(p['bytes'] for y in YEAR_AXIS for p in bundle[y].values())
        total=sum(y['wire']['keys'] for y in years.values())
        need(total==16287 and effective<=BASE_BYTES and output_space()>0,'FINAL_KEYS_AND_DATA_CAP')
        save(OUT/'physical_candidate_ledger.json',matrix)
        report=dict(status='EXACT_A70_WIRE_RECONSTRUCTED_FROM_SELECTED_A72_PARQUET_ENCODINGS',
            pid=os.getpid(),command=[sys.executable,*sys.argv],pyarrow=pa.__version__,
            runtime_seconds=time.monotonic()-started,peak_rss_bytes=rss(),threads=2,codec_version=fmt['codec'],
            read_ledger=reader.reads,original_A71_part_count=len(original),reencoded_files=len(own),
            source_A71_encoded_bytes=BASE_BYTES,owned_winner_verification_bytes=sum(p['bytes'] for p in own),
            read_caps=CAP,accounted_bytes=dict(reader.sums),baseline_bytes=BASE_BYTES,active_bundle_bytes=effective,
            A70_gzip_opens=0,A68_original_reads=0,original_quotes_opened=0,formula_calls=0,labels=0,effects=0,
            total_keys=total,years=years,active_bundle=bundle,
            frozen_baseline='A71 unchanged and usable; original A70 commit SHA from small control only',
            measurement='Single pass in this local process. Per-candidate encode/decode used memory buffers. Winner additionally had fsynced writes and owned exact readback. No cold-cache or disk-speed statement.')
        save(OUT/'runtime.json',report)
        print(json.dumps(dict(stage='A72_CANDIDATE_COMPLETE',pid=os.getpid(),keys=total,active_bundle_bytes=effective,
               elapsed_s=report['runtime_seconds'],rss_bytes=rss())),flush=True)
    except BaseException:
        save(OUT/'failed.json',dict(stage=stage,pid=os.getpid(),read_ledger=reader.reads,coordinates_and_years_verified=years,
                measurements_completed=matrix,traceback=traceback.format_exc(),rss_bytes=rss()))
        raise


def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--run-once',action='store_true',required=True)
    ap.parse_args()
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    run()


if __name__=='__main__':
    main()
