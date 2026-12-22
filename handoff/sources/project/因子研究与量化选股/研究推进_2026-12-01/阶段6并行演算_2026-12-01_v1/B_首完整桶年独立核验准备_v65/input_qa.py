"""Independent same-buffer A73 input readback. No source quote opens."""
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from hashlib import sha256
from io import BytesIO
from pathlib import Path
import csv
import gzip
import json
import os
import resource
import shutil
import sys
import time
import traceback

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from freeze_scope import H,N,A73,LIVE,wire,pin

MANIFEST='8305bca727f68bd519950a100f3601ee13b194d96ebf789beb1898094bbb1e29'
RUN='A73_INPUT_053e54e5267d4e6cb147d5f17870d9e7'
SAMPLE_SHA='18b0c29796deef0c5d75e31042695b71d0579c565c36a115a897e044eeba56c3'
PRICE=('high','low','close','closeadj','closeunadj','volume','open')
MASKS=dict(zip(PRICE,(898,900,776,800,832,784,897),strict=True))
MIB=1<<20
CTX=H/'verified_input_v1'
KEEP=('native_security_id','date','source_namespace_id','source_row_id','original_row_group',
      'original_row_offset','carrier_row_group','carrier_row_offset','carrier_physical_ordinal',
      'assumed_available_at','field_issue_mask',*PRICE[:-1])
START_D=int((date(1997,12,31)-date(1970,1,1)).days)
END_D=int((date(2025,12,31)-date(1970,1,1)).days)


def require(ok,reason):
    if not ok:
        raise ValueError(reason)


class Inputs:
    def __init__(self):
        self.entries={}
        self.reads=[]
        self.bytes=Counter()
        self.seen=set()
        self.arrow=0
    def get(self,path,lane,declared=None):
        path=Path(path)
        if declared is None:
            require(str(path) in self.entries,'ONLY_FROZEN_MANIFEST_MEMBER')
            declared=self.entries[str(path)]
        require(path.is_relative_to(A73) and path.resolve()==path and path not in self.seen,'EXACT_A73_PATH_OPEN_ONCE')
        n=declared['bytes']
        require(self.bytes[lane]+n<=(80 if lane=='payload' else 64)*MIB and path.stat().st_size==n,'INPUT_SIZE_OR_BUDGET')
        self.seen.add(path)
        self.bytes[lane]+=n
        raw=path.read_bytes()
        q=pin(path,raw)
        self.reads.append(dict(q,lane=lane))
        require(len(raw)==n and q['sha256']==declared['sha256'] and path.stat().st_size==n,'EXACT_A73_BUFFER_IDENTITY')
        return raw
    def json(self,path):
        return json.loads(self.get(path,'control'))


def get_stat(path):
    st=Path(path).stat()
    return [st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns]


def bounded_output(path, data):
    total=sum(p.stat().st_size for p in H.rglob('*') if p.is_file())
    require(total+len(data)<=64*MIB and shutil.disk_usage(H).free>=8*1024**3+len(data),'OUTPUT_CAP_OR_RESERVE')
    with path.open('xb') as f:
        f.write(data)


def col(t,name):
    return t[name].combine_chunks()


def integer(t,name,storage=None):
    a=col(t,name)
    if storage is not None:
        a=pc.cast(a,storage)
    require(a.null_count==0,f'NON_NULL_REQUIRED:{name}')
    return a.to_numpy(zero_copy_only=False)


def logical_hash(t):
    digest=sha256()
    for name in t.column_names:
        a=col(t,name)
        typ=a.type
        digest.update(json.dumps([name,str(typ),len(a)],ensure_ascii=False).encode()+b'\n')
        digest.update(np.packbits(pc.is_null(a).to_numpy(zero_copy_only=False),bitorder='little').tobytes())
        if pa.types.is_string(typ) or pa.types.is_large_string(typ):
            digest.update(json.dumps(a.to_pylist(),ensure_ascii=False,separators=(',',':')).encode())
        else:
            if pa.types.is_timestamp(typ): a=pc.cast(a,pa.int64())
            if pa.types.is_date32(typ): a=pc.cast(a,pa.int32())
            fill=False if pa.types.is_boolean(a.type) else 0
            digest.update(pc.fill_null(a,fill).to_numpy(zero_copy_only=False).tobytes())
        digest.update(b'\n')
    return digest.hexdigest()


def validate_domain(t,counter):
    flags=integer(t,'field_issue_mask')
    require(col(t,'field_issue_mask').type==pa.uint16(),'FIELD_MASK_UINT16')
    for field,mask in MASKS.items():
        values=col(t,field)
        require(values.type==pa.float64(),f'FLOAT64_SOURCE_ROLE:{field}')
        good=np.bitwise_and(flags,mask)==0
        require(np.array_equal(good,integer(t,field+'_purpose_quality_ready')),f'ROLE_MASK:{field}')
        finite=pc.is_finite(values)
        admissible=pc.greater_equal(values,0) if field=='volume' else pc.greater(values,0)
        expected=pc.and_kleene(finite,admissible)
        require(expected.equals(col(t,field+'_domain_ready')),f'ROLE_DOMAIN:{field}')
        counter[field+'_purpose_blocked']+=int((~good).sum())
        counter[field+'_domain_invalid']+=pc.sum(pc.invert(expected)).as_py() or 0
        counter[field+'_source_null']+=values.null_count
    counter['observed_zero_volume']+=pc.sum(pc.equal(col(t,'volume'),0.0)).as_py() or 0


def artificial_check():
    raw={'field_issue_mask':pa.array([0,1,0],type=pa.uint16())}
    for field,mask in MASKS.items():
        raw[field]=pa.array([0.0,1.0,None],type=pa.float64())
        raw[field+'_purpose_quality_ready']=pa.array([True,(mask&1)==0,True])
        raw[field+'_domain_ready']=pa.array([field=='volume',True,None])
    t=pa.table(raw)
    metrics=Counter()
    validate_domain(t,metrics)
    require(metrics['observed_zero_volume']==1 and metrics['volume_source_null']==1 and
            metrics['open_domain_invalid']==1,'ARTIFICIAL_VOLUME_ZERO_VS_NULL')
    altered=t.set_column(t.schema.get_field_index('open_purpose_quality_ready'),
                         'open_purpose_quality_ready',pa.array([True,True,True]))
    try:
        validate_domain(altered,Counter())
    except ValueError as ex:
        require('ROLE_MASK:open' in str(ex),'ARTIFICIAL_WRONG_MASK_REJECTS')
    else:
        raise AssertionError('ARTIFICIAL_WRONG_MASK_ACCEPTED')
    split=t.slice(0,1)
    # Value-bit hash distinguishes negative IEEE zero from positive zero.
    cols=list(split.columns)
    cols[split.schema.get_field_index('volume')]=pa.array([-0.0])
    require(logical_hash(split)!=logical_hash(pa.Table.from_arrays(cols,schema=split.schema)),'SIGNED_ZERO_LINEAGE')


def parse_clocks(data):
    with gzip.GzipFile(fileobj=BytesIO(data)) as compressed:
        records=list(csv.DictReader(line.decode() for line in compressed))
    # Read exact cached calendar columns. Later generation has these fixed field names.
    parsed={r['session_date']:datetime.fromisoformat(r['close']) for r in records}
    days=list(parsed)
    require(len(days)==len(records) and days==sorted(days),'CALENDAR_UNIQUE_SORTED')
    return {a:parsed[b] for a,b in zip(days,days[1:])}


def verify_source_ledger(physical,ledger):
    source=ledger['source']
    require(ledger['run_id']==RUN and source['path']==physical['path'],'SOURCE_LEDGER_SCOPE')
    require(physical['stat']==source['stat_after']==get_stat(source['path']),'CARRIER_STAT_BEFORE_AND_AFTER_CURRENT')
    expected=[(a,b-a) for g in physical['groups'] for a,b in g['ranges']]
    actual=[(r['offset'],r['bytes']) for r in source['events'] if r['phase']=='body']
    require(len(expected)==182 and sorted(expected)==sorted(actual)==sorted(set(actual)),
            'EXACT_13RG_14COLUMN_BYTE_RANGES_READ_ONCE')
    ends=sorted((a,a+b) for a,b in actual)
    require(all(b<=c for (_,b),(c,_) in zip(ends,ends[1:])) and sum(b for _,b in actual)==27683439==source['body_bytes'],
            'NONOVERLAPPING_CARRIER_READS')
    require([r for r in source['events'] if r['phase']=='footer']==physical['footer']
            and all(ledger[n]==0 for n in ('B5_overlay_opened','B5_preseparation_opened','original_vendor_archives_opened','other_buckets_opened','source_whole_file_rehash','numeric_formula_calls')),
            'EXACT_FOOTER_AND_SOURCE_LIMITATION')
    return sum(g['rows'] for g in physical['groups'])


def take_sample():
    data=(H/'prespecified_sample1464.json').read_bytes()
    sample=json.loads(data)
    require(sha256(wire(sample['keys'])).hexdigest()==SAMPLE_SHA==sample['key_sha256'],'PREFROZEN_SAMPLE')
    targets={}
    for p,r in sample['picks'].items():
        for n in (r['control']['native'],r['stress']['native']):
            cap=int((date.fromisoformat(r['observation_endpoint'])-date(1970,1,1)).days)
            targets[n]=max(cap,targets.get(n,0))
    return targets


def body(reader,completed,idx,physical,qualification,clocks):
    caps=take_sample()
    original_arrays=[]
    carrier_arrays=[]
    pair_arrays=[]
    original_base={}
    counts=Counter()
    observations=Counter()
    cache_windows=defaultdict(list)
    schema=None
    last_days={}
    rich=H/'benchmark_axes.json'
    axis=json.loads(rich.read_bytes())
    # All 604 keys are selected independently of the input observations.
    by_date=defaultdict(set)
    for p,n,_,_ in json.loads((H/'expected_keys36844.json').read_bytes()):
        d=date.fromisoformat(axis['monthly_axis'][p]['observation_endpoint'])
        by_date[d].add(n)
        require(p in qualification['monthly_eligible'][str(n)],'ALL_FIRST_YEAR_KEYS_QUALIFICATION')
    first_end={(n,d) for d,ns in by_date.items() for n in ns}
    endpoint_hits=set()
    out=None
    saved_rows=0
    tmp=CTX/'sample_prefix.pending'
    try:
        for i,entry in enumerate(completed['source_groups']):
            commit=reader.json(entry['commit']['path'])
            require(commit['run_id']==RUN and commit['source_group']==i and commit['rows']==entry['rows']
                   and commit['facts']==entry['facts'] and commit['source_rg_decode_calls']==1
                   and commit['one_row_group_per_native'] and commit['typed_roundtrip'],
                   f'EXACT_COMMIT:{i}')
            group=physical['groups'][i]
            require(group['group']==i and group['bytes']==commit['compressed_source_read_bytes'],
                    f'COMMIT_TO_PRODUCER_IO:{i}')
            path=Path(entry['facts']['path'])
            raw=reader.get(path,'payload')
            file=pq.ParquetFile(pa.BufferReader(raw))
            require(file.num_row_groups==len(commit['records']) and file.metadata.num_rows==entry['rows'],
                    f'CACHE_FOOTER_COUNTS:{i}')
            if schema is None:
                schema=file.schema_arrow
                require(set(KEEP)<=set(schema.names),'CACHE_TYPED_SCHEMA')
            else:
                require(file.schema_arrow.equals(schema),f'CACHE_SCHEMA_DRIFT:{i}')
            for ng,n in enumerate(sorted(map(int,commit['records']))):
                rec=commit['records'][str(n)]
                require(ng==rec['cache_row_group'],f'PHYSICAL_CACHE_NATIVE_GROUP:{i}:{n}')
                t=file.read_row_group(ng,use_threads=False)
                reader.arrow+=t.nbytes
                require(reader.arrow<=256*MIB and reader.arrow+reader.bytes['payload']<=384*MIB,'DECODE_CAP')
                require(len(t)==rec['rows'] and len(t)>0 and logical_hash(t)==rec['hash'],'TYPED_LOGICAL_ROWS')
                native=integer(t,'native_security_id')
                original=integer(t,'source_row_id')
                original_rg=integer(t,'original_row_group')
                original_off=integer(t,'original_row_offset')
                carrier=integer(t,'carrier_physical_ordinal')
                offsets=integer(t,'carrier_row_offset')
                ds=integer(t,'date',pa.int32())
                require(np.all(native==n) and n%64==8 and np.all(integer(t,'source_namespace_id')==1)
                        and np.all(integer(t,'carrier_row_group')==i),'NATIVE_CARRIER_MAPPING')
                require(np.all(offsets>=0) and np.all(offsets<group['rows']) and
                        np.array_equal(carrier,offsets+group['row_start']),'SOURCE_CARRIER_ORDINAL_NOT_OUTPUT_POSITION')
                require(np.all((original>=0)&(original<45635360)) and np.all((original_rg>=0)&(original_rg<372))
                        and np.all(original_off>=0),'ORIGINAL_ORDINAL_NAMESPACE_DOMAIN')
                for rg in np.unique(original_rg):
                    bases=np.unique((original-original_off)[original_rg==rg])
                    require(len(bases)==1 and original_base.setdefault(int(rg),int(bases[0]))==bases[0],
                            'ORIGINAL_GROUP_OFFSET_IDENTITY')
                require(np.all(ds>=START_D) and np.all(ds<=END_D) and np.all(ds[1:]>ds[:-1]),
                        'CHRONOLOGICAL_UNIQUE_NATIVE_DATES_WITHIN_GROUP')
                require(t['published_at'].null_count==t['available_at'].null_count==t['ordinary_observation_ready'].null_count==len(t),
                        'ACTUAL_CLOCK_AND_OVERLAY_STATUS_NULL')
                dates=col(t,'date').to_pylist()
                require((dates[0].isoformat(),dates[-1].isoformat())==(rec['day_start'],rec['day_end']),
                        'CACHE_NATIVE_BOUNDARIES')
                expected_clocks=[clocks[d.isoformat()] for d in dates]
                require(col(t,'assumed_available_at').to_pylist()==expected_clocks,'STRICT_NEXT_SESSION_CLOSE_PER_ROW')
                counts['assumed_next_close_exact']+=len(t)
                validate_domain(t,counts)
                counts['native_observed_rows']+=len(t)
                observations[n]+=len(t)
                last_days[n]=max(last_days.get(n,dates[-1]),dates[-1])
                endpoint_hits.update((n,d) for d in dates if n in by_date.get(d,()))
                cache_windows[n].append(dict(rec,source_group=i,path=str(path),part_sha256=entry['facts']['sha256']))
                original_arrays.append(original.copy());carrier_arrays.append(carrier.copy())
                pair_arrays.append(((native.astype(np.int64)<<32)|ds).copy())
                if n in caps and ds[0]<=caps[n]:
                    selected=t.select(list(KEEP)).slice(0,int(np.searchsorted(ds,caps[n],side='right')))
                    if out is None:
                        out=pq.ParquetWriter(tmp,selected.schema,compression='zstd')
                    used=sum(x.stat().st_size for x in H.rglob('*') if x.is_file())
                    require(used+selected.nbytes+MIB<64*MIB and shutil.disk_usage(H).free>=8*1024**3+selected.nbytes,
                            'SAMPLE_CHECKPOINT_PREWRITE_LIMIT')
                    out.write_table(selected)
                    saved_rows+=len(selected)
            del file,raw
            print(f'Input RG{i} verified rows={entry["rows"]} project_arrow={reader.arrow}',flush=True)
    finally:
        if out is not None:
            out.close()
    for arrays,name in [(original_arrays,'ORIGINAL'),(carrier_arrays,'CARRIER'),(pair_arrays,'NATIVE_DATE')]:
        flat=np.concatenate(arrays)
        require(len(flat)==790079 and len(np.unique(flat))==790079,f'GLOBAL_{name}_UNIQUE')
    index_records=idx['observations']
    require(len(index_records)==354 and len(observations)==348 and
            sorted(map(int,set(index_records)-set(map(str,observations))))==completed['natives_without_observations'],
            'CANDIDATES_RETAIN_EMPTY_CLASS')
    for n,r in index_records.items():
        integer_n=int(n)
        require(r['observations']==observations[integer_n] and r['windows']==cache_windows[integer_n],
                f'NATIVE_SIDE_INDEX_INDEPENDENT_REBUILD:{n}')
        require(r['ever_nasdaq_candidate']==bool(qualification['monthly_eligible'][n]),'NATIVE_QUALIFICATION_SEPARATE')
    require(sum(bool(m) for m in qualification['monthly_eligible'].values())==106 and
            qualification['run_id']==RUN and qualification['actual_vendor_published_at'] is None,'EVER_QUAL_AND_REAL_CLOCK')
    require(len(first_end)==604 and endpoint_hits==first_end,'ALL_604_REAL_INPUT_EXACT_ENDPOINTS')
    for p,n,_,_ in axis['jan_A70_overlap']:
        require(p in qualification['monthly_eligible'][str(n)],'JAN_ELIGIBLE')
    for p,clock in axis['monthly_axis'].items():
        require(clocks[clock['observation_endpoint']]+timedelta(seconds=1)==datetime.fromisoformat(clock['score_at']),
                'OUTPUT_SCORE_NEXT_CLOSE_PLUS_ONE')
    require(counts['observed_zero_volume']==29493 and counts['native_observed_rows']==790079,
            'PRESERVE_VOLUME_ZERO')
    require(all(counts[k]==v for k,v in completed['counts'].items() if k in counts),'COUNT_DIAGNOSTICS')
    require(saved_rows>0 and tmp.is_file(),'SAMPLE_CHECKPOINT_EXISTS')
    prefix=CTX/'sample_prefix.parquet'
    os.replace(tmp,prefix)
    pbytes=prefix.read_bytes()
    return dict(counts=dict(counts),expected_endpoint_hits=len(endpoint_hits),native_count=len(observations),
        source_location_independent_original_seen_groups=len(original_base),all_original_absolute_archive_prefix_reopened=False,
        input_decoded_arrow_bytes=reader.arrow,prepared_sample_rows=saved_rows,sample=pin(prefix,pbytes))


def main():
    if '--artificial' in sys.argv:
        artificial_check()
        print('PASS input checker synthetic role/mask/zero/hash preflight',flush=True)
        return
    require('--verified-input-once' in sys.argv,'EXPLICIT_INPUT_ONLY_MODE')
    require(shutil.disk_usage(H).free>=8*1024**3+64*MIB,'MIN_FREE_BEFORE_ANY_BODY')
    CTX.mkdir()
    reader=Inputs()
    output={}
    start=time.monotonic()
    print(f'B65 input PID={os.getpid()}',flush=True)
    try:
        pa.set_cpu_count(2);pa.set_io_thread_count(2)
        artificial_check()
        m=json.loads(reader.get(A73/'INPUT_DATA_MANIFEST.json','control',dict(bytes=21764,sha256=MANIFEST)))
        require(m['run_id']==RUN and m['member_count']==50 and m['bytes']==66880960,'MANIFEST_SCOPE')
        reader.entries={r['path']:r for r in m['files']}
        require(len(reader.entries)==50,'EXACT_MANIFEST_PATHS')
        c=reader.json(LIVE/'INPUT_COMPLETE.json')
        idx=reader.json(LIVE/'native_index.json')
        physical=reader.json(LIVE/'physical_readset.json')
        ledger=reader.json(LIVE/'source_read_ledger.json')
        qualification=reader.json(LIVE/'qualification_binding.json')
        incontract=reader.json(LIVE/'input_contract.json')
        require(incontract['actual_available_at'] is incontract['actual_published_at'] is None and
                incontract['open_mask']==897 and incontract['source']['source_rows']==45635360,'TYPED_ROLE_UNIT_CONTRACT')
        require(verify_source_ledger(physical,ledger)==814741,'SOURCE_DECODE_EVIDENCE')
        refs={}
        for n,r in sorted(c['public_references'].items()):
            b=reader.get(r['path'],'payload')
            fp=CTX/n
            bounded_output(fp,b)
            refs[n]=pin(fp,b)
        # Call the known calendar parser without using producer state.
        cal_file=next(v for k,v in refs.items() if k.endswith('.gz'))
        clocks=parse_clocks(Path(cal_file['path']).read_bytes())
        output.update(body(reader,c,idx,physical,qualification,clocks))
        output.update(status='PASS_INPUT_ONLY',public_reference_checkpoints=refs)
        print('B65 INPUT verified all scopes and saved sampled prefixes',flush=True)
    except BaseException:
        output.update(status='FAIL',error=traceback.format_exc())
        raise
    finally:
        output.update(pid=os.getpid(),elapsed=time.monotonic()-start,bytes=dict(reader.bytes),readback_events=reader.reads,
                      peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024),
                      raw_source_body_opens=0,old_answer_opens=0,effect_runs=0)
        bounded_output(CTX/'input_receipt.json',wire(output)+b'\n')


if __name__=='__main__':
    main()
