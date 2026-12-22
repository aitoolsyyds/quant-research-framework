"""Once-only A60 typed projection into an atomic B51 input package. No factor runner."""
from datetime import datetime
from hashlib import sha256
from importlib.util import module_from_spec,spec_from_file_location
from pathlib import Path
import io
import json
import os
import resource
import shutil
import sys
import time
import traceback

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
N=H.parent
BOARD=N.parents[1]
CTL=BOARD/'中控/新中控接手_2026-12-01'
B50=N/'B_首批61真实供给绑定候选_v50'
B50_SHA='5ae5c6f5a69976c30840fc5428f5180b6c0ab080d3d39621f9f195a6cc80930f'
A60=N/'A_试点网格与物理读集_v60'
A60_SHA='b0f702a1a4e3abaefb7bbf1fb92f97636079e403f3570c5c3155e7ad5c6dcda5'
PROOF=A60/'metadata_skip_addendum_v1'
PROOF_SHA='06062d8245ec7af365b4e74da2828b8d85deea685d3e2863268477a5394d383e'
ACCEPT=CTL/'A63共享投影与完成状态独立中控验收_v1.json'
ACCEPT_SHA='e50f043288900cbeca1dbd71f51db9b08bae467567335a706486452b47f3837b'
A63=N/'A_共享投影完成状态修复_v63'
A63_SHA='be6c39466e6b30a6796139085baaadd3195e7ffcc1792b805134ab4375beca4f'
A61=N/'A_首批61共享行情投影_v61'
A61_SHA='dc0ba1484fbbf896a01f6ba972fa9fce5cfa0670a3e87defd541fdd0c1efda5e'
G2=N.parent/'阶段5顺序数据验收/G2_既有行情注册适配_v1'
RANGES=N/'A_四ID决策资格单RG投影_v34/project.py'
LIMITS=dict(footer=4*2**20,body=512*2**20,decoded=10717434,selected=150000)
OUTPUT_CAP=64*2**20
RESERVE=8*2**30
RSS_CAP=2*2**30
CONTROL_CAP=64*2**20
reads={}
source_open_counts={}
control_paths=set()
source_paths=set()
control_bytes_meter=0
ledger={}
mode=sys.argv[1] if len(sys.argv)==2 else ''
if mode not in {'preflight','run'}:
    raise SystemExit('expected explicit preflight or run')


def digest(b):return sha256(b).hexdigest()

def validate(ok,why):
    if not ok:
        raise ValueError(why)

def open_audit(event,args):
    global control_bytes_meter
    if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
        return
    p=Path(os.fsdecode(args[0])).absolute()
    if not p.is_relative_to(BOARD):
        return
    write=bool(args[2]&(os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC))
    if p.is_relative_to(H):
        return
    if write:
        raise ValueError('WRITE_OUTSIDE_B51:'+str(p))
    if p in control_paths:
        control_bytes_meter+=p.stat().st_size
        validate(control_bytes_meter<=CONTROL_CAP,'PUBLIC_CONTROL_BUDGET')
        return
    if mode=='run' and p in source_paths:
        source_open_counts[str(p)]=source_open_counts.get(str(p),0)+1
        validate(source_open_counts[str(p)]==1,'SOURCE_REOPEN:'+str(p))
        return
    raise ValueError('OUTSIDE_FROZEN_B51_READSET:'+str(p))

sys.addaudithook(open_audit)

def pinned(path,expected):
    path=Path(path)
    key=str(path)
    validate(key not in reads,'DUPLICATE_EXPLICIT_CONTROL_READ:'+key)
    control_paths.add(path)
    b=path.read_bytes()
    check=digest(b)
    if isinstance(expected,str):
        validate(check==expected,'PIN_DRIFT:'+key)
    else:
        validate(check==expected['sha256'] and len(b)==expected['bytes'],'PIN_DRIFT:'+key)
    reads[key]=dict(bytes=len(b),sha256=check)
    return b

def manifest(path,sha):
    m=json.loads(pinned(path,sha))
    return {Path(r.get('relative_path',r.get('path'))).name:r for r in m['files']}

def load_module(name,p,body):
    spec=spec_from_file_location(name,p)
    mod=module_from_spec(spec)
    sys.modules[name]=mod
    exec(compile(body,str(p),'exec'),vars(mod))
    return mod

def output_bytes():
    return sum(p.stat().st_size for p in H.rglob('*') if p.is_file())

def write_json(path,data):
    payload=(json.dumps(data,ensure_ascii=False,indent=2)+'\n').encode()
    validate(output_bytes()+len(payload)<=OUTPUT_CAP,'FULL_OUTPUT_BUDGET')
    with Path(path).open('xb') as f:
        f.write(payload)
        f.flush()
        os.fsync(f.fileno())

def peak():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)


def preflight():
    free=shutil.disk_usage(H).free
    validate(free>RESERVE+OUTPUT_CAP,'FREE_DISK_BELOW_RESERVE_PLUS_OUTPUT')
    accepted=json.loads(pinned(ACCEPT,ACCEPT_SHA))
    validate(accepted['status']=='ACCEPTED_SELECTED_TYPED_PROJECTION_AND_LIFECYCLE_ARTIFICIAL_QA'
             and accepted['A63_manifest']==A63_SHA and accepted['A61_manifest']==A61_SHA
             and accepted['checks']==38 and accepted['native_exit']==0,'A63_INDEPENDENT_RECEIPT')
    a60m=manifest(A60/'delivery_manifest.json',A60_SHA)
    plan=json.loads(pinned(A60/'first61_exact_price_readset.json',a60m['first61_exact_price_readset.json']))
    grid=json.loads(pinned(A60/'grid_and_counts.json',a60m['grid_and_counts.json']))
    saved_footer=json.loads(pinned(A60/'footer_metadata_ledger.json',a60m['footer_metadata_ledger.json']))
    proofm=manifest(PROOF/'delivery_manifest.json',PROOF_SHA)
    proof=json.loads(pinned(PROOF/'metadata_scope_proof.json',proofm['metadata_scope_proof.json']))
    a61m=manifest(A61/'delivery_manifest.json',A61_SHA)
    a63m=manifest(A63/'delivery_manifest.json',A63_SHA)
    archived=json.loads(pinned(A61/'future_input_binding.json',a61m['future_input_binding.json']))
    validate(archived['frozen_plan_sha256']==a60m['first61_exact_price_readset.json']['sha256'],'A61_ARCHIVE_MEMBER_PLAN_BINDING')
    desc=json.loads(pinned(G2/'source_descriptor.json','4672ac12721d4ec08c5e04e5870fd3b1472fb27685adbbcd0c389ed114257674'))
    legacy=load_module('_b51_g2',G2/'legacy_stocks.py',
                       pinned(G2/'legacy_stocks.py','af4afce82773ddd106e4a821c215342ef8d65b713de5b70cad4bf2d69920c633'))
    ranges=load_module('_b51_range',RANGES,pinned(RANGES,'d8f98a41919badd8addb47a4933b9c0c8b39bf5dde25c462888330546e87b17a'))
    a63_source=pinned(A63/'projection.py',a63m['projection.py'])
    # The A63 module itself verifies this exact original A61 code before reuse.
    original=A61/'projection.py'
    control_paths.add(original)
    validate(a61m['projection.py']['sha256'].encode() in a63_source,'A63_A61_EDGE')
    projection=load_module('_b51_a63',A63/'projection.py',a63_source)
    reads[str(original)]=dict(a61m['projection.py'])
    members=projection.bind_a60_plan(plan,desc,proof,archived['planned_parts'])
    bm=manifest(B50/'delivery_manifest.json',B50_SHA)
    load_module('kernel_binding',B50/'kernel_binding.py',pinned(B50/'kernel_binding.py',bm['kernel_binding.py']))
    # B50 declarations and the pure Arrow digest only. No Pilot or calculation object.
    binding=load_module('_b51_b50_iotype',B50/'supply.py',pinned(B50/'supply.py',bm['supply.py']))
    ids=sorted({i for p in plan['physical_parts'] for i in p['selected_native_ids']})
    groups=sum(len(p['row_groups']) for p in plan['physical_parts'])
    paths={Path(p) for p in members}
    validate(len(paths)==len(ids)==15 and groups==172 and tuple(plan['logical_columns'])==projection.COLUMNS,'A60_SCOPE_DRIFT')
    validate(not set(paths)&{Path(desc[k]) for k in ('overlay_identity','preunit_candidates')},'A60_EXCLUDES_OVERLAY')
    for f in paths:
        st=f.stat()
        validate((st.st_size,st.st_mtime_ns)==(members[str(f)]['bytes'],members[str(f)]['mtime_ns']),'SOURCE_STAT_DRIFT:'+str(f))
    start,end=map(legacy.day,plan['input_range'])
    as_of=max(datetime.fromisoformat(q['primary_decision_at']) for q in grid['monthly_grid'])
    pre=dict(status='METADATA_AND_STAT_PREFLIGHT_PASS',source_files=15,native_ids=ids,
             file_rows_groups=groups,columns=plan['logical_columns'],source_span=plan['input_range'],
             a60_prior_footer_ledger_binding=reads[str(A60/'footer_metadata_ledger.json')],
             a60_prior_footer_evidence_keys=list(saved_footer),next='A63 reverifies each exact live footer before its own data bytes',
             cap=LIMITS,model_id=desc['availability_model_id'],load_max_as_of=as_of.isoformat(),
             core_planned_source_body_bytes=plan['compressed_numeric_price_projection_bytes'],
             actual_open_files=0,actual_price_body_bytes=0,archive_sha_source='existing accepted members, not live whole-file digest',
             accepted_manifest=A63_SHA,original_projection_manifest=A61_SHA,
             free_disk_bytes=free,output_cap_bytes=OUTPUT_CAP,disk_reserve_bytes=RESERVE,
             read_control_bytes=control_bytes_meter,source_stat_members=members)
    return pre,projection,legacy,ranges,plan,desc,ids,start,end,as_of,binding,paths


class CappedWriter(io.RawIOBase):
    def __init__(self,handle,max_bytes):
        super().__init__()
        self.handle=handle
        self.max_bytes=max_bytes

    def writable(self):return True

    def tell(self):return self.handle.tell()

    def write(self,data):
        validate(self.tell()+len(data)<=self.max_bytes,'CACHE_PREWRITE_BYTE_CAP')
        return self.handle.write(data)


def full_sha(path):
    s=sha256()
    n=0
    with path.open('rb') as f:
        for buffer in iter(lambda:f.read(2**20),b''):
            s.update(buffer);n+=len(buffer)
    return dict(bytes=n,sha256=s.hexdigest())


def verify_ledger(fresh,plan,rows):
    validate(ledger.get('run_id')==fresh and ledger.get('complete') is True,'A63_CURRENT_RUN_NOT_EXHAUSTED')
    expected={p['source']['path']:{g['row_group']:g['rows'] for g in p['row_groups']} for p in plan['physical_parts']}
    validate(len(ledger['files'])==15 and set(source_open_counts)==set(expected),'A61_PART_COUNT')
    actual_counts={k:0 for k in LIMITS}
    for f in ledger['files']:
        validate(f['identity_before']==f['identity_after'],'SOURCE_HANDLE_STAT_DRIFT')
        groups={g['row_group']:g['decoded_rows'] for g in f['row_groups']}
        validate(groups==expected[f['path']] and len(groups)==len(f['row_groups']),'A60_EXACT_ROW_GROUP_SET')
        for g in f['row_groups']:
            validate(g['columns']==plan['logical_columns'] and g['calls']==1,'A60_EXACT_COLUMN_CALL')
            actual_counts['decoded']+=g['decoded_rows'];actual_counts['selected']+=g['selected_rows']
        for r in f['reads']:
            phase=r['phase'].lower()
            validate(phase in ('footer','body') and len(r['sha256'])==64,'SOURCE_READ_RECEIPT')
            actual_counts[phase]+=r['bytes']
    validate(actual_counts==ledger['counts'] and actual_counts['decoded']==10717434 and actual_counts['selected']==rows
             and all(actual_counts[k]<=budget for k,budget in LIMITS.items()),'SOURCE_RECONCILIATION_COUNTS')
    return actual_counts


def batch_digest(batch):
    obj=batch.to_pydict()
    body=json.dumps(obj,sort_keys=True,separators=(',',':'),ensure_ascii=False,
                    default=lambda x:x.isoformat()).encode()
    return digest(body)


def enforce_arrow(schema,binding):
    validate(schema.metadata==binding.PROJECTION_METADATA,'A61_SCHEMA_METADATA')
    validate(set(schema.names)==set(binding.SOURCE_BASE_TYPES) and len(schema.names)==len(binding.SOURCE_BASE_TYPES),'A61_SCHEMA_FIELDS')
    validate(all(schema.field(name).type==typ for name,typ in binding.SOURCE_BASE_TYPES.items()),'A61_SCHEMA_TYPES')


def stage_projection(meta,projection,legacy,ranges,plan,desc,ids,start,end,as_of,binding,allowed):
    validate(not any(p.name.startswith('pending_') or p.name=='prepared_input_v1' for p in H.iterdir()),'EXISTING_REAL_ATTEMPT_STOP')
    source_paths.update(allowed)
    started=time.monotonic()
    stream=projection.iter_projection(plan,desc,legacy,ranges,native_ids=ids,start=start,end=end,
        model_id=desc['availability_model_id'],as_of=as_of,limits=LIMITS,ledger=ledger,batch_size=8192)
    fresh=ledger.get('run_id')
    validate(type(fresh)is str and len(fresh)==32 and ledger.get('complete') is False and not source_open_counts,'A63_FRESH_INITIALIZED_NO_OPENS')
    pending=H/f'pending_{fresh}'
    pending.mkdir()
    path=pending/'observed_prices.parquet'
    write_json(pending/'started.json',dict(pid=os.getpid(),run_id=fresh,entry=str(Path(__file__)),
        started_utc=datetime.now().astimezone().isoformat(),mode='EXACT_A60_PRICE_INPUT_ONLY',load_max_as_of=as_of.isoformat(),
        real_factors=0,events=0))
    print(json.dumps(dict(stage='REAL_PROJECTION_STARTED',pid=os.getpid(),run_id=fresh,output=str(pending))),flush=True)
    counts=0
    batch_hashes=[]
    by_native={}
    cached_bytes=0
    max_pressure=0
    try:
        # Bound Parquet writes before bytes leave the process, leaving up to
        # 8 MiB inside the output cap for the per-range read and freeze receipts.
        output_limit=OUTPUT_CAP-output_bytes()-8*2**20
        validate(output_limit>0,'STAGING_OUTPUT_BUDGET')
        with path.open('xb',buffering=0) as handle:
            sink=pa.PythonFile(CappedWriter(handle,output_limit),mode='w')
            writer=None
            try:
                for batch in stream:
                    if writer is None:
                        enforce_arrow(batch.schema,binding)
                        writer=pq.ParquetWriter(sink,batch.schema,compression='zstd',store_schema=True)
                    for key in ('published_at','available_at','ordinary_observation_ready'):
                        validate(batch[key].null_count==batch.num_rows,'UNSUPPORTED_TYPED_PUBLICATION_OR_ORDINARY_FLAG:'+key)
                    validate(ledger['run_id']==fresh and ledger.get('complete') is False,'A63_COMPLETED_BEFORE_EXHAUSTION')
                    counts+=batch.num_rows
                    validate(counts<=LIMITS['selected'],'SELECTED_BUDGET')
                    validate(peak()<=RSS_CAP,'RUNNING_RSS_BUDGET')
                    batch_hashes.append(batch_digest(batch))
                    writer.write_batch(batch,row_group_size=batch.num_rows)
                validate(writer is not None and counts>0,'NO_PROJECTED_ROWS')
            finally:
                if writer is not None:
                    writer.close()
                sink.close()
                handle.flush();os.fsync(handle.fileno())
        cnt=verify_ledger(fresh,plan,counts)
        write_json(pending/'source_ranges_ledger.json',ledger)
        print(json.dumps(dict(stage='SOURCE_EXHAUSTED_AND_WRITTEN',pid=os.getpid(),run_id=fresh,counts=cnt,
                              cache_bytes=path.stat().st_size)),flush=True)

        # Reopen only the new derived cache. Verify every emitted source value
        # across Parquet serialization; source files are already closed.
        cache=full_sha(path)
        with path.open('rb') as own_file:
            check=pq.ParquetFile(pa.PythonFile(own_file,mode='r'),pre_buffer=False)
            enforce_arrow(check.schema_arrow,binding)
            validate(check.metadata.num_rows==counts and check.num_row_groups==len(batch_hashes),'CACHE_FOOTER_SHAPE')
            actual_tables=[]
            for i,expected in enumerate(batch_hashes):
                t=check.read_row_group(i,use_threads=False)
                batch,=t.to_batches()
                validate(batch_digest(batch)==expected,'CACHE_ROW_GROUP_VALUE_DRIFT:'+str(i))
                actual_tables.append(t)
            check.close()
        table=pa.concat_tables(actual_tables)
        validate(table.nbytes<=binding.MAX_TABLE_BYTES,'B50_TYPED_ARROW_CONSUMPTION_CAP')
        actual_ids=set(table['native_security_id'].to_pylist())
        validate(actual_ids==set(ids),'OUTPUT_NATIVE_ID_SET')
        date_lo,date_hi=pc.min_max(table['date']).as_py().values()
        validate(start<=date_lo<=date_hi<=end,'OUTPUT_DATE_RANGE')
        observed=table.select(['native_security_id','date']).group_by('native_security_id',use_threads=False).aggregate(
            [('date','count'),('date','min'),('date','max')])
        for r in observed.to_pylist():
            by_native[str(r['native_security_id'])]=dict(rows=r['date_count'],first=r['date_min'].isoformat(),last=r['date_max'].isoformat())
        validate(peak()<=RSS_CAP,'READBACK_RSS_BUDGET')
        typed_sha=binding.table_sha(table)
        ledger_sha=digest(json.dumps(ledger,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode())
        completion=dict(run_id=fresh,state='EXHAUSTED_SUCCESS',producer_manifest_sha256=A63_SHA,
                        readset_sha256=reads[str(A60/'first61_exact_price_readset.json')]['sha256'],
                        projection_sha256=typed_sha,ledger_sha256=ledger_sha)
        binding.verify_completion(ledger,completion,A63_SHA,completion['readset_sha256'],typed_sha,
            lambda obj:digest(json.dumps(obj,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()),expected_run_id=fresh)
        null_summary={f:table[f].null_count for f in ('published_at','available_at','assumed_available_at','ordinary_observation_ready',*projection.a61.PRICE_FIELDS)}
        source_id_counts=dict(file_id_values=sorted(set(table['source_file_id'].to_pylist())),
                             unit_version_values=sorted(set(table['unit_version'].to_pylist())),
                             availability_model_values=sorted(set(table['availability_model_id'].to_pylist())))
        validate(source_id_counts['file_id_values']==[desc['source']['source_file_id']]
                 and source_id_counts['unit_version_values']==[desc['unit_version']]
                 and source_id_counts['availability_model_values']==[desc['availability_model_id']],'OUTPUT_SOURCE_ROLE_BINDINGS')
        role_diag=dict(null_cells=null_summary,zero_volume_rows=pc.sum(pc.equal(table['volume'],0)).as_py(),
                       issue_mask_nonzero=pc.sum(pc.not_equal(table['field_issue_mask'],0)).as_py())
        write_json(pending/'completion.json',completion)
        write_json(pending/'input_manifest.json',dict(status='COMPLETE_TYPED_REAL_INPUT_MATERIALIZATION_NO_FACTOR_CALCULATIONS',
            origin='REAL',run_id=fresh,expected_run_id_at_creation=fresh,scope_files=15,exact_rg=172,
            columns=plan['logical_columns'],row_counts=cnt,parquet=dict(path='observed_prices.parquet',**cache),
            canonical_arrow_sha256=typed_sha,selected_arrow_nbytes=table.nbytes,parquet_output_row_groups=len(batch_hashes),
            preserved_output_value_hashes_all_row_groups=True,rows_by_native_id=by_native,source_role_bindings=source_id_counts,
            role_diagnostics=role_diag,reference_inputs_read=0,computed_factor_rows=0,
            loaded_at_as_of=as_of.isoformat(),actual_publication='NULL',model_id=desc['availability_model_id'],
            original_physical_locator='source_file_id/original parquet RG/row offset/source ordinal',
            array_record_order='A63 emitted selection order',materialized_as='observed rows; absence belongs to downstream calendar expansion',
            sources_whole_file_rehashed=False,source_body_opens=len(source_open_counts),source_ledger='source_ranges_ledger.json',
            completion='completion.json'))
        write_json(pending/'execution_receipt.json',dict(pid=os.getpid(),run_id=fresh,execution_version='B51_OUTPUT_ONLY_V1',
            native_exit_if_successful=0,elapsed_s=time.monotonic()-started,projection_read_totals=cnt,source_open_counts=source_open_counts,
            pinned_controls=reads,explicit_control_bytes=control_bytes_meter,peak_rss_bytes=peak(),
            arrow_compute_threads=pa.cpu_count(),arrow_io_threads=pa.io_thread_count(),
            budgets=dict(raw=LIMITS,full_output_bytes=OUTPUT_CAP,free_disk_reserve=RESERVE,peak_rss_bytes=RSS_CAP),
            initial_disk_free=meta['free_disk_bytes'],free_disk_before_commit=shutil.disk_usage(H).free,
            external_io=0,other_real_body_reads=0,reference_body_reads=0,old_results_read=0,factors=0,labels=0,effects=0))
        validate(output_bytes()<=OUTPUT_CAP and shutil.disk_usage(H).free>=RESERVE,'OUTPUT_OR_DISK_RESERVE_BEFORE_COMMIT')
        result=H/'prepared_input_v1'
        validate(not result.exists(),'B51_DESTINATION_ALREADY_EXISTS')
        os.rename(pending,result)
        print(json.dumps(dict(stage='COMMITTED',pid=os.getpid(),run_id=fresh,rows=counts,bytes=cache['bytes'],
                       arrow_nbytes=table.nbytes,peak_rss_bytes=peak(),counts=cnt,output=str(result))),flush=True)
    except BaseException:
        if not (pending/'failure.json').exists():
            write_json(pending/'failure.json',dict(pid=os.getpid(),run_id=fresh,traceback=traceback.format_exc(),
                     source_counts=ledger.get('counts'),source_opens=source_open_counts,
                     ledger_complete=ledger.get('complete'),pending_path=str(pending),automatic_retry=False))
        if not (pending/'source_ranges_ledger.json').exists():
            write_json(pending/'source_ranges_ledger.json',ledger)
        raise


def main():
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    values=preflight()
    pre=values[0]
    if mode=='preflight':
        write_json(H/'preflight.json',pre)
        print(json.dumps({k:pre[k] for k in ('status','source_files','file_rows_groups','free_disk_bytes','read_control_bytes','actual_price_body_bytes')}),flush=True)
    else:
        stage_projection(*values)


if __name__=='__main__':
    main()
