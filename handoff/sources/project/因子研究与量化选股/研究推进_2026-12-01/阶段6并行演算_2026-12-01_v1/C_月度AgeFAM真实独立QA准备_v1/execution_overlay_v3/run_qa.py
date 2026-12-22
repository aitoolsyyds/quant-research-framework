"""Independent complete-pool Age/FAM QA. Single source pass; no Beta math."""
import os
for k in ('OPENBLAS_NUM_THREADS','OMP_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS'):os.environ[k]='2'
import csv,gc,gzip,hashlib,io,json,resource,signal,sys,time
from collections import Counter
from pathlib import Path
from datetime import datetime,timezone
sys.dont_write_bytecode=True
from io_meter import Meter
P=Path(__file__).resolve().parent;PREP=P.parent;BASE=PREP.parent;BOARD=BASE.parents[1];PROJECT=BOARD.parent
AUTH=BOARD/'中控/新中控接手_2026-12-01/月度AgeFAM完整目标池独立QA中控采用_v1.json'
OUT=P/'run1'
if OUT.exists():raise FileExistsError('Preserve existing run; no automatic replay.')
# One authority bootstrap read is explicitly charged after meter construction.
auth_bytes=AUTH.read_bytes();AUTHORITY=json.loads(auth_bytes);B=AUTHORITY['budgets']
payloads=AUTHORITY['C_verified_monthly_buffers']+AUTHORITY['known_support']+AUTHORITY['producer_comparison_files']+AUTHORITY['shared_history_parts']
meter=Meter(PROJECT,[x['path']for x in payloads],OUT,B['payload_support_checkpoint_file_reads_cap'],B['control_code_metadata_file_reads_cap'],B['combined_new_run_logical_file_IO_cap'])
meter.charge(AUTH,len(auth_bytes),'control');meter.opens[str(AUTH),'control']+=1
OUT.mkdir();(OUT/'consumed_copies').mkdir()
START=time.monotonic();READS={};WRITTEN={};DIFFS=[];COMPARES=Counter();MAXDIFF=0.;ACTIVE=0;STAGE='PRE_BOOTSTRAP'


def write(name,obj):
    q=OUT/name;data=(json.dumps(obj,ensure_ascii=False,indent=2,default=str)+'\n').encode();q.write_bytes(data)
    WRITTEN[str(q)]={'path':str(q),'bytes':len(data),'sha256':hashlib.sha256(data).hexdigest()}


def log(**x):print(json.dumps({'at_utc':datetime.now(timezone.utc).isoformat(),**x}),flush=True)


def rss():return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin'else 1024)


def deep(roots):
    seen=set();stack=list(roots);n=0
    while stack:
        x=stack.pop()
        if id(x)in seen:continue
        seen.add(id(x));n+=sys.getsizeof(x)
        if isinstance(x,dict):stack.extend(x.keys());stack.extend(x.values())
        elif isinstance(x,(list,tuple,set,frozenset)):stack.extend(x)
        elif hasattr(x,'__dict__')and x.__class__.__module__ in ('reference','history_hash'):stack.extend(vars(x).values())
    return n


def enforce(roots=(),transient=0):
    global ACTIVE
    ACTIVE=max(ACTIVE,deep(roots)+transient)
    assert ACTIVE<=B['active_data_cap'],('ACTIVE',ACTIVE)
    assert rss()<=B['RSS_cap'],('RSS',rss())
    assert time.monotonic()-START<=B['total_seconds'],'TIME'
    assert sum(q.stat().st_size for q in OUT.rglob('*')if q.is_file())<=B['output_cap'],'OUTPUT'


def pinread(x):
    data=Path(x['path']).read_bytes()
    assert len(data)==x['bytes']and hashlib.sha256(data).hexdigest()==x['sha256'],x['path']
    return data


def body(x,copy=False):
    q=Path(x['path']);assert str(q)not in READS
    before=q.stat();assert before.st_size==x['bytes']
    if 'mtime_ns'in x:assert before.st_mtime_ns==x['mtime_ns']
    READS[str(q)]={'state':'READ_STARTED','bytes_expected':x['bytes']};write('payload_ledger.json',READS)
    data=pinread(x);after=q.stat();assert(before.st_size,before.st_mtime_ns)==(after.st_size,after.st_mtime_ns)
    READS[str(q)].update(state='VERIFIED_SAME_BUFFER_SHA_DECODE',bytes=len(data),sha256=x['sha256'],opens=1)
    if copy:
        target=OUT/'consumed_copies'/(hashlib.sha256(str(q).encode()).hexdigest()[:20]+'.bin')
        target.write_bytes(data);WRITTEN[str(target)]={'path':str(target),'bytes':len(data),'sha256':x['sha256'],'origin':'consumed verified samebuffer copy'}
    write('payload_ledger.json',READS);return data


def compare(own,producer,path=''):
    global MAXDIFF
    if isinstance(own,dict)and isinstance(producer,dict):
        if set(own)!=set(producer):DIFFS.append({'path':path,'key_difference':[sorted(set(own)-set(producer)),sorted(set(producer)-set(own))]})
        for k in set(own)&set(producer):compare(own[k],producer[k],path+'.'+k)
    elif isinstance(own,list)and isinstance(producer,list):
        if len(own)!=len(producer):DIFFS.append({'path':path,'lengths':[len(own),len(producer)]});return
        for i,(a,b)in enumerate(zip(own,producer)):compare(a,b,path+f'[{i}]')
    elif path.rsplit('.',1)[-1]in ('value','raw_value')and own is not None and producer is not None:
        diff=abs(float(own)-float(producer));MAXDIFF=max(MAXDIFF,diff);COMPARES['fixed_tolerance_values']+=1
        threshold=0. if path.startswith('age_')or path.startswith('age_diagnostics_')else 1e-12+1e-10*abs(float(own))
        if not(__import__('math').isfinite(float(own))and __import__('math').isfinite(float(producer)))or diff>threshold:DIFFS.append({'path':path,'independent':own,'producer':producer,'difference':diff})
    else:
        COMPARES['exact']+=1
        if type(own)is not type(producer)and own is not None and producer is not None:
            if not(isinstance(own,(int,float))and not isinstance(own,bool)and isinstance(producer,(int,float))and not isinstance(producer,bool)):
                DIFFS.append({'path':path,'types':[str(type(own)),str(type(producer))]});return
        if own!=producer:DIFFS.append({'path':path,'independent':own,'producer':producer})


def timeout(*_):raise TimeoutError('C_QA_600S_KEEP_CHECKPOINT_NO_AUTO_REPLAY')


try:
    signal.signal(signal.SIGALRM,timeout);signal.alarm(B['total_seconds'])
    with meter:
        assert AUTHORITY['status']=='CONTROLLER_ADOPT_C_MONTHLY_AGE_FAM_FULL_POOL_INDEPENDENT_QA_WITH_FROZEN_EXECUTION_OVERLAY_GATES'
        frozen=json.loads((P/'CODE_READY.json').read_text())
        for x in frozen['files']:pinread(x)
        assert frozen['authority_sha256']==hashlib.sha256(auth_bytes).hexdigest()
        for k in ('C_preparation_manifest','C_read_plan','D_READY','D_actual_output_manifest','D_shared_history_index','input_acceptance','method_adoption'):pinread(AUTHORITY[k])
        method=json.loads(pinread(AUTHORITY['method_adoption']));assert method['source_ids']==['OSAP:2026.10:FirmAge','OSAP:2026.10:FirmAgeMom']
        # The existing two roles are genuinely checked; nominal/count are an
        # exact adopted native increment. Never rename nonexistent old prc.
        sys.path.insert(0,str(BOARD/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1'))
        from reader import Stage5Reader
        rdr=Stage5Reader();identity=rdr.guard_identity();decisions=[]
        approved=json.loads((PREP/'actual_role_preflight.json').read_text())
        for sid,role,fields in [('OSAP:2026.10:FirmAge','time_avail_m',['stocks.date']),('OSAP:2026.10:FirmAgeMom','ret',['stocks.closeadj','stocks.date'])]:
            d=rdr.read_for_use(sid,role,purpose='stage6_numeric_validation',**identity,binding={'fields':fields},stage5_approval=approved['stage5_approval']);assert d.allowed
            decisions.append({'source_id':sid,'role':role,'code':d.code})
        assert any(x.get('error_type')=='GateError'and'UNKNOWN_ROLE'in x.get('error','')for x in approved['decisions'])
        assert method['scope']['projected_columns']==15 and method['scope']['output_target_pool']==2590
        required={'vendor_observed_month_count','vendor_history_origin','vendor_left_censored','last_observed_closeunadj','nominal_price_quality_ready'}
        assert all(required<=set(x['columns'])for x in method['exact_monthly_whitelist'])
        del rdr;gc.collect()
        write('actual_guard.json',{'before_any_body_hash_decode':True,'original_decisions':decisions,'native_nominal_count_increment':AUTHORITY['method_adoption'],'prc_old_UNKNOWN_ROLE_preserved':True,'control_bytes_before_payload':meter.bytes['control'],'RSS':rss()})
        enforce();meter.authorized=True
        log(stage='ACTUAL_GUARDS_PASS_BODY_READS_ZERO',PID=os.getpid(),controls=meter.bytes['control'],RSS=rss())
        import pyarrow as pa,pyarrow.parquet as pq
        pa.set_cpu_count(2);pa.set_io_thread_count(2)
        sys.path.insert(0,str(PREP))
        from reference import Census,age_output,fam_output,calendar_clock_lookup
        from history_hash import Rolling
        from schema_adapter import expected_age,expected_fam,expected_typed
        supports={x['role']:x for x in AUTHORITY['known_support']}
        caldata=body(supports['publicnextsessioncalendar'])
        calendar=list(csv.DictReader(io.StringIO(gzip.decompress(caldata).decode())))
        for r in calendar:r['close_at']=r.pop('close')
        clock_lookup=calendar_clock_lookup(calendar);del calendar,caldata
        targets=pq.read_table(pa.BufferReader(body(supports['fullhistoricaldecisionpool'])),columns=['permaticker'])['permaticker'].to_pylist()
        assert len(targets)==2590 and len(set(targets))==2590 and all(type(x)is int for x in targets)
        targets.sort();census=Census(targets,calendar_clock=clock_lookup)
        fields=[x['name']for x in AUTHORITY['shared_history_schema']]
        expected_history=Rolling(targets,fields)
        plan=json.loads(pinread(AUTHORITY['C_read_plan']));columns=plan['selected_columns']
        STAGE='C_MONTHLY_SINGLE_PASS'
        for x in sorted(AUTHORITY['C_verified_monthly_buffers'],key=lambda x:x['bucket']):
            data=body(x);pf=pq.ParquetFile(pa.BufferReader(data));offset=0
            assert pf.metadata.num_rows==x['expected_rows']
            for batch in pf.iter_batches(batch_size=4096,columns=columns,use_threads=False):
                rows=batch.to_pylist()
                for j,row in enumerate(rows):
                    row.update(v16_bucket=x['bucket'],v16_file_ordinal=offset+j,input_part=x['original_accepted_source_path'],input_part_sha256=x['sha256'],v16_monthly_physical_ordinal=offset+j)
                    expected_history.feed(row);census.consume(row)
                offset+=len(rows)
            enforce([census,expected_history,targets],len(data)+batch.nbytes+8*1024**2)
            del pf,data,rows,batch
            write('source_progress.json',{'committed_bucket':x['bucket'],'rows':census.rows,'classes':len(census.seen),'data_IO':meter.bytes['data'],'no_replay':True})
            if x['bucket']%16==0:log(stage='C_SOURCE_BUCKET',bucket=x['bucket'],rows=census.rows,data_IO=meter.bytes['data'],RSS=rss())
        assert census.rows==1723735 and len(census.seen)==16969
        wanted_history=expected_history.result();del expected_history
        assert wanted_history['rows']==213789
        write('independent_history_hashes.json',wanted_history)
        # Build all mathematical answers before opening any producer result.
        age=age_output(census,targets,signal_at='2021-01-04T21:00:00+00:00')
        diag=age_output(census,[107345,108317,108939],tag='separate_diagnostic',signal_at='2021-01-04T21:00:00+00:00')
        fam,rank=fam_output(census,targets,signal_at='2021-01-04T21:00:00+00:00')
        own={'age':[expected_age(r,census)for r in age],'age_diagnostics':[expected_age(r,census)for r in diag],'fam':[expected_fam(r,census)for r in fam]}
        write('independent_age.json',own['age']);write('independent_age_diagnostics.json',own['age_diagnostics']);write('independent_fam.json',own['fam']);write('independent_qcut_reference.json',rank)
        write('independent_fam_rationals.json',[{'permaticker':r['permaticker'],'value':r['raw_value'],'exact':r['exact_rational'],'reason':r['reason']}for r in fam])
        del age,diag,fam;gc.collect();enforce([census,wanted_history,own,targets],8*1024**2)
        STAGE='D_SHARED_HISTORY_HASH_ONLY'
        actual_history=Rolling(targets,fields,already_retained=True);cache_rows=0
        for x in sorted(AUTHORITY['shared_history_parts'],key=lambda x:x['bucket']):
            data=body(x,copy=True);pf=pq.ParquetFile(pa.BufferReader(data))
            actual_schema=[{'name':f.name,'type':str(f.type),'nullable':f.nullable}for f in pf.schema_arrow]
            assert actual_schema==AUTHORITY['shared_history_schema']
            assert pf.metadata.num_rows==x['rowcount']
            for batch in pf.iter_batches(batch_size=4096,use_threads=False):
                for row in batch.to_pylist():
                    assert row['v16_bucket']==x['bucket'];actual_history.feed(row);cache_rows+=1
            del data,pf
        actual=actual_history.result();compare(wanted_history,actual,'shared_history');write('history_verification.json',{'rows':cache_rows,'expected':wanted_history,'actual':actual,'comparison_differences':len(DIFFS),'fields':fields,'Beta_math':False})
        del actual_history,actual;gc.collect()
        STAGE='PRODUCER_COMPARE_ONLY'
        supplement=None
        for x in AUTHORITY['producer_comparison_files']:
            name=Path(x['path']).name;data=body(x,copy=True)
            if name.endswith('.json')and name!='fam_missing_dependency_details.json':
                lane=name[:-5];producer=json.loads(data)
                assert len(producer)==len(own[lane])and len({r['permaticker']for r in producer})==len(producer)
                producer.sort(key=lambda r:r['permaticker']);expected=sorted(own[lane],key=lambda r:r['permaticker'])
                compare(expected,producer,lane+'_JSON');enforce([census,wanted_history,own,producer],len(data)+8*1024**2)
                del producer,expected
            elif name.endswith('.parquet'):
                lane=name[:-8];table=pq.read_table(pa.BufferReader(data));producer=table.to_pylist()
                expected=sorted([expected_typed(r,lane)for r in own[lane]],key=lambda r:r['permaticker']);producer.sort(key=lambda r:r['permaticker'])
                compare(expected,producer,lane+'_TYPED');del table,producer,expected
            else:
                supplement=json.loads(data)
                # Full missing/filtered dependencies are already independently
                # checked in every fam JSON return_states/dependencies record.
                # Preserve supplemental post-delivery diagnostics separately;
                # unknown supplementary claims are not used as math answers.
                write('supplement_structure.json',{'root_type':type(supplement).__name__,'top_keys':list(supplement)if isinstance(supplement,dict)else None,'comparison_status':'FROZEN_SHA_AND_STRUCTURE_ONLY; core complete missingdependencyrecords compared independently in famJSON','not_used_as_oracle':True})
                del supplement
            del data;gc.collect()
        assert len(READS)==137 and meter.bytes['data']==B['knownCinputplusDoutputsplusDcache_bytes']
        write('differences.json',DIFFS)
        write('result.json',{'status':'PASS_SCOPED_COMPLETE_AGE_FAM_AND_SHARED_HISTORY_WAIT_CONTROLLER'if not DIFFS else'ISSUES','PID':os.getpid(),'Age':2590,'diagnostics':3,'FAM':2590,'full_monthly_rows':census.rows,'classes':len(census.seen),'retained_history_rows':cache_rows,'rank_reference':rank,'states':{k:dict(Counter(r['status']for r in v))for k,v in own.items()},'differences':len(DIFFS),'comparisons':COMPARES,'maximum_value_difference':MAXDIFF,'RSS':rss(),'active_bound':ACTIVE,'elapsed_seconds':time.monotonic()-START,'original_A_source_monthly_daily_reads':0,'Beta_math':False,'daily_pages':0,'supplement_limit':'supplementSHA/structureonly; complete semantic dependencycoverage resides in independentlycompared famJSON','root_acceptance':'PENDING'})
        log(stage='COMPLETE',differences=len(DIFFS),reads=dict(meter.bytes),RSS=rss())
except BaseException as e:
    write('failure.json',{'stage':STAGE,'PID':os.getpid(),'type':type(e).__name__,'message':str(e),'elapsed_seconds':time.monotonic()-START,'read_bytes':dict(meter.bytes),'payload_files':len(READS),'no_automatic_replay':True})
    raise
finally:
    signal.alarm(0)
    write('logical_IO_ledger.json',meter.report());write('write_buffer_hashes.json',list(WRITTEN.values()))
