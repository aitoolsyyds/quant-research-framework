"""Bounded202012 REAL context bridge. Only accepted cache/QA/identity/coverage/control readset."""
import os
for name in ['OPENBLAS_NUM_THREADS','OMP_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS']:os.environ[name]='2'
from pathlib import Path
from datetime import datetime,timezone
from collections import Counter
from decimal import Decimal,localcontext,ROUND_HALF_EVEN
import sys,json,hashlib,time,resource,shutil,gc,argparse,bisect
sys.dont_write_bytecode=True
import pandas as pd,numpy as np,pyarrow as pa,pyarrow.parquet as pq
from threadpoolctl import threadpool_limits,threadpool_info
pa.set_cpu_count(2);pa.set_io_thread_count(2)
from input_loader import Inputs
from real_context import RealFinancialContext,weighted_result,VERSION,SPECS,k,shared
H=Path(__file__).resolve().parent;BASE=H.parent;PROJECT=H.parents[3]
parser=argparse.ArgumentParser();parser.add_argument('--run-id',required=True);args=parser.parse_args()
plan=json.loads((H/'read_plan.json').read_text());R=H/'runs'/args.run_id
if R.exists():raise FileExistsError('PRESERVE_EXISTING_RUN_NO_AUTOREPLAY')
if shutil.disk_usage(H).free<plan['budgets']['free_disk_min']:raise ValueError('FREE_DISK2GIB')
if json.loads((H/'real_boundary_checks.json').read_text())['status']!='SYNTHETIC_REAL_TYPED_BOUNDARY_ONLY_PASS':raise ValueError('BOUNDARY_CHECKS_NOT_READY')
R.mkdir(parents=True);(R/'cohorts').mkdir();start=time.monotonic();CURRENT='START';PEAK=0;io=Counter();data=None
allowed_payload={f['path']for f in plan['readset']}|{str(H/'preflight_buffers/coverage.parquet')}
def audit(e,a):
    if e!='open'or not isinstance(a[0],(str,bytes,os.PathLike)):return
    p=Path(os.fsdecode(a[0])).resolve();w=bool(a[2]&(os.O_WRONLY|os.O_RDWR|os.O_CREAT))
    if w:
        if not p.is_relative_to(R):raise RuntimeError('WRITE_ONLY_NEW_RUN:'+str(p))
        return
    if not p.is_relative_to(PROJECT)or p.is_relative_to(PROJECT/'.venv-qlib'):return
    if p.is_relative_to(R):return
    if p.name in {'dependency_windows.json','incident_command_excerpt.txt','read_scope_incident.json','raw_values.json','target_evidence.json'}:raise RuntimeError('FORBIDDEN_OLD_ANSWERS_OR_INCIDENT')
    if p.suffix in {'.parquet','.csv','.gz','.npz','.npy','.zip','.duckdb'}and str(p)not in allowed_payload:raise RuntimeError('NOT_EXACT_ACCEPTED_READSET:'+str(p))
    if 'runs'in p.parts:raise RuntimeError('OLD_RUN_READ_FORBIDDEN:'+str(p))
    io[str(p)]+=1
sys.addaudithook(audit)
def write(name,obj):
    p=R/name;temp=p.with_suffix(p.suffix+'.tmp');body=(json.dumps(obj,ensure_ascii=False,indent=2,default=str)+'\n').encode()
    current=sum(f.stat().st_size for f in R.rglob('*')if f.is_file())-(p.stat().st_size if p.exists()else 0)
    if current+len(body)>plan['budgets']['output']:raise RuntimeError('OUTPUT64MIB_BEFORE_WRITE')
    temp.write_bytes(body);temp.replace(p)
def log(**kw):print(json.dumps(dict(at=datetime.now(timezone.utc).isoformat(),PID=os.getpid(),**kw),ensure_ascii=False),flush=True)
def enforce(**kw):
    global PEAK
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024);PEAK=max(PEAK,rss)
    if PEAK>plan['budgets']['RSS']:raise RuntimeError('RSS1GIB')
    if time.monotonic()-start>plan['budgets']['wall_target_seconds']:raise RuntimeError('WALL600S')
    if sum(p.stat().st_size for p in R.rglob('*')if p.is_file())>plan['budgets']['output']:raise RuntimeError('OUTPUT64MIB')
    if kw:log(**kw,RSS=PEAK)
def clockmax(times):
    xs=[str(x)for x in times if x is not None]
    return max(xs,key=lambda x:pd.Timestamp(x))if xs else None
def native_times(refs):return[r['clock']for r in refs if r.get('clock')]+[r['known_at']for r in refs if r.get('known_at')]
def outrow(source,sid,value,state,reason,latest,extra):
    if latest is not None and pd.Timestamp(latest)>pd.Timestamp('2021-01-04T21:00:00+00:00'):value,state,reason=None,'HELD','FUTURE_REQUIRED_CONTEXT_CLOCK'
    return dict(origin='REAL',source_id=source,project_definition_version=SPECS[source][0],original_definition_version=shared.SOURCE,context_version=VERSION,security_id=sid,period_id='202012',period_convention='YYYYMM',signal_available_at='2021-01-04T21:00:00+00:00',latest_input_available_at=latest,availability_basis='D22_NATIVE_ASSUMED_NEXT_SESSION_AND_OWN_MODEL_CLOCK',actual_available_at=None,actual_published_at=None,raw_value=value,value_kind='decimal80_text',unit_basis=SPECS[source][1],value_status=state,reason=reason,input_manifest_hash=hashlib.sha256((H/'read_plan.json').read_bytes()).hexdigest(),direction=None,**extra)

try:
    write('started.json',dict(PID=os.getpid(),command=sys.argv,run_id=args.run_id,scope='REAL_D22_NATIVE_PROJECT_ONLY',sourceIDs=list(SPECS),original_financial_or_quote_reads=0))
    log(stage='ACTUAL_REAL_CONTEXT_START_BEFORE_PAYLOAD',run_id=args.run_id)
    with threadpool_limits(limits=2),localcontext()as dc:
        dc.prec=80;dc.rounding=ROUND_HALF_EVEN
        if any(x['num_threads']>2 for x in threadpool_info()):raise ValueError('THREADS2')
        write('runtime_threads.json',dict(Arrow_cpu=pa.cpu_count(),Arrow_IO=pa.io_thread_count(),BLAS=threadpool_info(),Decimal_precision=dc.prec,rounding=str(dc.rounding)))
        CURRENT='PREPARING_ACCEPTED_CACHE'
        data=Inputs(plan,enforce).prepare();enforce(stage='ACCEPTED_REAL_INPUT_PREPARED',input_entities=len(data.index.data),target=len(data.target),payload_bytes=data.bytes)
        if len(data.target)!=2590:raise ValueError('COMPLETE_202012_TARGET2590')
        write('input_receipt.json',dict(status='PREPARED_REAL_CACHE_COHERENCE_NOT_NEW_SOURCE_QC',payload_bytes=data.bytes,reads=data.reads,schemas=data.schemas,clock_comparisons=data.clock_comparisons,unresolved=data.unresolved,parts=data.parts,quality_counts=data.quality_counts,coverage_schema=data.coverage_schema))
        write('coverage_by_native.json',data.coverage);write('qualification_accounting.json',data.pool_accounting);write('qualification_conditions.json',data.qualification_conditions)
        proof=dict(origin='REAL',input_kind='D22_1_ACCEPTED_PREPARED_ARY',fields=['revenue','revenueusd','rnd'],coverage_evidence=['D22_controller_input_acceptance','355SHA+177matchedfactsquality+50872ordinals','mandatoryidentity50872','378936presence-qualificationkeymap','accepted_D22_full_source_fact_quality3240442_528RG_each'])
        ctx=RealFinancialContext(data.index,data.snapshots,data.coverage,proof)
        ranks=[];rank_refs=[]
        for year in [2019,2018,2017,2016,2015]:
            CURRENT='RANK_'+str(year)+'12';m=year*12+11;part,error,refs,times=ctx.ranks(m)
            write('cohorts/rank_'+str(year)+'12.json',dict(period_id=str(year)+'12',asof=data.snapshots[m]['asof_at'],pool=data.snapshots[m]['pool'],error=error,rows=list(part.values()),input_references=refs,clocks=times))
            ranks.append((part,error,refs,times));rank_refs.append(dict(period=str(year)+'12',error=error,latest=clockmax(times+native_times(refs)),states=dict(Counter(x['state']for x in part.values()))))
            ctx.memo.clear();gc.collect();enforce(stage='COMMITTED_RANK_COHORT',cohort=CURRENT,error=error,rows=len(part));write('checkpoint.json',dict(last_committed=CURRENT,source_payload_complete=True,no_source_reopen=True))
        rdparts={};rdmeta={}
        for mo in range(1,13):
            label=202000+mo;CURRENT='RD_'+str(label);m=2020*12+mo-1;part,error,refs,times=ctx.rdcohort(m)
            write('cohorts/RD_'+str(label)+'.json',dict(period_id=str(label),asof=data.snapshots[m]['asof_at'],pool=data.snapshots[m]['pool'],error=error,rows=list(part.values()),input_references=refs,clocks=times))
            rdparts[m]=part;rdmeta[m]=dict(period=str(label),error=error,latest=clockmax(times+native_times(refs)),states=dict(Counter(x['state']for x in part.values())))
            ctx.memo.clear();gc.collect();enforce(stage='COMMITTED_RD_COHORT',cohort=CURRENT,error=error,annual_rows=len(part));write('checkpoint.json',dict(last_committed=CURRENT,source_payload_complete=True,no_source_reopen=True))
        CURRENT='TARGET';targetm=2020*12+11;targetctx=data.snapshots[targetm];target_clocks=[targetctx['asof_at'],targetctx['model_at'],targetctx['pool']['known_at']];features=[];target_evidence=[];sources=list(SPECS)
        days=data.sessions.session_date.astype(str).tolist();closes=pd.to_datetime(data.sessions.close_at,utc=True).tolist()
        def notice_clock(d):
            i=bisect.bisect_right(days,str(d));return closes[i].isoformat()if i<len(days)else None
        for sid in sorted(data.target,key=lambda s:int(s.split(':')[1])):
            value,state,reason,carrier,refs,exact=weighted_result(ctx,ranks,sid,targetm)
            latest=clockmax(target_clocks+native_times(refs)+[r['latest']for r in rank_refs]);features.append(outrow(sources[0],sid,value,state,reason,latest,dict(exact_rational=exact,cohort_parts=[r['period']for r in rank_refs])))
            target_evidence.append(dict(source=sources[0],security_id=sid,carrier=None if carrier is None else dict(reportperiod=carrier['reportperiod'],fiscalperiod=carrier['fiscalperiod']),control_refs=refs,reason=reason))
            (carrier,ss),refs=ctx.carrier(targetm,sid);val=None;state='HELD'if ss.startswith('HELD')else'SOURCE_NULL';reason=ss;meta={};item=None;notice_times=[]
            if ss=='VALID_CARRIER':
                base=k.month(carrier['reportperiod'])+6;meta=rdmeta.get(base,{})
                if meta.get('error'):state,reason='HELD',meta['error']
                else:
                    item=rdparts.get(base,{}).get(sid)
                    if item is None:reason='ANNUAL_ROW_NOT_USABLE_IN_ORIGINAL_MODEL_COHORT_NO_LATE_RECOHORT'
                    elif item['reportperiod']!=carrier['reportperiod']:state,reason='HELD','COHORT_REPORT_CARRIER_MISMATCH'
                    else:
                        val=item['value'];state='FINITE'if val is not None else'HELD'if item['state'].startswith('HELD')else'SOURCE_NULL';reason=item['reason']
                        used=item['current_input_cells']+[c for a in item.get('annual_inputs',[])for c in a['input_cells']]
                        notes=data.notices.loc[data.notices.permaticker.astype(str).eq(sid.split(':')[1])].to_dict('records')
                        notice=k.carried_notice_reason(used,notes,'2021-01-04T21:00:00+00:00',notice_clock)if val is not None else None
                        if notice:
                            val,state,reason=None,'HELD',notice
                            notice_times=[notice_clock(n['filing_date'])for n in notes if notice_clock(n['filing_date'])and pd.Timestamp(notice_clock(n['filing_date']))<=pd.Timestamp('2021-01-04T21:00:00+00:00')]
            latest=clockmax(target_clocks+native_times(refs)+[meta.get('latest')]+notice_times)
            features.append(outrow(sources[1],sid,val,state,reason,latest,dict(annual_cohort=meta.get('period'),exact_rational=None)))
            target_evidence.append(dict(source=sources[1],security_id=sid,carrier=None if carrier is None else dict(reportperiod=carrier['reportperiod'],fiscalperiod=carrier['fiscalperiod']),control_refs=refs,reason=reason,notice_times=notice_times))
        if len(features)!=5180 or len({(r['source_id'],r['security_id'],r['period_id'])for r in features})!=5180:raise ValueError('COMPLETE_TWO_SOURCE_KEYS')
        write('features_REAL.json',features);write('target_control_evidence.json',target_evidence)
        schema=pa.schema([('source_id',pa.string()),('security_id',pa.string()),('period_id',pa.string()),('origin',pa.string()),('raw_decimal80_text',pa.string()),('value_status',pa.string()),('reason',pa.string()),('signal_available_at',pa.string()),('latest_input_available_at',pa.string())])
        pq.write_table(pa.Table.from_pylist([dict(source_id=r['source_id'],security_id=r['security_id'],period_id=r['period_id'],origin='REAL',raw_decimal80_text=r['raw_value'],value_status=r['value_status'],reason=r['reason'],signal_available_at=r['signal_available_at'],latest_input_available_at=r['latest_input_available_at'])for r in features],schema=schema),R/'features_REAL.parquet',compression='zstd')
        write('cohort_summary.json',dict(ranks=rank_refs,RD=rdmeta));enforce(stage='COMPLETE_REAL_CONTEXT_VALUES',rows=len(features))
        # Arithmetic independent validation is a separate read-only-on-current-buffer module, no old answers.
        from independent_checks import check_current
        independent=check_current(ctx,ranks,rdparts,features,data.target);write('independent_numeric_checks.json',independent)
        write('input_read_ledger.json',dict(payload_bytes=data.bytes,readset_budget=33554432,reads=data.reads,original_financial_quote_raw_reads=0,original_cache_max_opens=1,owncoverage_buffer_reread_counted=True))
        write('open_audit.json',[dict(path=p,count=n)for p,n in io.items()]);enforce()
        write('result.json',dict(status='COMPLETE_REAL_BRIDGE_WAIT_CONTROLLER_INDEPENDENT_ACCEPTANCE',PID=os.getpid(),target_members=len(data.target),source_ids=list(SPECS),rows=len(features),counts={s:dict(Counter(r['value_status']for r in features if r['source_id']==s))for s in SPECS},payload_bytes=data.bytes,RSS_bytes=PEAK,seconds=time.monotonic()-start,original_raw_quote_financial_reads=0,old_factor_answer_reads=0,AR_true_publication_unknown=True,original_author_equivalence=False,new_effects=0,independent_summary=independent['summary']))
        write('checkpoint.json',dict(status='COMPLETE',rows=len(features),no_automatic_replay=True));log(stage='COMPLETE_WAIT_INDEPENDENT_REVIEW',elapsed=time.monotonic()-start,rows=len(features))
except BaseException as e:
    write('failure.json',dict(stage=CURRENT,error=type(e).__name__,message=str(e),PID=os.getpid(),seconds=time.monotonic()-start,payload_bytes=None if data is None else data.bytes,reads=None if data is None else data.reads,RSS_bytes=PEAK,automatic_replay=False));raise
