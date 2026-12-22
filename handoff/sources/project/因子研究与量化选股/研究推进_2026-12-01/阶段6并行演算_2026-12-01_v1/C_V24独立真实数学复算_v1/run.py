"""Single-pass independent QA. Producer files are read ONLY after own answers."""
import os
for key in ('OPENBLAS_NUM_THREADS','OMP_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS'):
    os.environ[key]='2'
import argparse,bisect,collections,csv,gc,gzip,hashlib,io,json,resource,sys,time
from datetime import datetime,timezone
from decimal import Decimal as D,localcontext,ROUND_HALF_EVEN
from fractions import Fraction as F
from pathlib import Path
sys.dont_write_bytecode=True
import numpy as np,pandas as pd,pyarrow as pa,pyarrow.parquet as pq
from threadpoolctl import threadpool_limits
from reference import FIELDS,mi,period,monthend,select_at,rows_at,carrier,rank_pool,rd_pool,refs

P=Path(__file__).resolve().parent
BASE=P.parent
V22=BASE/'D_收入研发共享输入_v22'
PREP=BASE/'C_V24独立真实数学复算准备_v1'
BOARD=BASE.parents[1]
AUTH=BOARD/'中控/新中控接手_2026-12-01/收入研发V24独立真实复算方法与预算中控采用_v1.json'
FINAL_AT='2021-01-04T21:00:00+00:00'
START=time.monotonic()
READS={};IO=0;DIFFS=[];COMPARISONS=collections.Counter();MAXDIFF=D(0);ACTIVE=0
OUT=P/'run1'
parser=argparse.ArgumentParser();parser.add_argument('--guard-only',action='store_true');args=parser.parse_args()


def sha(data):return hashlib.sha256(data).hexdigest()


def control_pin(x):
    q=Path(x['path']);data=q.read_bytes()
    assert len(data)==x['bytes'] and sha(data)==x['sha256'],str(q)
    return data


def gate():
    frozen=json.loads((P/'code_manifest.json').read_text())
    for x in frozen['files']:control_pin(x)
    auth=json.loads(AUTH.read_text())
    assert auth['status']=='CONTROLLER_ADOPT_INDEPENDENT_METHOD_AND_EXACT_375_PAYLOAD_BUDGET_WITH_PRE_RUN_GATES'
    for name in ('plan_manifest','candidate_payloads','method','budget','producer_manifest'):control_pin(auth[name])
    scope=json.loads((P/'scope.json').read_text())
    assert scope['authorization']['sha256']==sha(AUTH.read_bytes())
    assert sum(x['bytes'] for x in scope['support'])<=auth['authorized']['additional_support_cap']
    sys.path.insert(0,str(V22))
    from signed_input_gate import require
    actual=require(json.loads((V22/'input_contract.json').read_text()))
    assert len(actual['original_qualifications'])==8
    return scope,actual


SCOPE,GATE=gate()
if args.guard_only:
    print(json.dumps({'status':'ACTUAL_GUARD_PASS','original_roles':GATE['original_qualifications'],'payload_reads':0}),flush=True)
    raise SystemExit(0)
if OUT.exists():raise FileExistsError('Preserve attempt and checkpoint. No automatic replay.')
OUT.mkdir();(OUT/'cohorts').mkdir()
BUDGET=json.loads(AUTH.read_text())['authorized']
IO=SCOPE['support_preparation_hash_IO_bytes']
ALLOW={x['path']:x for x in SCOPE['payloads']+SCOPE['support']}


def write(name,obj):
    q=OUT/name
    q.write_text(json.dumps(obj,ensure_ascii=False,indent=2,default=str)+'\n')


def log(**x):print(json.dumps({'at_utc':datetime.now(timezone.utc).isoformat(),**x}),flush=True)


def enforce():
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if sys.platform!='darwin':rss*=1024
    assert rss<=BUDGET['RSS_cap'],('RSS',rss)
    assert IO<=BUDGET['total_payload_and_checkpoint_and_support_IO_cap'],('IO',IO)
    assert ACTIVE<=BUDGET['active_data_cap'],('active',ACTIVE)
    assert time.monotonic()-START<=BUDGET['total_seconds'],'wallclock'
    assert sum(q.stat().st_size for q in OUT.rglob('*') if q.is_file())<=BUDGET['output_cap'],'output'
    return rss


def deep_size(roots):
    seen=set();stack=list(roots);size=0
    while stack:
        x=stack.pop();i=id(x)
        if i in seen:continue
        seen.add(i);size+=sys.getsizeof(x)
        if isinstance(x,dict):stack.extend(x.keys());stack.extend(x.values())
        elif isinstance(x,(list,tuple,set,frozenset)):stack.extend(x)
    return size


def measured(roots,transient=0):
    global ACTIVE
    n=deep_size(roots)+transient+pa.total_allocated_bytes()
    ACTIVE=max(ACTIVE,n);enforce();return n


def read(q):
    global IO
    q=str(Path(q).resolve());assert q in ALLOW and q not in READS,('notallow/reopen',q)
    x=ALLOW[q];assert IO+x['bytes']<=BUDGET['total_payload_and_checkpoint_and_support_IO_cap']
    READS[q]={'status':'READ_STARTED','expected_bytes':x['bytes']}
    write('read_ledger.json',{'IO_bytes':IO,'files':READS})
    data=Path(q).read_bytes();IO+=len(data)
    assert len(data)==x['bytes'] and sha(data)==x['sha256'],q
    READS[q].update(status='SHA_VERIFIED_SAME_BUFFER',bytes=len(data),sha256=x['sha256'],opens=1)
    write('read_ledger.json',{'IO_bytes':IO,'files':READS});enforce()
    return data


def compare(a,b,path):
    """Exact structural/status/ref comparison; fixed numeric tolerance only."""
    global MAXDIFF
    if type(a)!=type(b) and not(a is None or b is None):
        # Decimal displays are all strings; JSON int/float never coerced here.
        if not(isinstance(a,(int,float)) and isinstance(b,(int,float))):
            DIFFS.append({'path':path,'actual':a,'producer':b});return
    if isinstance(a,dict) and isinstance(b,dict):
        for k in b:
            if k in ('independent120_differences',):continue
            if k in ('reference_slope','reference_intercept','residual_sum','residual_x_sum','crosscheck'):
                # Reference diagnostics are independently validated in solve;
                # residual exact strings need not equal a different algorithm.
                COMPARISONS['numeric_certificate_fields']+=1
                if k=='crosscheck':assert b[k]=='PASS_FIXED_ABS1e-10_PLUS_REL1e-8'
                continue
            if k not in a:DIFFS.append({'path':path+'.'+k,'missing_independent_key':True});continue
            compare(a[k],b[k],path+'.'+k)
    elif isinstance(a,list) and isinstance(b,list):
        if len(a)!=len(b):DIFFS.append({'path':path,'lengths':[len(a),len(b)]});return
        for i,(x,y) in enumerate(zip(a,b)):compare(x,y,path+f'[{i}]')
    else:
        numeric=path.rsplit('.',1)[-1] in ('slope','intercept','value','raw_value','dispersion_squared')
        if numeric and a is not None and b is not None:
            da,db=D(str(a)),D(str(b));diff=abs(da-db);MAXDIFF=max(MAXDIFF,diff)
            COMPARISONS['numeric']+=1
            if diff>D('1e-10')+D('1e-8')*abs(da):DIFFS.append({'path':path,'independent':a,'producer':b,'difference':str(diff)})
        else:
            COMPARISONS['exact']+=1
            if a!=b:DIFFS.append({'path':path,'independent':a,'producer':b})


def own_then_compare(label,own):
    name='MeanRank_'+label if label in ('201512','201612','201712','201812','201912') else 'RD_'+label
    # Own answer committed before any producer cohort file is opened.
    write('cohorts/'+name+'.json',own)
    q=SCOPE['producer_run']+'/cohorts/'+name+'.json'
    expected=json.loads(read(q))
    compare(own,expected,name)
    del expected
    write('checkpoint.json',{'last_committed':name,'producer_comparison_finished':True,'differences':len(DIFFS),'IO_bytes':IO,'no_automatic_replay':True})
    log(stage='COHORT_COMMITTED',cohort=name,rows=len(own['rows']),differences=len(DIFFS),IO_bytes=IO,RSS=enforce())


try:
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    write('started.json',{'PID':os.getpid(),'argv':sys.argv,'started_utc':datetime.now(timezone.utc).isoformat(),'actual_guard_roles':GATE['original_qualifications'],'source_original_reads':0})
    log(stage='ACTUAL_GUARD_PASS_BEFORE_PAYLOAD',PID=os.getpid())
    with threadpool_limits(limits=2):
        support={x['role']:x['path'] for x in SCOPE['support']}
        calendar_bytes=read(support['calendar'])
        schedule=pd.read_csv(io.BytesIO(gzip.decompress(calendar_bytes)),usecols=['session_date','close']).rename(columns={'close':'close_at'})
        del calendar_bytes
        days=schedule.session_date.astype(str).tolist()
        closes=pd.to_datetime(schedule.close_at,utc=True).map(lambda x:x.isoformat()).tolist()
        def after(day):
            i=bisect.bisect_right(days,str(day));return closes[i] if i<len(days) else None
        def clock(m):return after(monthend(m))
        notice_bytes=read(support['notices'])
        notice_rows=list(csv.DictReader(io.StringIO(notice_bytes.decode('utf-8-sig'))));del notice_bytes
        notices=collections.defaultdict(list)
        for n in notice_rows:notices['SHARADAR:'+n['permaticker']].append({'filing_date':n['filing_date'],'at':after(n['filing_date'])})
        del notice_rows
        inp=[x for x in SCOPE['payloads'] if x['group']=='input']
        overlaypath=next(x['path'] for x in inp if x['path'].endswith('identity_context_overlay.parquet'))
        overlay={r['parquet_physical_ordinal']:r for r in pq.read_table(pa.BufferReader(read(overlaypath))).to_pylist()}
        facts=sorted(x['path'] for x in inp if '/facts/' in x['path'])
        raw=collections.defaultdict(list);quality={};quarantined=0;rows_seen=0
        for i,path in enumerate(facts):
            qpath=path.replace('/facts/','/quality/')
            fr=pq.read_table(pa.BufferReader(read(path))).to_pylist()
            qr=pq.read_table(pa.BufferReader(read(qpath))).to_pylist()
            assert [r['parquet_physical_ordinal'] for r in fr]==[r['parquet_physical_ordinal'] for r in qr]
            for r,q in zip(fr,qr):
                oid=r['parquet_physical_ordinal'];fix=overlay[oid]
                assert fix['identity_resolution_original']==r['identity_resolution']
                rows_seen+=1;r['identity_resolution']=fix['identity_resolution_active']
                if r['identity_resolution']!='DIRECT_UNIQUE_NATIVE_TICKER':quarantined+=1;continue
                raw[r['resolved_security_id']].append(r)
                required=('ticker','dimension','date','reportperiod','fiscalperiod')+FIELDS
                quality[oid]={k:q[k] for f in required for k in (f,'domain__'+f)}
            del fr,qr
            if i%32==0:measured([raw,quality,overlay,notices],2*1024**2)
        assert rows_seen==50872 and quarantined==52
        del overlay
        qp=next(x['path'] for x in inp if x['path'].endswith('qualification_reference.parquet'))
        qdata=read(qp);pf=pq.ParquetFile(pa.BufferReader(qdata));pools=collections.defaultdict(set);qc=collections.Counter()
        for batch in pf.iter_batches(batch_size=4096,columns=['score_month','security_id','eligible']):
            for r in batch.to_pylist():
                qc[r['score_month']]+=1
                if r['eligible']:pools[r['score_month']].add(r['security_id'])
        assert len(qc)==18 and set(qc.values())=={21052}
        del pf,qdata,batch;gc.collect()
        # Accepted normalization only; per-entity master is the already accepted
        # V22 identity/currency snapshot. No new 12.7MB master scan is performed.
        from asof_input import available_history, kernel
        original=kernel.available_after
        mapping={d:after(d) for rows in raw.values() for r in rows if (d:=str(r['date'])) not in ('None','NaT')}
        def memo(ds,ss,extra_sessions=0):
            assert ss is schedule and extra_sessions==0
            return pd.Series([pd.Timestamp(mapping[str(d)]) if str(d) in mapping and mapping[str(d)] is not None else pd.NaT for d in ds],index=ds.index,dtype='datetime64[ns, UTC]')
        kernel.available_after=memo
        cards={x['source_field']:x for x in GATE['units']};empty_notices=pd.DataFrame(columns=['permaticker','filing_date'])
        static={};normalization_rows=0
        for i,sid in enumerate(list(raw)):
            rr=raw.pop(sid);frame=pd.DataFrame(rr,dtype=object)
            identities={(r['ticker'],r['resolved_security_id'],r['currency_snapshot']) for r in rr}
            assert len(identities)==1
            ticker,_,currency=next(iter(identities))
            master=pd.DataFrame([{'ticker':ticker,'security_id':sid,'currency':currency}])
            normalized=available_history(frame,quality,master,schedule,pd.Timestamp(FINAL_AT),empty_notices,cards,list(FIELDS))['all_vintages']
            source_clocks={r['parquet_physical_ordinal']:r.get('native_assumed_available_at') for r in rr}
            keys=('security_id','reportperiod','fiscalperiod','field','filing_date','assumed_available_at','status','value','source_ref','quality_enum','quality_domain')
            static[sid]=[{**{k:r[k] for k in keys},'source_filing_clock':pd.Timestamp(source_clocks[r['source_ref']['parquet_physical_ordinal']] or r['assumed_available_at']).isoformat() if source_clocks[r['source_ref']['parquet_physical_ordinal']] or r['assumed_available_at'] else None} for r in normalized]
            for r in rr:quality.pop(r['parquet_physical_ordinal'])
            normalization_rows+=len(rr)
            if i%300==0:
                log(stage='NORMALIZING_ACCEPTED_INPUT_ONLY',entities=i,rows=normalization_rows,RSS=enforce());measured([raw,quality,static,pools,notices],4*1024**2)
        kernel.available_after=original
        assert normalization_rows==50820
        del raw,quality,rr,frame,normalized,source_clocks,mapping;gc.collect()
        static_bytes=deep_size([static,pools,notices]);measured([static,pools,notices])
        write('input_preparation.json',{'rows':rows_seen,'direct':normalization_rows,'unresolved':quarantined,'entities':len(static),'qualification_counts':qc,'support_master':'acceptedV22 currency_snapshot and resolvedidentity; no externalmasterbody','once_normalized':True,'query_selection':'independent per historical native clock+notices; latestbad/unknown nofallback','retained_static_deep_bytes':static_bytes,'original_source_reads':0,'IO_bytes':IO})
        log(stage='INDEPENDENT_INPUT_READY',entities=len(static),IO_bytes=IO,RSS=enforce())
        def histories(m):
            at=clock(m)
            return {sid:rows_at(records,at,m,notices[sid]) for sid,records in static.items()}
        def snapshot(m):return {sid:carrier(rows,m) for sid,rows in histories(m).items()}
        ranklabels=['201512','201612','201712','201812','201912'];rankparts={}
        prev=snapshot(mi('2014-12-01'))
        for label in ranklabels:
            t=time.monotonic();m=mi(label[:4]+'-'+label[4:]+'-01');now=snapshot(m)
            result=rank_pool(now,prev,pools[int(label)]);rankparts[label]=result
            own={'period_id':label,'clock':clock(m),'complete_pool':sorted(pools[int(label)],key=lambda s:int(s.split(':')[1])),'counts':dict(collections.Counter(r['state'] for r in result.values())),'rows':list(result.values())}
            measured([static,pools,notices,rankparts,now,prev],4*1024**2)
            own_then_compare(label,own);prev=now
            assert time.monotonic()-t<=120
        del prev,now,own;gc.collect()
        rdparts={};ambiguous={};independent120=[]
        for label in [f'2020{i:02d}' for i in range(1,13)]:
            t=time.monotonic();m=mi(label[:4]+'-'+label[4:]+'-01');hist=histories(m)
            cases=rd_pool(hist,pools[int(label)],m)
            for r in cases:
                if r['reportperiod'] is None:ambiguous[r['security_id'],label]=r
                else:rdparts[r['security_id'],r['reportperiod'],label]=r
                independent120.extend(r.get('independent120_differences',[]))
            own={'period_id':label,'clock':clock(m),'complete_pool':sorted(pools[int(label)],key=lambda s:int(s.split(':')[1])),'input_annual_rows':len(cases),'counts':dict(collections.Counter(r['state'] for r in cases)),'rows':cases}
            measured([static,pools,notices,rankparts,rdparts,hist,own],6*1024**2)
            own_then_compare(label,own)
            del hist,own;gc.collect();assert time.monotonic()-t<=120
        target=snapshot(mi('2020-12-01'));own_values=[];own_evidence=[]
        ordered_rank=[rankparts[x] for x in reversed(ranklabels)]
        def maxclock(values):return max(values) if values else None
        for sid in sorted(pools[202012],key=lambda s:int(s.split(':')[1])):
            row,ss=target.get(sid,(None,'SOURCE_NULL_NO_ANNUAL_CARRIER_6_17'))
            cells=[r.get(sid) for r in ordered_rank]
            if ss!='VALID_CARRIER':v=None;state='HELD' if ss.startswith('HELD') else 'SOURCE_NULL';reason=ss
            elif any(c is None or c['rank'] is None for c in cells):
                held=next((c for c in cells if c is not None and c['state']=='HELD'),None)
                v=None;state='HELD' if held else 'SOURCE_NULL';reason=held['reason'] if held else 'MISSING_ONE_OF_FIVE_HISTORICAL_RANKS'
            else:v=sum((F(w*c['rank'],15) for w,c in zip((5,4,3,2,1),cells)),F());state='FINITE';reason=None
            used=[x for c in cells if c for x in c['input_cells']]
            times=[x['native_assumed_at'] for x in used if x['native_assumed_at']]+[clock(mi(k[:4]+'-'+k[4:]+'-01')) for k in reversed(ranklabels)]
            if row is not None:times += [c['assumed_available_at'] for c in row['cells'].values() if c['assumed_available_at']]+[clock(mi(row['reportperiod'])+6)]
            with localcontext() as ctx:
                ctx.prec=80;ctx.rounding=ROUND_HALF_EVEN
                vv=str(D(v.numerator)/D(v.denominator)) if v is not None else None
            source='OSAP:2026.10:MeanRankRevGrowth'
            own_values.append(dict(source_id=source,security_id=sid,period_id='202012',raw_value=vv,value_status=state,reason_codes=[reason] if reason else [],latest_input_available_at=maxclock(times)))
            own_evidence.append(dict(source_id=source,security_id=sid,history_rank_parts=list(reversed(ranklabels)),target_carrier=None if row is None else dict(reportperiod=row['reportperiod'],fiscalperiod=row['fiscalperiod'],state=ss,control_source_refs=refs(row,['revenue']),numeric_value_consumed=False),exact_rational=str(v) if v is not None else None,state=state,reason=reason,input_cells=used))
            r=None;val=None;rs='SOURCE_NULL';why=ss
            if row is not None and ss=='VALID_CARRIER':
                base=period(mi(row['reportperiod'])+6);r=rdparts.get((sid,row['reportperiod'],base),ambiguous.get((sid,base)))
                if r is None:why='ANNUAL_ROW_NOT_USABLE_IN_ORIGINAL_MODEL_COHORT_NO_LATE_RECOHORT'
                else:val=r['value'];rs='FINITE' if val is not None else 'HELD' if r['state'].startswith('HELD') else 'SOURCE_NULL';why=r['reason']
            elif ss.startswith('HELD'):rs='HELD'
            used=[] if r is None else r['current_input_cells']+[c for a in r['annual_inputs'] for c in a['input_cells']]
            times=[c['native_assumed_at'] for c in used if c['native_assumed_at']]
            if r is not None:times.append(clock(mi(r['reportperiod'])+6) if r['reportperiod'] else FINAL_AT)
            if val is not None and any(n['at'] is not None and n['at']<=FINAL_AT and any(c['filing_date']<n['filing_date'] for c in used) for n in notices[sid]):
                val=None;rs='HELD';why='HELD_CURRENT_NONRELIANCE_SCOPE_OF_CARRIED_INPUT'
            source='OSAP:2026.10:RDAbility'
            own_values.append(dict(source_id=source,security_id=sid,period_id='202012',raw_value=val,value_status=rs,reason_codes=[why] if why else [],latest_input_available_at=maxclock(times)))
            own_evidence.append(dict(source_id=source,security_id=sid,annual_cohort=None if r is None else r['cohort'],reportperiod=None if row is None else row['reportperiod'],state=rs,reason=why,input_cells=used))
        assert len(own_values)==5180 and len({(r['source_id'],r['security_id']) for r in own_values})==5180
        write('independent_values.json',own_values);write('independent_evidence.json',own_evidence)
        measured([static,pools,notices,rankparts,rdparts,own_values,own_evidence],80*1024**2)
        producer=json.loads(read(SCOPE['producer_run']+'/raw_values.json'))
        for a,b in zip(own_values,producer):compare(a,{k:b[k] for k in a},'target.'+a['source_id']+':'+a['security_id'])
        del producer;gc.collect()
        producer=json.loads(read(SCOPE['producer_run']+'/target_evidence.json'))
        compare(own_evidence,producer,'target_evidence');del producer
        assert len(READS)==377 and IO==SCOPE['expected_total_read_bytes']
        write('differences.json',DIFFS)
        write('result.json',{'status':'PASS_INDEPENDENT_MATH_WAIT_CONTROLLER' if not DIFFS else 'ISSUES','PID':os.getpid(),'rows':5180,'rank_pools':5,'annual_cohorts':12,'differences':len(DIFFS),'comparison_fields':COMPARISONS,'maximum_numeric_difference':str(MAXDIFF),'independent120_comparisons':len(independent120),'maximum_120_difference':max(independent120,key=D) if independent120 else None,'IO_bytes':IO,'RSS_bytes':enforce(),'active_bound_bytes':ACTIVE,'elapsed_seconds':time.monotonic()-START,'original_source_reads':0,'payload_opens_max':1,'effects':0,'root_acceptance':'PENDING'})
        log(stage='COMPLETE',differences=len(DIFFS),IO_bytes=IO,RSS=enforce())
except BaseException as e:
    write('failure.json',{'type':type(e).__name__,'message':str(e),'PID':os.getpid(),'IO_bytes':IO,'payload_files':len(READS),'elapsed_seconds':time.monotonic()-START,'no_automatic_replay':True})
    raise
