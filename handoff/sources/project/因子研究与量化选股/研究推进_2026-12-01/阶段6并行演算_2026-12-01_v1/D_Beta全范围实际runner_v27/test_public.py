"""Whole runner stages on generated data only. No paid/cache real values opened."""
import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import date,datetime,timezone
from fractions import Fraction
import math,json,tempfile,hashlib,copy,struct
import pyarrow as pa,pyarrow.parquet as pq
from support import HERE,D26,sha,GateError,N
sys.path.insert(0,str(D26));from footer_only import inspect
from runtime import IO,Memory,Boundary,RecoveryHold,Limit
from engine import pipeline,tail_math
from entry import gate,scope_check
checks={}
def check(name,condition):checks[name]=bool(condition);assert condition,name
class PlannedStop(Exception):pass

def fixture(root):
    ds=pa.schema([('permaticker',pa.int64()),('date',pa.date32()),('price_index_return',pa.float64()),('return_status',pa.uint8()),('field_issue_mask',pa.uint16()),('assumed_available_at',pa.timestamp('ns',tz='UTC'))]);columns=ds.names;clocks={};labels=[]
    for i in range(130):
        m=f'{2000+i//12}-{i%12+1:02}';labels.append(m);nxt=2000*12+i+1;clocks[m]=datetime(nxt//12,nxt%12+1,1,21,tzinfo=timezone.utc)
    parts=[];monthly=[]
    for bucket,natives in [(0,[1,3]),(1,[2,4])]:
        rows=[]
        for native in natives:
            for i,m in enumerate(labels):
                y,mo=map(int,m.split('-'))
                for day in range(1,11):
                    rank=(native-1)*10+day-1;v=-.8 if rank==0 else(-.4 if i%2==0 else-.2)if rank==1 else .1
                    rows.append({'permaticker':native,'date':date(y,mo,day),'price_index_return':v,'return_status':0,'field_issue_mask':0,'assumed_available_at':clocks[m]})
        path=root/f'source_{bucket}.parquet';pq.write_table(pa.Table.from_pylist(rows,schema=ds),path,row_group_size=600)
        p=inspect(path,columns);p.update(bucket=bucket,columns=columns,existing_checksum='ARTIFICIAL_FIXTURE',kind='daily',fixture_expected_rows=rows);parts.append(p)
        native=bucket+1;hist=[]
        for i,m in enumerate(labels[-120:],start=10):
            x=math.log(2)/(2 if i%2==0 else 1)
            hist.append({'permaticker':native,'month':m,'monthly_price_index_return_last_observed':3*x+2,'monthly_return_status':0,'endpoint_field_issue_mask':0,'assumed_available_at':clocks[m],'v16_bucket':bucket,'v16_file_ordinal':i})
        path=root/f'monthly_{bucket}.parquet';pq.write_table(pa.Table.from_pylist(hist),path);monthly.append({'bucket':bucket,'path':str(path),'bytes':path.stat().st_size,'sha256':sha(path)})
    c=json.loads((HERE/'contract.json').read_text());c['scope']=dict(c['scope'],namespace=4,daily_rows=5200,targets=2,month=labels[-1]);c['clock']=clocks[labels[-1]].isoformat();return parts,monthly,c,clocks

def exercise(root,stop=False):
    plan,monthly,c,clocks=fixture(root);out=root/'run';out.mkdir();sourcepaths=[p['path']for p in plan];payloads=[p['path']for p in monthly];identity={'mode':'ARTIFICIAL_ONLY','scope':c['scope']};io=IO(HERE,out,sourcepaths,payloads,c['io_caps']);mem=Memory(c['memory_caps']);count=0
    def hook(stage,key):
        nonlocal count
        if stage=='after_checkpoint':
            count+=1
            if stop and count==2:raise PlannedStop('after2sourcecommits')
    with io:
        io.authorized=True;b=Boundary(out,io,identity)
        try:pipeline(plan,monthly,{1,2},clocks,out,c,io,mem,b,hook)
        except PlannedStop:check('plannedstop_clean_boundary',b.pending is None)
    sourceopens=sum(p in set(sourcepaths)for s,p,m in io.open_events)
    if stop:
        snapshot=json.loads((out/'checkpoint.json').read_text());new=IO(HERE,out,sourcepaths,payloads,c['io_caps'],snapshot['used_upper_bound']);new.authorized=True
        with new:pipeline(plan,monthly,{1,2},clocks,out,c,new,mem,Boundary(out,new,identity,True))
        sourceopens+=sum(p in set(sourcepaths)for s,p,m in new.open_events);io=new
    expected=sum(len(p['row_groups'])for p in plan);check(('resume_'if stop else'fresh_')+'RGs_source_open_once',sourceopens==expected)
    results=[]
    for p in (out/'beta_parts').glob('beta_*/details.json'):results+=json.loads(p.read_text())
    check(('resume_'if stop else'fresh_')+'full_market_not_targetpool',json.loads((out/'projection.json').read_text())['namespace']==4)
    check(('resume_'if stop else'fresh_')+'all_target_keys',{z['permaticker']for z in results}=={1,2})
    for z in results:
        check(('resume_'if stop else'fresh_')+'literal_beta3_'+str(z['permaticker']),abs(z['value']-float(Fraction(3)))<1e-10 and abs(z['intercept']-2)<1e-10)
        check(('resume_'if stop else'fresh_')+'120positions_'+str(z['permaticker']),z['window_observed_rows']==120 and z['pairs']==120)
    tails=[]
    for f in (out/'tail').glob('*/value.json'):tails.append(json.loads(f.read_text()))
    check(('resume_'if stop else'fresh_')+'inclusive_lower_full_census',len(tails)==130 and all(z['population_rows']==40 and z['valid_rows']==40 and z['n']==2 for z in tails))
    for z in tails:
        i=N.K.month_index(z['month'])-N.K.month_index('2000-01');reference=math.log(2)/(2 if i%2==0 else 1)
        assert abs(float(z['value'])-reference)<1e-14
    check(('resume_'if stop else'fresh_')+'independent_log2_reference',True)
    check(('resume_'if stop else'fresh_')+'observed_memory_fields',mem.peak_RSS>0 and mem.peak_Arrow_pool>0 and mem.max_table['active']>0 and mem.max_table['history']>0)
    # All states source masks/date/clock and locators survive in narrow7colspool.
    compared=0
    expected_rows={p['bucket']:p['fixture_expected_rows']for p in plan}
    for folder in (out/'spool').glob('daily_*'):
        if not folder.is_dir():continue
        record=json.loads((folder/'receipt.json').read_text());bucket=record['details']['bucket']
        for actual in pq.read_table(folder/'data.parquet').to_pylist():
            ordinal=actual['v16_file_ordinal'];original=expected_rows[bucket][ordinal]
            for field in plan[0]['columns']:assert actual[field]==original[field];compared+=1
            assert type(ordinal)is int and 0<=ordinal<len(expected_rows[bucket]);compared+=1
    check(('resume_'if stop else'fresh_')+'all6values_and_ordinal_exact',compared==36400)
    rec=next((out/'spool').glob('daily_*/data.parquet'));pf=pq.ParquetFile(rec);check(('resume_'if stop else'fresh_')+'spool7cols',pf.schema_arrow.names==plan[0]['columns']+['v16_file_ordinal'])
    return {'source_RG_count':expected,'source_opens':sourceopens,'IO':io.report()['used'],'memory':{'RSS':mem.peak_RSS,'Arrow_pool':mem.peak_Arrow_pool,'table_nbytes':mem.max_table},'spool_bytes':sum(p.stat().st_size for p in (out/'spool').glob('*/data.parquet')),'tail_months':130}

with tempfile.TemporaryDirectory(dir=HERE)as d:
    root=Path(d);f=root/'fresh';f.mkdir();fresh=exercise(f)
with tempfile.TemporaryDirectory(dir=HERE)as d:
    root=Path(d);f=root/'resume';f.mkdir();resumed=exercise(f,True)
with tempfile.TemporaryDirectory(dir=HERE)as d:
    root=Path(d);src=root/'src.parquet';src.write_bytes(b'abc');io=IO(HERE,root/'run',[src],[],{'source':3,'derived':3,'control':100})
    with io:
        try:src.open('rb')
        except Limit:check('beforegate_payload_block',True)
        else:raise AssertionError('payload opened')
        io.authorized=True
        for mode in ['wb','ab','r+b']:
            try:src.open(mode)
            except Limit:pass
            else:raise AssertionError('source writable')
        check('source_bytes_unchanged_after_denied_write',src.stat().st_size==3)
        with src.open('rb')as f:
            try:f.read(4)
            except Limit:check('cap_before_read_position0',f.tell()==0)
            else:raise AssertionError('sourcecap')
    b=Boundary(root,io,{'fixture':1});b.begin('uncertain')
    try:Boundary(root,io,{'fixture':1},True)
    except RecoveryHold:check('incomplete_intent_does_not_restart',True)
    else:raise AssertionError('uncertain stage replayed')
    try:Boundary(root,io,{'fixture':2},True)
    except RecoveryHold:check('resume_wrong_identity_rejected',True)
    else:raise AssertionError('identity changed')
# Actual method-only controller receipt rejection, not an actual approved allow.
control=HERE.parents[2]/'中控/新中控接手_2026-12-01/Beta质量条件原生参考域V2中控采用_v1.json'
try:gate(control,sha(control),'NO_READY')
except GateError as e:check('actual_method_receipt_no_payload_permission','METHOD_ONLY'in str(e))
else:raise AssertionError('method-only accepted')
c=json.loads((HERE/'contract.json').read_text());r={k:copy.deepcopy(c[k])for k in ['source_id','project_version','purpose','scope','io_caps','limits','clock','recipe','source_manifest','monthly_manifest']};r.update(status='CONTROLLER_AUTHORIZE_D27_BETA_V2_FULL_NAMESPACE_RUN',contract_sha256=sha(HERE/'contract.json'),monthly_input_acceptance={'fixture':1});scope_check(r,c)
for field,value in [('scope',dict(c['scope'],namespace=3)),('io_caps',dict(c['io_caps'],source=1024)),('project_version','OLD_V1'),('purpose','effects')]:
    rr=copy.deepcopy(r);rr[field]=value
    try:scope_check(rr,c)
    except GateError:check('exactgate_'+field,True)
    else:raise AssertionError(field)
clock=datetime(2021,1,4,21,tzinfo=timezone.utc);memory=Memory(c['memory_caps'])
def row(v=None,status=1):return {'permaticker':1,'price_index_return':v,'return_status':status,'field_issue_mask':0,'assumed_available_at':clock,'v16_bucket':0,'v16_file_ordinal':1}
z=tail_math([row(-.1,0)]+[row(None,i)for i in range(1,8)],clock,memory,4);check('knownexcluded_all7_counted_not_SOURCE_NULL',z['population_rows']==8 and z['valid_rows']==1 and z['held_rows']==0 and len(z['reason_counts'])==8 and all('SOURCE_NULL'not in s for s in z['reason_counts']))
z=tail_math([row(.1,99),row(-.1,0)],clock,memory,4);check('unknown_held_month_keeps_denominator',z['population_rows']==2 and z['held_rows']==1 and z['status']=='HELD_REFERENCE_MONTH')
with tempfile.TemporaryDirectory(dir=HERE)as d:
    root=Path(d);plan,monthly,cc,clocks=fixture(root);source=Path(plan[0]['path']);t=pq.read_table(source);codes=t['return_status'].to_pylist();dates=t['date'].to_pylist();i=next(i for i,v in enumerate(dates)if v.strftime('%Y-%m')=='2005-12');codes[i]=99;t=t.set_column(t.schema.get_field_index('return_status'),'return_status',pa.array(codes,type=pa.uint8()));pq.write_table(t,source,row_group_size=600)
    new=inspect(source,plan[0]['columns']);new.update(bucket=0,columns=plan[0]['columns'],existing_checksum='ARTIFICIAL_MUTATED_UNKNOWN',kind='daily');plan[0]=new;out=root/'held';out.mkdir();io=IO(HERE,out,[p['path']for p in plan],[p['path']for p in monthly],cc['io_caps']);mem=Memory(cc['memory_caps'])
    with io:
        io.authorized=True;pipeline(plan,monthly,{1,2},clocks,out,cc,io,mem,Boundary(out,io,{'fixture':'HELD_PIPELINE'}))
    z=json.loads((out/'tail/2005-12/value.json').read_text());check('wholepipeline_unknown_month_denominator_retained',z['population_rows']==40 and z['held_rows']==1 and z['status']=='HELD_REFERENCE_MONTH')
    for p in (out/'beta_parts').glob('*/details.json'):
        for r in json.loads(p.read_text()):check('wholepipeline_HELD_not_pairdrop_'+str(r['permaticker']),r['value']is None and r['status']=='HELD_REQUIRED_OBSERVED_WINDOW_INPUT'and r['window_observed_rows']==120)
result={'status':'PASS','checks':checks,'passed':sum(checks.values()),'fresh':fresh,'resumed':resumed,'real_daily_pages':0,'real_monthly_cache_body_reads':0,'real_Beta_values':0,'independent_answers':'math.log2 identities+literal FractionBeta3/intercept2; mechanisms use generated4-class130month arrays, notproof16969realrun'}
(HERE/'public_test_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':'PASS','checks':len(checks),'fresh':fresh,'resumed':resumed},default=str))
