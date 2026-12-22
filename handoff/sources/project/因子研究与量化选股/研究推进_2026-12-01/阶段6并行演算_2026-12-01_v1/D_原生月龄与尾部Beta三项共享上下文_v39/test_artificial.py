from pathlib import Path
import sys,os,json,time,resource,argparse
from copy import deepcopy
from fractions import Fraction as F
from decimal import Decimal,localcontext,ROUND_HALF_EVEN
sys.dont_write_bytecode=True
ROOT=Path(__file__).resolve().parent
parser=argparse.ArgumentParser();parser.add_argument('--output-dir');args=parser.parse_args()
OUT=Path(args.output_dir).resolve()if args.output_dir else ROOT
if OUT!=ROOT:OUT.mkdir(parents=True,exist_ok=False)
reads=set()
def audit(event,args):
    if event!='open'or not isinstance(args[0],(str,bytes,os.PathLike)):return
    p=Path(os.fsdecode(args[0])).resolve()
    if args[2]&(os.O_WRONLY|os.O_RDWR|os.O_CREAT):
        if not p.is_relative_to(OUT):raise RuntimeError('WRITE_OUTSIDE_ARTIFICIAL_QA_ROOT:'+str(p))
        return
    if not p.is_relative_to(ROOT.parents[3]):return
    if any(s in p.parts for s in ('runs','actualrun'))or p.suffix in ('.parquet','.csv','.gz','.npz','.zip','.tar'):
        raise RuntimeError('OLD_VALUE_OR_PAID_BODY_FORBIDDEN:'+str(p))
    reads.add(str(p))
sys.addaudithook(audit)
import component as c
from artificial_fixtures import fixture,label
checks=[];outputs=[];literals=[]
def check(name,ok):
    if not ok:raise AssertionError(name)
    checks.append(name)
def run(name,data):
    z=c.calculate(c.request('OSAP:2026.10:'+name),data)
    outputs.append(dict(case=len(outputs),source=name,rows=z['rows']))
    return z

def row(z,sid,period='202108'):return next(x for x in z['rows']if x['security_id']==sid and x['period_id']==period)
def mrow(d,sid,m):return next(r for r in d['monthly']if r['security_id']==sid and r['month']==m)
def ref(d,m):return next(r for r in d['references']if r['month']==m)
def small_output(d,ids):
    d=deepcopy(d)
    for s in d['schedules']:s['output_members']=ids[:]
    return d

def main():
    start=time.monotonic();data=fixture();ctx=c.Context(data)
    age=run('FirmAge',ctx);fam=run('FirmAgeMom',ctx);beta=run('BetaTailRisk',ctx)
    for schedule in data['schedules']:
        p=schedule['month'].replace('-','')
        for j in range(1,11):
            sid='ARTIFICIAL:'+str(j);r=row(age,sid,p);raw=mrow(data,sid,schedule['month']);observed=sum(q['security_id']==sid and c.month(q['month'])<=c.month(schedule['month'])for q in data['monthly']);expected=None if j==10 else data['synthetic_observed_prefix_before_201001'][sid]+observed
            check('native exact age '+sid+p,r['raw_value']==expected and r['value_status']==('SOURCE_NULL'if j==10 else'FINITE'))
            literals.append(dict(source='FirmAge',security_id=sid,period=p,expected=expected,actual=r['raw_value']))
        for j in [1,2]:
            sid='ARTIFICIAL:'+str(j);momentum=F(1);t=c.month(schedule['month'])
            for n in range(1,6):
                raw=next(r for r in data['monthly']if r['security_id']==sid and c.month(r['month'])==t-n)
                momentum*=1+F.from_float(raw['monthly_price_index_return_last_observed'])
            expected=momentum-1;r=row(fam,sid,p)
            check('FAM independent exact binary-input product '+sid+p,r['value_status']=='FINITE'and abs(F.from_float(r['raw_value'])-expected)<=F(1,10**12)+F(1,10**10)*abs(expected))
            literals.append(dict(source='FirmAgeMom',security_id=sid,period=p,expected=str(expected),actual=r['raw_value']))
        for j in range(3,11):check('FAM not-youngest NULL '+str(j)+p,row(fam,'ARTIFICIAL:'+str(j),p)['value_status']=='SOURCE_NULL')
        for j in [1,2]:
            r=row(beta,'ARTIFICIAL:'+str(j),p);expected=F(j,4)
            check('Beta analytical slope '+str(j)+p,r['value_status']=='FINITE'and F.from_float(r['raw_value'])==expected)
            literals.append(dict(source='BetaTailRisk',security_id=r['security_id'],period=p,expected=str(expected),actual=r['raw_value']))
    # Tail independent literal:40 full namespace candidates, lower index floor(39*.05)=1, two <=cutoff.
    d=next(x for x in beta['diagnostics']if x['security_id']=='ARTIFICIAL:1'and x['period_id']=='2021-08')['detail']
    with localcontext()as dc:
        dc.prec=110;dc.rounding=ROUND_HALF_EVEN
        log2=Decimal(2).ln()
        for p,t in d['tail_months'].items():
            i=c.month(p)-c.month('2010-01');expected=log2*Decimal(i%5+1)/2
            check('tail independent ln2 identity '+p,t['population_rows']==40 and len(t['census'])==40 and t['n']==2 and abs(Decimal(t['value'])-expected)<Decimal('1e-95'))
    literals.append(dict(source='tail',months=len(d['tail_months']),formula='ln(2)*((month_index_from_201001 mod5)+1)/2',full_candidates=40,tail_rows=2))
    reduced=small_output(data,['ARTIFICIAL:1']);a=run('FirmAgeMom',reduced);check('FAM output not rank population',row(a,'ARTIFICIAL:1')==row(fam,'ARTIFICIAL:1'))
    b=run('BetaTailRisk',reduced);check('Beta output not full-reference namespace',row(b,'ARTIFICIAL:1')==row(beta,'ARTIFICIAL:1'))
    # Independent proper count is observed source count, not elapsed issuer/IPO time or supplied cache length.
    check('age not calendar/IPO age',row(age,'ARTIFICIAL:1')['raw_value']==150 and row(age,'ARTIFICIAL:2')['raw_value']==160)
    for name,field,value in [('bool age','vendor_observed_month_count',True),('unknown origin','vendor_left_censored',False)]:
        d=small_output(data,['ARTIFICIAL:10']);mrow(d,'ARTIFICIAL:10','2021-08')[field]=value;a=run('FirmAge',d);check(name,row(a,'ARTIFICIAL:10')['value_status']=='HELD')
    d=small_output(data,['ARTIFICIAL:1']);mrow(d,'ARTIFICIAL:1','2021-08')['vendor_observed_month_count']=11;a=run('FirmAgeMom',d);check('age11 endpoint filtered before rank',row(a,'ARTIFICIAL:1')['value_status']=='SOURCE_NULL')
    d=small_output(data,['ARTIFICIAL:1']);mrow(d,'ARTIFICIAL:1','2021-06')['last_observed_closeunadj']=4.;a=run('FirmAgeMom',d);check('own lag price filter true NULL',row(a,'ARTIFICIAL:1')['value_status']=='SOURCE_NULL')
    d=small_output(data,['ARTIFICIAL:1']);d['monthly']=[r for r in d['monthly']if not(r['security_id']=='ARTIFICIAL:1'and r['month']=='2021-06')];a=run('FirmAgeMom',d);check('missing calendar lag not compressed',row(a,'ARTIFICIAL:1')['value_status']=='SOURCE_NULL')
    d=small_output(data,['ARTIFICIAL:1']);d['monthly_history_complete']['ARTIFICIAL:1']=False;a=run('FirmAgeMom',d);check('unknown history not carrierNULL',row(a,'ARTIFICIAL:1')['value_status']=='HELD')
    d=small_output(data,['ARTIFICIAL:1']);r=mrow(d,'ARTIFICIAL:1','2021-06');r['monthly_return_status']=2;r['monthly_price_index_return_last_observed']=None;a=run('FirmAgeMom',d);check('FAM derived gap never sourceNULL0',row(a,'ARTIFICIAL:1')['value_status']=='HELD')
    for key,value in [('nominal','ADJUSTED_PRICE_INDEX'),('monthly_return','TOTAL_WEALTH_RETURN')]:
        d=small_output(data,['ARTIFICIAL:1']);r=mrow(d,'ARTIFICIAL:1','2021-06'if key=='monthly_return'else'2021-08');r['units'][key]=value;a=run('FirmAgeMom',d);check('FAM wrong role '+key,row(a,'ARTIFICIAL:1')['value_status']=='HELD')
    d=small_output(data,['ARTIFICIAL:1']);mrow(d,'ARTIFICIAL:1','2021-06')['assumed_available_at']='2022-01-03T21:00:00+00:00';a=run('FirmAgeMom',d);check('future required FAM lag held',row(a,'ARTIFICIAL:1')['value_status']=='HELD')
    # Every row survives observed120 truncation before pair exclusion.49 exclusions ->71;48->72.
    for excluded in [49,48]:
        d=small_output(data,['ARTIFICIAL:1']);d['schedules']=d['schedules'][-1:]
        hist=sorted((r for r in d['monthly']if r['security_id']=='ARTIFICIAL:1'),key=lambda r:r['month'])[-120:]
        for r in hist[:excluded]:r['monthly_return_status']=2;r['monthly_price_index_return_last_observed']=None
        a=run('BetaTailRisk',d);r=row(a,'ARTIFICIAL:1');detail=a['diagnostics'][0]['detail']['beta']
        check('last120 before pairdrop '+str(excluded),detail['window_observed_rows']==120 and detail['pairs']==120-excluded and r['value_status']==('FINITE'if excluded==48 else'SOURCE_NULL'))
    d=small_output(data,['ARTIFICIAL:1']);mrow(d,'ARTIFICIAL:1','2021-06')['monthly_return_status']=99;a=run('BetaTailRisk',d);check('unknown Beta month never pairdrop',row(a,'ARTIFICIAL:1')['value_status']=='HELD')
    d=small_output(data,['ARTIFICIAL:1']);bad=next(r for r in d['daily']if r['date'].startswith('2021-06')and r['security_id']=='ARTIFICIAL:10');bad['return_status']=1;bad['price_index_return']=None;a=run('BetaTailRisk',d);td=a['diagnostics'][0]['detail']['tail_months']['2021-06'];check('known excluded daily keeps census',len(td['census'])==40 and sum(x['state']=='KNOWN_EXCLUDED'for x in td['census'])==1 and td['status'].startswith('FINITE'))
    d=small_output(data,['ARTIFICIAL:1']);bad=next(r for r in d['daily']if r['date'].startswith('2021-06'));bad['return_status']=99;a=run('BetaTailRisk',d);check('unknown daily reference HELD whole month',row(a,'ARTIFICIAL:1')['value_status']=='HELD')
    d=small_output(data,['ARTIFICIAL:1']);d['daily']=[r for r in d['daily']if not(r['date'].startswith('2021-06')and r['security_id']=='ARTIFICIAL:10')];a=run('BetaTailRisk',d);check('cannot narrow full reference to output/proxy',row(a,'ARTIFICIAL:1')['value_status']=='HELD')
    d=small_output(data,['ARTIFICIAL:1']);ref(d,'2021-06')['known_at']='2022-01-03T21:00:00+00:00';a=run('BetaTailRisk',d);check('own historical reference clock preserved',row(a,'ARTIFICIAL:1')['value_status']=='HELD')
    d=small_output(data,['ARTIFICIAL:1']);next(r for r in d['daily']if r['date'].startswith('2021-06'))['unit']='TOTAL_WEALTH_RETURN';a=run('BetaTailRisk',d);check('Beta price-index role not total wealth',row(a,'ARTIFICIAL:1')['value_status']=='HELD')
    d=small_output(data,['ARTIFICIAL:1']);d['schedules']=d['schedules'][-1:];hist=sorted((r for r in d['monthly']if r['security_id']=='ARTIFICIAL:1'),key=lambda r:r['month']);hist[0]['monthly_return_status']=99;a=run('BetaTailRisk',d);check('old nonrequired HELD outside120 irrelevant',row(a,'ARTIFICIAL:1')['value_status']=='FINITE')
    for name,change in [('duplicate month',lambda d:d['monthly'].append(deepcopy(d['monthly'][0]))),('non-artificial',lambda d:d.update(origin='REAL'))]:
        d=small_output(data,['ARTIFICIAL:1']);change(d)
        try:run('FirmAge',d)
        except ValueError:check(name,True)
        else:raise AssertionError(name)
    req=c.request('OSAP:2026.10:BetaTailRisk');req['project_version']='PROJECT_SHARADAR_FULL_STOCKS_NAMESPACE_PRICEINDEX_TAIL_BETA120ROWS_v1'
    try:c.calculate(req,data)
    except ValueError:check('wrong oldBeta version rejected',True)
    else:raise AssertionError('oldBeta version')
    d=small_output(data,['ARTIFICIAL:1']);mrow(d,'ARTIFICIAL:10','2021-06')['assumed_available_at']='2022-01-03T21:00:00+00:00';a=run('FirmAgeMom',d);check('unused older-quintile future lag does not taint young output',row(a,'ARTIFICIAL:1')['value_status']=='FINITE')
    d=small_output(data,['ARTIFICIAL:1']);d['schedules']=d['schedules'][-1:];d['monthly']=[r for r in d['monthly']if not(r['security_id']=='ARTIFICIAL:1'and r['month']=='2020-05')];a=run('BetaTailRisk',d);detail=a['diagnostics'][0]['detail']['beta'];check('Beta observed rows not120calendar filler',detail['window_observed_rows']==120 and detail['pairs']==120 and all(x['month']!='2020-05'for x in detail['window_details']) and row(a,'ARTIFICIAL:1')['value_status']=='FINITE')
    d=small_output(data,['ARTIFICIAL:1']);d['schedules']=d['schedules'][-1:]
    for r in d['daily']:
        if r['security_id']=='ARTIFICIAL:1' and r['price_index_return']<0 and r['price_index_return']!=-.5:r['price_index_return']=-.25
    a=run('BetaTailRisk',d);check('singular Beta held not zero',row(a,'ARTIFICIAL:1')['value_status']=='HELD'and 'SINGULAR'in row(a,'ARTIFICIAL:1')['reason'])
    d=small_output(data,['ARTIFICIAL:1']);r=mrow(d,'ARTIFICIAL:10','2021-08');r['vendor_observed_month_count']=11;r['nominal_price_quality_ready']=False;a=run('FirmAgeMom',d);check('known age-excluded member does not need nominal input',row(a,'ARTIFICIAL:1')['value_status']=='FINITE')
    d=small_output(data,['ARTIFICIAL:1']);d['monthly']=[r for r in d['monthly']if not(r['security_id']=='ARTIFICIAL:1'and r['month']=='2021-06')]
    for r in d['monthly']:
        if r['security_id']=='ARTIFICIAL:1'and r['month']>'2021-06':r['vendor_observed_month_count']-=1
    a=run('FirmAge',d);check('observed age gap not elapsed month age',row(a,'ARTIFICIAL:1')['raw_value']==149)
    result=dict(status='ARTIFICIAL_NATIVE3_COMPONENT_READY_WAIT_INDEPENDENT_QA',checks=len(checks),case_calls=len(outputs),saved_rows=sum(len(x['rows'])for x in outputs),literal_answers=len(literals),full_artificial_namespace=10,reference_candidate_rows=40,observed_months=140,PID=os.getpid(),actual_exit=0,seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,real_paid_oldvalue_trace_reads=0,effects=0)
    for name,obj in [('result.json',result),('checks.json',checks),('artificial_outputs.json',outputs),('independent_literals.json',literals),('read_audit.json',dict(project_reads=sorted(reads),not_OS_sandbox=True))]:
        (OUT/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2,default=str)+'\n')
    print(json.dumps(result,ensure_ascii=False))
if __name__=='__main__':main()
