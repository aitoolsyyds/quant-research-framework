from pathlib import Path
import sys, os, json, time, resource, hashlib, importlib.util, argparse
from copy import deepcopy
from fractions import Fraction
from decimal import Decimal, localcontext, ROUND_HALF_EVEN
sys.dont_write_bytecode=True
ROOT=Path(__file__).resolve().parent
parser=argparse.ArgumentParser();parser.add_argument('--output-dir');args=parser.parse_args()
OUT=Path(args.output_dir).resolve() if args.output_dir else ROOT
if OUT!=ROOT:OUT.mkdir(parents=True,exist_ok=False)
# Independent public-only read audit, not an OS sandbox. Old run/output directories are forbidden.
reads=set()
def audit(event,args):
    if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
        return
    p=Path(os.fsdecode(args[0])).resolve()
    if args[2] & (os.O_WRONLY|os.O_RDWR|os.O_CREAT):
        if not p.is_relative_to(OUT):
            raise RuntimeError('WRITE_OUTSIDE_D38:'+str(p))
        return
    if not p.is_relative_to(ROOT.parents[3]):
        return
    if any(x in p.parts for x in ('runs','recovery_v1')) or p.suffix in ('.parquet','.csv','.gz','.npz','.zip','.tar'):
        raise RuntimeError('OLD_VALUE_OR_DATA_BODY_FORBIDDEN:'+str(p))
    reads.add(str(p))
sys.addaudithook(audit)
import component as c
from artificial_fixtures import fixture
checks=[];cases=[]
def check(name,ok):
    if not ok:raise AssertionError(name)
    checks.append(name)
def run(suffix,dto):
    sid='OSAP:2026.10:'+suffix
    z=c.calculate(c.request(sid),dto)
    cases.append(dict(case=len(cases),source=sid,rows=z['rows']))
    return z

def snap(d,p):return next(s for s in d['snapshots'] if s['period_id']==p)
def fact(d,p,sid,year):return next(r for r in snap(d,p)['histories'][sid]['facts'] if r['fiscalperiod']==str(year)+'-FY')
def row(z,sid,p):return next(r for r in z['rows'] if r['security_id']==sid and r['period_id']==p)
def same_semantics(a,b):return[(x['security_id'],x['period_id'],x['raw_value'],x['value_status'],x['reason'])for x in a['rows']]==[(x['security_id'],x['period_id'],x['raw_value'],x['value_status'],x['reason'])for x in b['rows']]

def main():
    started=time.monotonic();mr=fixture('MR');z=run('MeanRankRevGrowth',mr);literals=[]
    # Raw synthetic tables -> Fraction ratios -> pair-count ordinals, never producer helper as oracle.
    for schedule in mr['schedules']:
        year=int(schedule['period_id'][:4]);ranks=[]
        for lag in range(1,6):
            y=year-lag;s=snap(mr,str(y)+'12');a={}
            for sid in s['pool']['members']:
                n=fact(mr,str(y)+'12',sid,y)['cells']['revenueusd']['value'];old=fact(mr,str(y-1)+'12',sid,y-1)['cells']['revenueusd']['value'];a[sid]=Fraction(n)/Fraction(old)
            ranks.append({sid:1+sum(v>a[sid] or (v==a[sid] and int(t.split(':')[1])<int(sid.split(':')[1]))for t,v in a.items())for sid in a})
        for sid in schedule['output_members']:
            expected=sum((Fraction(w)*r[sid] for w,r in zip([5,4,3,2,1],ranks)),Fraction(0))/15
            actual=row(z,sid,schedule['period_id'])
            check('MR literal '+sid+schedule['period_id'],actual['value_status']=='FINITE'and Fraction(actual['raw_value'])-expected < Fraction(1,10**75) and abs(Decimal(actual['raw_value'])-Decimal(expected.numerator)/Decimal(expected.denominator))<Decimal('1e-25'))
            literals.append(dict(source='MR',sid=sid,period=schedule['period_id'],expected=str(expected),actual=actual['raw_value']))
    check('MR nonconstant',len({r['raw_value']for r in z['rows']})>1)
    # Output membership must never shrink the reference distribution.
    d=deepcopy(mr);d['schedules']=[dict(d['schedules'][0],output_members=['ARTIFICIAL:1'])]
    a=run('MeanRankRevGrowth',d);check('reference vs output separate',a['rows'][0]==row(z,'ARTIFICIAL:1','202012'))
    # Current revenue NULL is a valid annual carrier, not a current-rank dependency.
    d=deepcopy(mr);f=fact(d,'202012','ARTIFICIAL:1',2020);f['cells']['revenueusd'].update(state='SOURCE_NULL',value=None)
    a=run('MeanRankRevGrowth',d);check('current revenue NULL still historical ranks',row(a,'ARTIFICIAL:1','202012')['raw_value']==row(z,'ARTIFICIAL:1','202012')['raw_value'])
    # Explicit true NULL excludes only that member, unknown cannot be silently dropped from ranks.
    d=deepcopy(mr);fact(d,'201912','ARTIFICIAL:6',2019)['cells']['revenueusd'].update(state='SOURCE_NULL',value=None)
    a=run('MeanRankRevGrowth',d);check('true NULL rank member',row(a,'ARTIFICIAL:6','202012')['value_status']=='SOURCE_NULL'and row(a,'ARTIFICIAL:1','202012')['value_status']=='FINITE')
    d=deepcopy(mr);fact(d,'201912','ARTIFICIAL:6',2019)['cells']['revenueusd']['state']='UNKNOWN'
    a=run('MeanRankRevGrowth',d);check('unknown rank distribution held',all(r['value_status']=='HELD'for r in a['rows'] if r['period_id']=='202012'))
    # Future revision ignored before availability; latest now bad does not fall back to v0.
    d=deepcopy(mr);f=fact(d,'201912','ARTIFICIAL:1',2019);new=deepcopy(f);new.update(revision=1,known_at='2020-02-01T21:00:00+00:00',assumed_available_at='2020-02-01T21:00:00+00:00',locator=f['locator']+'NEW');new['cells']['revenueusd']['state']='UNKNOWN';snap(d,'201912')['histories']['ARTIFICIAL:1']['facts'].append(new)
    a=run('MeanRankRevGrowth',d);check('future revision no retrofill',same_semantics(z,a))
    new['known_at']=new['assumed_available_at']='2019-12-30T21:00:00+00:00'
    a=run('MeanRankRevGrowth',d);check('latest bad no old-good fallback',row(a,'ARTIFICIAL:1','202012')['value_status']=='HELD')
    for name,change in [('missing cohort',lambda d:d['snapshots'].remove(snap(d,'201912'))),('incomplete pool',lambda d:snap(d,'201912')['pool'].update(complete=False)),('future pool',lambda d:snap(d,'201912')['pool'].update(known_at='2022-01-01T21:00:00+00:00'))]:
        d=deepcopy(mr);change(d);a=run('MeanRankRevGrowth',d);check(name,row(a,'ARTIFICIAL:1','202012')['value_status']=='HELD')
    for name,field,key,value in [('wrong units','revenueusd','unit','USD_MILLIONS'),('double scale','revenueusd','scale_power10',6),('wrong field role','revenueusd','role','NATIVE_RD_EXPENSE'),('wrong USDcurrency','revenueusd','currency','AUD')]:
        d=deepcopy(mr);fact(d,'201912','ARTIFICIAL:1',2019)['cells'][field][key]=value;a=run('MeanRankRevGrowth',d);check(name,row(a,'ARTIFICIAL:1','202012')['value_status']=='HELD')
    d=deepcopy(mr);snap(d,'201912')['histories']['ARTIFICIAL:1']['entity_id']='ARTIFICIAL_OTHER';a=run('MeanRankRevGrowth',d);check('crossentity held',row(a,'ARTIFICIAL:1','202012')['value_status']=='HELD')
    d=deepcopy(mr);fact(d,'201912','ARTIFICIAL:1',2019)['dimension']='ARQ';a=run('MeanRankRevGrowth',d);check('ARQ not silently ARY',row(a,'ARTIFICIAL:1','202012')['value_status']=='HELD')
    rd=fixture('RD');v=run('RDAbility',rd)
    # Exact power-of-two fixture: X_i=(i+j)ln2, Y_i=b*i*ln2 => slope b for every lag with intercept.
    for p in ['202012','202112']:
        for j in [5,6]:
            r=row(v,'ARTIFICIAL:'+str(j),p);expected=Decimal(1 if j%2 else 2)
            check('RD analytical OLS '+str(j)+p,r['value_status']=='FINITE'and abs(Decimal(r['raw_value'])-expected)<=Decimal('1e-60'))
            literals.append(dict(source='RD',sid=r['security_id'],period=p,expected=str(expected),actual=r['raw_value']))
        for j in [1,2,3,4]:check('RD non-top cohort NULL '+str(j)+p,row(v,'ARTIFICIAL:'+str(j),p)['value_status']=='SOURCE_NULL')
    check('RD nonconstant finite output',len({int(Decimal(r['raw_value']).to_integral_value()) for r in v['rows'] if r['value_status']=='FINITE'})==2)
    d=deepcopy(rd);d['schedules']=[dict(d['schedules'][0],output_members=['ARTIFICIAL:6'])];a=run('RDAbility',d);check('RD full qcut before output filter',a['rows'][0]==row(v,'ARTIFICIAL:6','202012'))
    d=deepcopy(rd);h=snap(d,'202012')['histories']['ARTIFICIAL:6'];h['facts']=[r for r in h['facts']if int(r['fiscalperiod'][:4])>=2018];a=run('RDAbility',d);r=row(a,'ARTIFICIAL:6','202012');check('insufficient OLS SOURCE_NULL not gamma-drop hold',r['value_status']=='SOURCE_NULL'and r['reason']=='SOURCE_NULL_ALL_GAMMAS')
    # The sparse top member remains in tercile population; other top member stays finite.
    check('qcut pool does not prefilter finite gamma',row(a,'ARTIFICIAL:5','202012')['value_status']=='FINITE')
    d=deepcopy(rd);fact(d,'202012','ARTIFICIAL:1',2020)['cells']['rnd']['state']='UNKNOWN';a=run('RDAbility',d);check('unknown RDI cannot silently exit qcut',all(r['value_status']=='HELD'for r in a['rows']if r['period_id']=='202012'))
    d=deepcopy(rd);fact(d,'202012','ARTIFICIAL:1',2020)['cells']['rnd'].update(state='SOURCE_NULL',value=None);a=run('RDAbility',d);check('true RDI NULL still other known finite',row(a,'ARTIFICIAL:6','202012')['value_status']=='FINITE')
    d=deepcopy(rd);fact(d,'202012','ARTIFICIAL:6',2016)['cells']['rnd']['state']='NONRELIANCE';a=run('RDAbility',d);check('required bad gamma not silently dropped',row(a,'ARTIFICIAL:6','202012')['value_status']=='HELD')
    d=deepcopy(rd);d['schedules'][0]['signal_available_at']='2020-12-31T21:00:00+00:00';a=run('RDAbility',d);check('future required context held',all(r['value_status']=='HELD'for r in a['rows']if r['period_id']=='202012'))
    d=deepcopy(rd);fact(d,'202012','ARTIFICIAL:6',2020)['fiscalperiod']='2019-FY';a=run('RDAbility',d);check('duplicate FY remains held after vintage select',row(a,'ARTIFICIAL:6','202012')['value_status']=='HELD')
    for name,change in [('non-synthetic',lambda d:d.update(synthetic=False)),('wrong DTO version',lambda d:d.update(version='old')),('duplicate output',lambda d:d['schedules'][0]['output_members'].append('ARTIFICIAL:1'))]:
        d=deepcopy(rd);change(d)
        try:run('RDAbility',d)
        except ValueError:check(name,True)
        else:raise AssertionError(name)
    req=c.request('OSAP:2026.10:RDAbility');req['project_version']='UNAPPROVED_NATIVE_PROXY'
    try:c.calculate(req,rd)
    except ValueError:check('exact project version preserved',True)
    else:raise AssertionError('wrong project version')
    # Fixed Decimal context of caller must not leak into adopted public numerical profile.
    with localcontext() as dc:
        dc.prec=17;dc.rounding='ROUND_DOWN';a=run('RDAbility',rd);check('caller Decimal context restored',dc.prec==17 and dc.rounding=='ROUND_DOWN');check('fixed method independent caller ambient context',same_semantics(a,v))
    # Calendar gaps remain calendar gaps, not compressed into adjacent annual carriers.
    d=deepcopy(mr);h=snap(d,'201912')['histories']['ARTIFICIAL:1'];h['facts']=[r for r in h['facts']if r['fiscalperiod']!='2019-FY'];a=run('MeanRankRevGrowth',d);check('explicit absent annual carrier is SOURCE_NULL',row(a,'ARTIFICIAL:1','202012')['value_status']=='SOURCE_NULL')
    d=deepcopy(mr);snap(d,'201912')['histories']['ARTIFICIAL:1']['complete']=False;a=run('MeanRankRevGrowth',d);check('unproven absent history is HELD',row(a,'ARTIFICIAL:1','202012')['value_status']=='HELD')
    for value in ['0','-10']:
        d=deepcopy(mr);fact(d,'201912','ARTIFICIAL:1',2019)['cells']['revenueusd']['value']=value;a=run('MeanRankRevGrowth',d);check('nonpositive MR source NULL '+value,row(a,'ARTIFICIAL:1','202012')['value_status']=='SOURCE_NULL')
    d=deepcopy(mr)
    for sid in ['ARTIFICIAL:1','ARTIFICIAL:2']:
        old=Fraction(fact(d,'201812',sid,2018)['cells']['revenueusd']['value']);fact(d,'201912',sid,2019)['cells']['revenueusd']['value']=str(old.numerator*2//old.denominator)
    a=run('MeanRankRevGrowth',d);v0=a['diagnostics'][0]['detail']['historical_ranks'][0];v1=a['diagnostics'][1]['detail']['historical_ranks'][0];check('exact tie numeric identifier ordinal',Fraction(v0['ratio'])==Fraction(v1['ratio']) and v0['rank']<v1['rank'])
    d=deepcopy(rd)
    for f in snap(d,'202012')['histories']['ARTIFICIAL:6']['facts']:f['cells']['rnd']['value']='100000000'
    a=run('RDAbility',d);check('singular gamma HELD not NULL',row(a,'ARTIFICIAL:6','202012')['value_status']=='HELD')
    d=deepcopy(rd);h=snap(d,'202012')['histories']['ARTIFICIAL:6'];h['facts']=[r for r in h['facts']if r['fiscalperiod']!='2017-FY'];a=run('RDAbility',d);diag=next(x for x in a['diagnostics']if x['security_id']=='ARTIFICIAL:6' and x['period_id']=='202012')['detail'];check('FYgap frequency segment distinct from last8annualrows',all(g['frequency_row_positions']==[9,10,11] and g['window_row_positions']==list(range(4,12)) and g['frequency'] is None for g in diag['gammas']))
    d=deepcopy(rd);fact(d,'202012','ARTIFICIAL:1',2020)['cells']['rnd']['value']='0';a=run('RDAbility',d);check('source zero RD not missing imputation',row(a,'ARTIFICIAL:1','202012')['value_status']=='SOURCE_NULL')
    d=deepcopy(mr);r0=fact(d,'201912','ARTIFICIAL:1',2019);snap(d,'201912')['histories']['ARTIFICIAL:1']['facts'].append(deepcopy(r0));a=run('MeanRankRevGrowth',d);check('duplicate latest revision HELD',row(a,'ARTIFICIAL:1','202012')['value_status']=='HELD')
    supplied=c.Context(rd)
    both=[c.calculate(c.request(sid),supplied)for sid in c.SPECS]
    check('shared prepared context RD equals separate',same_semantics(both[1],v))
    n=len(supplied.memo);c.calculate(c.request('OSAP:2026.10:RDAbility'),supplied);check('shared memo/cohort reused without IO',len(supplied.memo)==n and len(supplied.rd_memo)==2)
    data=deepcopy(rd);owned=c.Context(data);prior=c.calculate(c.request('OSAP:2026.10:RDAbility'),owned)
    data['snapshots'].clear();prior['diagnostics'][0]['clocks'].clear()
    check('owned context/output isolation',same_semantics(c.calculate(c.request('OSAP:2026.10:RDAbility'),owned),v))
    result=dict(status='ARTIFICIAL_COMPONENT_READY_PENDING_INDEPENDENT_QA',checks=len(checks),case_calls=len(cases),rows=sum(len(x['rows'])for x in cases),literal_answers=len(literals),seconds=time.monotonic()-started,PID=os.getpid(),RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,real_paid_oldvalue_trace_reads=0,effects=0)
    for name,obj in [('result.json',result),('checks.json',checks),('artificial_outputs.json',cases),('independent_literals.json',literals),('read_audit.json',dict(project_reads=sorted(reads),not_OS_sandbox=True))]:
        (OUT/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2,default=str)+'\n')
    print(json.dumps(result,ensure_ascii=False))
if __name__=='__main__':main()
