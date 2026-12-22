"""Offline, reversible replay of the extended candidate set. No release or publication."""
import re,subprocess,sys
from pathlib import Path
from collections import Counter
from center import M,V,read,sha,check,guard,external_output_lock
from evidence import save_new
from governance import PLAN,RULE,WORK
from normalize import connect
from offline_delta_restore import BASE,HISTORY,IDENTITY,RESULT,restore,restricted,HIDE
from kreisler_cells import extract
from filing_history import clean
SCRIPT=Path(__file__)
OUT=BASE/('冲突补查离线复原-'+sha(SCRIPT)[:16])
COPY=BASE/'冲突补查离线复原-8fc4fc6a1e284104/冻结输入.json'
REPLAY=OUT/'独立复原.json'
SOURCE=WORK/'冲突分层与更正补查/1c1bdba74319cfeb/分层复核.json'
PIN='39e4fb9ab2bc51f771ed68522a39b1e74743d9b1d21755f1441be7257a5f0bac'
DENY=[SOURCE.parent,WORK/'申报逐项核对',RESULT.parent]
def printed(path):
    return clean(path.read_bytes().decode('utf8','replace'))
def independent(k):
    costs={};claims={};comparatives={}
    for period,a in k['papers'].items():
        p=Path(a['path']);check(sha(p)==a['receipt']['sha256'],'KRSL 原报')
        s=printed(p);r=k['series'][period];anchor=r['anchor']
        check(anchor in s and str(int(period[:4])) in anchor,'原文')
        pair=[int(z.replace(',','')) for z in re.findall(r'\d{1,3}(?:,\d{3})+',anchor.split('Cost of goods sold ')[1])]
        check(pair==[r['cost'],r['comparative']],'期间成本')
        costs[period],comparatives[period]=pair
        if period.endswith('12-31'):claims[period]=extract(p,int(period[:4]))
    for period,claim in k['claims'].items():
        next_year=str(int(period[:4])+1)+period[4:]
        check(claims[period][0]==claims[next_year][1]==claim,'同期与重报')
    for period,value in comparatives.items():
        earlier=str(int(period[:4])-1)+period[4:]
        if earlier in costs:check(costs[earlier]==value,'上年同期 '+period)
    windows={}
    for r in k['windows']:
        ticker,dim,date,end,field=r['key'];y=int(end[:4]);m=int(end[5:7])
        check(ticker=='KRSL' and field=='cor' and not r['enabled'] and not r['eligible'],'类型')
        if dim in ('ARQ','MRQ'):
            check(m==6,'第四季')
            amount=costs[end]-costs[str(y)+'-03-31']
        elif dim in ('MRT','ART'):
            amount=costs[end]
            if m!=6:amount+=costs[str(y-(m<6))+'-06-30']-comparatives[end]
        else:raise ValueError(dim)
        check(amount==r['amount'] and int(r['vendor'])-amount==r['difference'],'窗口 '+end)
        windows[dim+'@'+end]=r['difference']
    check(len(windows)==24 and sum(bool(v) for v in windows.values())==16,'差额范围')
    return windows
def statement(c,p):
    q=Path(c['quarter']);check(sha(q)==c['quarter_hash'] and sha(p)==c['annual_hash'],'CNTM 披露')
    a=printed(p);b=printed(q)
    marker='Consolidated Balance Sheet as of September 30, 2024 (unaudited) (in thousands) As Previously Reported Adjustment As Restated'
    block=a.split(marker)[1][:900]
    check('Stockholders’ deficit (28,340)' in b and '$ 144 $ ( 28,339 ) $ 1,311 $ ( 27,028 )' in b,'原季度两种列报')
    values={}
    for name,row in [('liabilities','Total liabilities'),('equity','Stockholders’ deficit')]:
        cells=block.split(row+' $ ',1)[1].split(' $ ')[:3]
        nums=[int(re.match(r'(\( )?([\d,]+)',s)[2].replace(',',''))*(-1000 if s.startswith('(') else 1000) for s in cells]
        check(nums[0]+nums[1]==nums[2] and nums==[c['values'][z+'_'+name]['usd'] for z in ['reported','adjustment','annual']],'重述对账')
        values[name]=nums
    check(c['accepted']=='2025-08-04T15:05:34.000Z' and c['vendor_arrival'] is None and not c['eligible'],'变更时点')
    return values
def run():
    restricted()
    for f in DENY:
        try:f.stat()
        except PermissionError:continue
        raise ValueError('未隔离 '+str(f))
    guard(OUT,4<<30);check(sha(COPY)==PIN,'冻结输入')
    v=read(COPY);fields=v['fields']
    check(v['plan']==sha(PLAN) and v['version']==RULE and v['snapshot']==V and not v['eligible'] and not v['applied'],'版本')
    windows=independent(v['krsl'])
    annual,=[Path(f) for f,h in v['inputs'].items() if h==v['cntm']['annual_hash']]
    readings=statement(v['cntm'],annual)
    check(len(fields)==105 and len({(x['table'],*x['key'],x['field']) for x in fields})==105,'分母')
    for x in fields[94:]:
        ticker,dim,date,end=x['key'];col=x['field']
        if ticker=='KRSL':check(x['basis']=='PRIOR_KRSL' and int(x['new'])==v['krsl']['claims'][end][col],'当季原报')
        else:check(ticker=='CNTM' and dim in ('MRT','MRQ') and end=='2024-09-30' and x['basis']=='LATER_RESTATEMENT'
              and x['unit']=='USD' and readings[col][0]==1000*int(x['old']) and int(x['new'])==readings[col][-1] and x['accepted']==v['cntm']['accepted'],'重述适用范围')
    with connect() as db:
        parts,effects=restore(db,fields,[])
        path=HISTORY/'periods.parquet';check(sha(path)==read(IDENTITY)['tables']['periods']['restored'],'身份摘要')
        days=[]
        for name,d in v['days'].items():
            (before,eligible),=db.execute("""select symbol_hint,eligible from read_parquet(?) where security_id=? and
                valid_from<=? and (valid_to>? or valid_to is null)""",[str(path),d['security'],d['date'],d['date']]).fetchall()
            check(eligible=='NO' and d['scope']=='ONE_OBSERVATION_ONLY' and d['known_at'] is None and not d['eligible']
                and d['before']==before!=d['after'],'单日')
            days.append(dict(key=name,date=d['date'],before=before,trial=d['after'],eligible=False))
    check(len(days)==4 and sum(len(e['fields']) for e in effects)==105 and all(e['before']==e['rollback']!=e['trial'] for e in effects),'回退')
    out=dict(plan=sha(PLAN),program=sha(SCRIPT),source=PIN,version=RULE,snapshot=V,fields=len(fields),rows=len(effects),
        inputs=parts,effects=effects,days=days,windows=windows,restatement=readings,cntm_comparison=dict(source='10-K September 30 2024 balance sheet (in thousands)',original_alignment='vendor digits equal printed thousands, not proof of supplier units',reported_adjusted_restated='USD',new_value='restated USD only',original_ar_unchanged=True),applied=0,eligible=False,
        isolation='DENY_NETWORK_AND_LIVE_DATA_AND_PRIOR_REVIEWS')
    print(save_new(REPLAY,out),len(effects),len(parts),len(days),flush=True)
def launch():
    guard(OUT,4<<30)
    with external_output_lock(M/'离线重建.lock'):
        check(sha(SOURCE)==PIN and sha(RESULT)==read(SOURCE)['original'] and read(RESULT)['fields']==read(SOURCE)['fields'][:94],'前版')
        OUT.mkdir(exist_ok=True,parents=True)
        COPY.parent.mkdir(exist_ok=True,parents=True)
        check(save_new(COPY,read(SOURCE))==PIN,'复制')
        args=['/usr/bin/sandbox-exec'];profile='(version 1) (allow default) (deny network*)'
        for j,d in enumerate(HIDE+DENY):
            args+=['-D',f'D{j}={d}'];profile+=f' (deny file-read* (subpath (param "D{j}")))'
        subprocess.run(args+['-p',profile,sys.executable,'-B',str(SCRIPT),'--isolated'],check=True)
        check(read(REPLAY)['source']==sha(SOURCE) and read(REPLAY)['program']==sha(SCRIPT),'复原回读')
if __name__=='__main__':
    if sys.argv[1:]==['--isolated']:run()
    elif not sys.argv[1:]:launch()
    else:raise ValueError('参数')
