"""Stream original ZIP row keys into per-security bitmaps; no SQL joins in this reconstruction."""
from collections import Counter,defaultdict
from pathlib import Path
import csv
import gzip
import io
import sys
import zipfile

from center import M,V,read,sha,check,guard,external_output_lock
from governance import WORK,RULE,PLAN,SNAP
from evidence import acquisition,save_new,commit
from session_coverage import OUT as SOURCE,CAL,DATA,context
from normalize import connect

SCRIPT=Path(__file__)
OUT=WORK/'原始交易日复核'/sha(SCRIPT)[:16]
POLICY={
'目标':'独立重建真实行日期集合和参考日候选缺口，检查跨表缺键以及季度和年度交界。',
'范围':'所有 D003、D004、D006、D014 原始行和主档首末边界，逐年分区及实际日期。',
'业务边界':'原始记录齐全性复核，不证明任何证券当日必然交易。逐日基本面缺失可能与可用输入有关。',
'输入':'原始归档、第三方参考日期、当前分区和日历诊断清单。',
'输出':'每表每年回读数，候选缺口首端、尾端和内部分类，跨表差集和最新报价错位。',
'判断规则':'Python 从 ZIP 按原始代码单独构建日期位图。独立按实际报价日期区分每日基本面双向差异。无日期资料时中止该项验收。',
'核验依据':'原始 ZIP 哈希、逐行宽度、日期唯一、主档与日期范围、已冻结逐键例外。',
'容差':'原始行、键、候选和证券日顺序完全一致。缺失、重复或意外日期均不强行移位。',
'异常分类':'实际日落在参考外、缺候选、双向差、非最新价、原件缺表以及未证原因分列。',
'修复方法':'逐个回查报价、拆分、停牌、历史身份和版本。查明原因并复验后再判断适用性。',
'修复边界':'不生成证券价格或填充基本面。不得把未观察到的记录宣称为已证错误。',
'关联影响':'Q05、Q19、Q22，受影响行情与每日统计用途须重新查证。',
'独立验收':'位图逐位验证所有缺日和双向差，以及逐个证券的实际首末日期和年度归属。空集合与跨年反例单列。',
'失败恢复':'输入变动时保留旧版，重开只读 ZIP 并重新验证。单独存放年度证据。',
'完成条件':'两条路线一致后部分登记。逐证券证据和授权完整前不允许正式使用。',
'持续维护':'快照、日历或范围变化时重建相关分区及前后相邻边界。'}

def raw(t,proof):
    p=Path(read(SNAP)[t]['path'])
    check(sha(p)==proof[t]['sha256'],'ZIP changed')
    return p

def bitmap(t,proof,index):
    keys={}
    years=Counter()
    with zipfile.ZipFile(raw(t,proof)) as z,z.open(z.namelist()[0]) as f:
        cols=f.readline().rstrip(b'\r\n').decode().split(',')
        check(cols==read(SNAP)[t]['fields'] and cols[:2]==['ticker','date'],'format')
        width=len(cols)-1
        for n,line in enumerate(f,1):
            if b'"' in line:
                row,=csv.reader([line.decode()],strict=True)
                check(len(row)==width+1,'quoted row')
                tick,day=row[0].encode(),row[1].encode()
            else:
                if line.count(b',')!=width:
                    raise ValueError('row width')
                tick,day,_=line.split(b',',2)
            if tick not in keys:
                keys[tick]=bytearray((len(index)+7)//8)
            seq=index.get(day)
            if seq is None:
                raise ValueError('non-reference date requires direct verification')
            block,bit,year=seq
            vector=keys[tick]
            if vector[block]&bit:
                raise ValueError('repeated raw key')
            vector[block]|=bit
            years[year]+=1
            if n%5000000==0:
                guard(OUT,3<<30)
        check(n==proof[t]['rows'],'source row count')
    return {k.decode():int.from_bytes(v,'little') for k,v in keys.items()},dict(years)

def limits(bits):
    check(bits>0,'empty range')
    return (bits&-bits).bit_length()-1,bits.bit_length()-1

def interval(a,b):
    return (1<<(b+1))-(1<<a)

def positions(bits):
    while bits:
        r=bits&-bits
        yield r.bit_length()-1
        bits^=r

def rows(db,paths,columns):
    db.read_parquet(list(map(str,paths)),hive_partitioning=False).create_view('v',replace=True)
    r=db.execute('select '+columns+' from v')
    while chunk:=r.fetchmany(100000):
        yield from chunk

def differences(db,years,stocks,daily,idx):
    expected={}
    for k in stocks.keys()|daily.keys():
        s,d=stocks.get(k,0),daily.get(k,0)
        if s==d:
            continue
        diff=s&~d
        if not d:
            expected[k,'NO_DAILY_SERIES']=s
        else:
            lo,hi=limits(d)
            for label,value in [('DAILY_ONLY',d&~s),('BEFORE_DAILY',diff&((1<<lo)-1)),
                        ('AFTER_DAILY',diff&~((1<<(hi+1))-1)),('INSIDE_DAILY',diff&interval(lo,hi))]:
                if value:
                    expected[k,label]=value
    counts=Counter()
    for (ticker,day,reason) in rows(db,[SOURCE/y/'两表差异.parquet' for y in years],'ticker,date,difference'):
        b=1<<idx[day]
        old=expected[ticker,reason]
        if not old&b:
            raise ValueError('unexpected cross-table exception')
        expected[ticker,reason]=old^b
        counts[reason]+=1
    check(not any(expected.values()),'missing exception keys')
    return dict(counts)

def run(register):
    guard(OUT,4<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    cfg=context()
    source=SOURCE/'日历诊断.json'
    ref=read(source)
    check(ref['rule']==sha(SOURCE/'规则.json') and read(SOURCE/'规则.json')==cfg,'day policy')
    for k,h in ref['parts'].items():
        p=SOURCE/k/'回读.json'
        check(sha(p)==h and read(p)['rule']==ref['rule'] and all(sha(p.parent/n)==v for n,v in read(p)['files'].items()),'daily evidence')
    years=sorted(set(ref['parts'])-{'latest'})
    with gzip.open(CAL,'rt') as f:
        days=[r['session_date'] for r in csv.DictReader(f)]
    check(sorted(set(days))==days,'ordered sessions')
    idx={d:i for i,d in enumerate(days)}
    index={d.encode():(i//8,1<<(i%8),d[:4]) for d,i in idx.items()}
    check(list(positions(interval(7,9)))==[7,8,9] and not list(positions(0)) and
          [days[i] for i in positions(interval(idx['1997-12-31'],idx['1998-01-02']))]==['1997-12-31','1998-01-02'],'controls')
    proof=acquisition()['tables']
    binding=save_new(OUT/'规则.json',dict(plan=sha(PLAN),version=RULE,snapshot=V,source=sha(source),program=sha(SCRIPT),
        raw={t:proof[t]['sha256'] for t in (*DATA,'tickers')},policy=POLICY))
    master={}
    with zipfile.ZipFile(raw('tickers',proof)) as z,z.open(z.namelist()[0]) as f:
        for row in csv.DictReader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''),strict=True):
            if row['table'] in DATA[:2]:
                k=(row['table'],row['ticker'])
                check(k not in master,'master uniqueness')
                master[k]=(idx[row['firstpricedate']],idx[row['lastpricedate']])
    stats={}
    groups={}
    exceptions=[]
    with connect() as db:
        for t in DATA:
            masks,byyear=bitmap(t,proof,index)
            groups[t]=masks
            if t=='metrics':
                break
            pending=set()
            ends=Counter()
            totals=Counter()
            for key,bits in masks.items():
                lo,hi=limits(bits)
                a,b=master.pop((t,key)) if t!='daily' else (lo,hi)
                check(a<=lo<=hi<=b,'span outside master')
                expected=interval(a,b)
                totals.update(actual=bits.bit_count(),possible=expected.bit_count())
                for j in positions(expected^bits):
                    label='BEFORE_FIRST' if j<lo else 'AFTER_LAST' if j>hi else 'INTERNAL'
                    if t!='daily':
                        exceptions.append([t,key,days[j],label])
                    ends[label]+=1
                    pending.add((key,days[j]))
            totals['candidate_gaps']=sum(ends.values())
            check(len(pending)==totals['candidate_gaps'] and all(ref['summary'][t][k]==v for k,v in totals.items()),'gap totals')
            for key,day in rows(db,[SOURCE/y/(t+'-候选缺日.parquet') for y in years],'ticker,date'):
                pending.remove((key,day))
            check(not pending,'gap keys')
            for year in years:
                info=read(SOURCE/year/'回读.json')['summary'][t]
                check(byyear.get(year,0)==info['actual'] and info.get('IN_RANGE',0)==info['actual'],'year count')
            stats[t]=dict(totals=dict(totals),years=byyear,gaps=dict(ends))
            print(t,dict(totals),dict(ends),flush=True)
        check(not master,'unobserved master')
        pricing={**groups['stocks'],**groups['funds']}
        metrics=groups['metrics']
        check(len(metrics)==cfg['rows']['metrics'],'metric cardinality')
        metric_status=Counter()
        for key,latest,day,label in rows(db,[SOURCE/'latest/metrics.parquet'],'ticker,last_date,metric_date,diagnosis'):
            px=pricing.pop(key,None)
            val=metrics.pop(key,None)
            lastday=days[limits(px)[1]] if px else None
            refday=days[limits(val)[1]] if val else None
            reason='NO_QUOTE' if not px else 'NO_STATISTIC' if not val else 'NOT_LAST' if lastday!=refday else 'DATE_ALIGNED'
            check((lastday,refday,reason)==(latest,day,label),'metric comparison')
            metric_status[reason]+=1
        check(not pricing and not metrics and metric_status==ref['latest']['metrics'],'metric coverage')
        delta=differences(db,years,groups['stocks'],groups['daily'],idx)
        check(delta==ref['summary']['cross'],'cross table counts')
    states={k:'PARTIAL' for k in cfg['jobs']}
    check(read(OUT/'规则.json')['program']==sha(SCRIPT) and read(OUT/'规则.json')['source']==sha(source),'version drift')
    final=OUT/'原始日期位图复核.json'
    result=dict(version=RULE,plan=sha(PLAN),snapshot=V,rule=binding,source=sha(source),states=states,
        yearly=stats,prices=sorted(exceptions),metrics=dict(metric_status),cross=delta,eligible=False,applied=0,
        limits='观察范围、同代码日期和参考日历无法替代历史资格、实际停牌证据和独立原始行情。')
    print(save_new(final,result),len(states),delta)
    if register:
        commit({k:(s,final) for k,s in states.items()})

if __name__=='__main__':
    with external_output_lock(M/'原始交易日复核.lock'):
        check(sys.argv[1:] in ([],['--register']),'command')
        run('--register' in sys.argv)
