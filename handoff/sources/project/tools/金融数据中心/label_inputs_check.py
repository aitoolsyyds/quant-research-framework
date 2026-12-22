"""Rebuild decision times, raw bar states and action memberships independently of label_inputs SQL."""
import csv,gzip,json,zipfile
from bisect import bisect_right,bisect_left
from collections import defaultdict,Counter
from datetime import datetime
from pathlib import Path
from center import M,V,read,sha,check,guard,external_output_lock
from governance import WORK,RULE,PLAN,SNAP
from normalize import connect
from evidence import acquisition,save_new
from session_replay import CAL
from key_clock_prices import unpack
from quote_check import raw_origin
from symbol_sources import archives
from label_inputs import REPORT,OUT as SOURCE,H,VERSION,POLICY as BASE
from symbol_filings import RAW
from filing_history import clean
from sec_snapshot import PACKAGE,verify
SCRIPT=Path(__file__)
OUT=WORK/'V2.2收益观察输入'/sha(SCRIPT)[:16]
PROOF=OUT/'逐键独立复核.json'
POLICY=dict(BASE,目标='用原始开盘日表、股票数值十进制重放、两个原始压缩包、历史样本及发行人原件独立验收。',
 判断规则='按真实开收盘时刻二分定位。按每日原包数值状态切片。先定位每个证券的行动，再查区间，不依赖SQL行动匹配。',
 核验依据='分开样本与扩展期间、收盘截止与开盘、分拆完成和处理日，资格与支付证据继续单列。')
def check_source():
    b=read(REPORT)
    check(sha(REPORT)=='51a4f1d7165c3afbda11461b8db6591d35c542b21fa1502e15e96105b0de7156'
      and sha(SOURCE/'输入.json')==b['binding'] and not b['eligible'],'原检查')
    cfg=read(SOURCE/'输入.json')
    check(cfg['manual']==VERSION and cfg['plan']==sha(PLAN) and cfg['version']==RULE and cfg['snapshot']==V
      and all(sha(Path(p))==h for p,h in cfg['inputs'].items()),'界限')
    files=[]
    for y,h in b['parts'].items():
        p=SOURCE/y/'输入状态.parquet';r=p.parent/'回执.json'
        check(sha(r)==h and read(r)['binding']==b['binding'] and sha(p)==read(r)['digest'],'年度')
        files.append(str(p))
    return b,cfg,files

def dates(b):
    with gzip.open(CAL,'rt') as f:cal=[r for r in csv.DictReader(f) if '2015'<=r['session_date'][:4]<='2026']
    dt=datetime.fromisoformat
    days=[r['session_date'] for r in cal]
    starts=[dt(r['open']) for r in cal]
    ends=[dt(r['close']) for r in cal]
    check(days==sorted(set(days)) and starts==sorted(set(starts)) and ends==sorted(set(ends)),'日历')
    win={}
    for j,(d,cut,en,ex) in enumerate(b['dates']):
        first=bisect_right(starts,ends[j+1])
        check(d==days[j] and dt(cut)==ends[j+1] and dt(en)==starts[first] and first==j+2,'开盘')
        check(bool(ex)==(d[:7]!=days[j+1][:7]) and (not ex or dt(ex)==starts[first+20]),'终点')
        win[d]=(first,first+20 if ex else None)
    check(len(win)==2766 and sum(bool(y) for _,y in win.values())==132,'日期覆盖')
    return days,win

def code(a):
    if 'delist' in a or a=='bankruptcyliquidation':return 1
    if a.startswith(('merger','spacmerger')) or a.startswith('acquisition') and a!='acquisitionof':return 2
    if a.startswith(('spinoff','spunoff','spacunit')):return 4
    if a.startswith(('exchange','tickerchange','namechange')) or a in ('listed','initiated'):return 8
    if a=='dividend':return 16
    if a.endswith('split'):return 32
    check(a in ('sicchangeto','sicchangefrom','relation','acquisitionof'),'未知类型')
    return 64

def inputs(db,days):
    inv=acquisition()['tables']
    receipt,files,_,_=raw_origin('stocks',inv)
    links={};track={};events=defaultdict(list);unbound=Counter()
    cols=read(SNAP)['tickers']['fields']
    for values in unpack(archives('tickers')['snapshot'],'tickers'):
        r=dict(zip(cols,values,strict=True))
        if r['table']!='stocks':continue
        k='SHARADAR:'+r['permaticker'];t=r['ticker']
        check(k not in links and t not in track and r['lastpricedate']>=r['firstpricedate'],'身份')
        links[k]=(t,r['lastpricedate']);track[t]=bytearray([1])*len(days)
    check(len(links)==21092,'主档')
    for d,a,t,n,v,peer,n2 in unpack(archives('actions')['snapshot'],'actions'):
        if not days[0]<=d<='2026-02-03':continue
        if t not in track:unbound[a]+=1
        else:events[t].append((d,code(a),a,v,peer))
    for ev in events.values():ev.sort()
    positions={d:i for i,d in enumerate(days)}
    cur=db.execute("""select ticker,date,flags from read_parquet(?,hive_partitioning=false)
       where date between '2015-01-01' and '2026-02-03'""",[[str(p) for y,p in files.items() if y>='2015']])
    count=0;unmapped=0
    while rows:=cur.fetchmany(65536):
        for ticker,d,flag in rows:
            if flag&15:raise ValueError(('原始数值异常',ticker,d))
            if ticker not in track:
                unmapped+=1
                continue
            vec=track[ticker];idx=positions[d]
            if vec[idx]!=1:raise ValueError('重复')
            vec[idx]=2 if flag&16 else 0
            count+=1
    return links,track,events,dict(source=sha(receipt),matched=count,unmapped=unmapped,actions_without_stock_master=dict(unbound))

def cross(db,files,cfg,days,win,data):
    links,track,events,meta=data
    q=db.execute
    db.read_parquet(files).create_view('k')
    for lane,month in [('fiscal',True),('price188',False)]:
        paths=[r['path'] for r in cfg['groups'][lane]]
        check(all(sha(Path(r['path']))==r['sha256'] for r in cfg['groups'][lane]),'研究键')
        q('create or replace temp table a as select security_id,observation_date d from read_parquet(?)',[paths])
        check(not q("""(select * from a except all select security_id,d from k where monthly=?)
          union all (select security_id,d from k where monthly=? except all select * from a) limit 1""",[month,month]).fetchall(),'漏键')
    stats=[Counter(),Counter()]
    cases={}
    cur=q('select * from k')
    while rows:=cur.fetchmany(50000):
        for sid,d,monthly,enter,leave,post1,post2,absent,bad,pre,flags in rows:
            i,j=win[d]
            end=j if monthly else i
            counts=stats[int(monthly)]
            counts['n']+=1
            if sid in links:
                ticker,last=links[sid];v=track[ticker]
                ev=events[ticker]
                first=bisect_left(ev,(days[i],))
                lower=bisect_left(ev,(d+'!',))
                upper=bisect_left(ev,(days[end]+'!',))
                x=y=0
                for t in ev[lower:first]:x|=t[1]
                for t in ev[first:upper]:y|=t[1]
                expected=(v[i],v[end] if monthly else None,last<days[i],last<days[end] if monthly else None,
                    v.count(1,i+1,end) if monthly else None,v.count(2,i+1,end) if monthly else None,x,y)
                if monthly and (x|y)&15:
                    cases[(sid,d)]=[list(t) for t in ev[lower:upper]]
            else:
                expected=(5,5 if monthly else None,None,None,None,None,0,0)
            if expected!=(enter,leave,post1,post2,absent,bad,pre,flags):
                raise ValueError((sid,d,monthly,expected,(enter,leave,post1,post2,absent,bad,pre,flags)))
            counts['entry_'+str(enter)]+=1
            if monthly:
                counts['exit_'+str(leave)]+=1
                counts['terminal_valid_exit']+=int(bool(flags&1) and not leave)
            if enter or leave:counts['endpoint_alert']+=1
    return stats,cases

def history(cases):
    dt=datetime.fromisoformat
    stamps={d:tuple(map(dt,[cut,en,ex])) for d,cut,en,ex in read(REPORT)['dates'] if ex}
    changes=[];seen=set();exposure=Counter()
    for name in ['development','holdout']:
        with (H/(name+'.csv')).open(encoding='utf-8-sig') as f:
            for r in csv.DictReader(f):
                key=r['security_id'],r['month_end']
                check(key not in seen and tuple(dt(r[k]) for k in ('cutoff_utc','entry_utc','exit_utc'))==stamps[key[1]],'归档')
                seen.add(key)
                old=r['outcome_reason']
                if (not old and key in cases) or (old.startswith('ECONOMIC') and key not in cases):
                    ev=cases.get(key,[])
                    exposure['missing_prior_alert' if old else 'ownership' if any(e[1]&7 for e in ev) else 'identity']+=1
                    changes.append(dict(key=list(key),original=old,current=ev))
    check(len(seen)==23200 and len(changes)==24,'历史变化')
    return changes,exposure

def alks(changes):
    sources=archives('actions')
    versions={k:[r for r in unpack(d,'actions') if r[2]=='ALKS' and r[0][:4]=='2023'] for k,d in sources.items()}
    check(versions['additional']==versions['snapshot'] and
       {tuple(x[:2]) for x in versions['base']}=={('2023-01-16','spinoff'),('2023-11-16','dividend')} and
       {tuple(x[:2]) for x in versions['snapshot']}=={('2023-11-16','spinoff'),('2023-11-16','spinoffdividend')},'源差异')
    check({x['key'][1] for x in changes if x['key'][0]=='SHARADAR:192358'}=={'2022-12-30','2023-10-31'},'两个窗口')
    receipt=verify()
    with zipfile.ZipFile(PACKAGE) as z:
        index=json.loads(z.read('CIK0001520262.json'))['filings']['recent']
    acc='0000950170-23-064005'
    j=index['accessionNumber'].index(acc)
    f=RAW/'1520262/000095017023064005/alks-20231113.htm'
    ref=read(f.with_suffix('.htm.json'))
    check(index['primaryDocument'][j]==f.name and index['form'][j]=='8-K' and
        index['filingDate'][j]=='2023-11-15' and sha(f)==ref['sha256']=='f8d7956bcef3b22c8193df47bd8e89e0842ebf0c30973694fcacc280a7185348','原件')
    t=clean(f.read_text())
    check('On November 15, 2023, Alkermes plc' in t and 'completed the previously announced separation' in t
        and 'of Mural for every ten ordinary shares' in t and 'November 6, 2023' in t,'主体与比例')
    return dict(versions=versions,archives=sources,index=receipt,filing=ref,accession=acc,completed='2023-11-15',
        record='2023-11-06',shares='1/10',market_effective=None,eligible=False,
        restriction='原1月标记与完成日不符。11月16日为新版数据日期。结算与分拆价值单独复核，不与股份对价重复计入。')

def run():
    guard(OUT,5<<30)
    b,cfg,files=check_source()
    days,win=dates(b)
    with connect() as db:
        data=inputs(db,days)
        print('原始键',data[-1],flush=True)
        stats,cases=cross(db,files,cfg,days,win,data)
        print(stats,flush=True)
    changes,exposure=history(cases)
    review=alks(changes)
    for lane,c in zip(('price188','month56'),stats):
        check(all(c[k]==b['totals'][lane][k] for k in ('n','endpoint_alert')),'总数')
    OUT.mkdir(parents=True,exist_ok=True)
    result=dict(binding=sha(REPORT),program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,policy=POLICY,
        source=data[-1],stats=[dict(c) for c in stats],affected=len(cases),archive=changes,exposure=dict(exposure),alks=review,eligible=False)
    print(save_new(PROOF,result),exposure)
    check(read(PROOF)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'收益输入.lock'):run()
