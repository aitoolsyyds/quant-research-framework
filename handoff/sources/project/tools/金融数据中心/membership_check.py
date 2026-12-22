"""Rebuild the index from raw membership changes in both directions, then validate stored intervals."""
from collections import Counter,defaultdict
from datetime import date,timedelta
import csv
import io
from pathlib import Path
import sys
import zipfile
from center import M,V,read,sha,check,guard,external_output_lock
from governance import WORK,QUEUE,PLAN,RULE,SNAP
from evidence import acquisition,save_new,commit
from normalize import connect
from membership_replay import OUT as MAIN,BASE,inputs

SCRIPT=Path(__file__)
OUT=WORK/'指数成分独立验收'/sha(SCRIPT)[:16]
POLICY={
'目标':'从原始 ZIP 重放和反向还原每次成员变化，检验首尾日期、样本完整性和影响边界。',
'范围':'每个证券、每条事件、每份季度名册、最新快照、股票主档和代码变动表。',
'业务边界':'供应商内部一致仍需要指数提供商和历史身份独立证据。精确时点未证，不能作为交易信号。',
'输入':'D013 原件、主档和 D007 对照、区间与限制表、官方公告人工抽查定位。',
'输出':'季度双向差异、错误日期对照、早期缺口、完整身份键和跨日持仓日期影响。',
'判断规则':'逐证券维护状态。加入时开始，移除时终止。反向逆操作，还原前一份名册。缺起点不回填。',
'核验依据':'Python 逐事件状态与 SQL 区间独立两路，旧日期负控制和同日、跨日对照。',
'容差':'全部明细、证券标识和区间零差异。边界不得由于缺数据而移动。',
'异常分类':'缺历史起点、主档缺口、快照越出价格期、缺时刻、日期逆序、跨日影响。',
'修复方法':'精确定位差异日期与股票，核查原始指数文件和证券连续性。回查受影响的全部日期。',
'修复边界':'绝不把代码历史提示、日历日或事后入库日期认定为当日可用凭证。',
'关联影响':'Q03、Q14、Q18、Q19、Q21、Q22，涉及历史成分的用途需单独取得资格。',
'独立验收':'每个区间、双向快照和完整原始记录回查。反例必须可检出。',
'失败恢复':'重核范围、输入、回读摘要和程序版本。失败不登记，保留前次成果。',
'完成条件':'所有复查项目符合范围后仅登记部分。缺失原始凭据、授权和时点仍限制使用。',
'持续维护':'新公告和更名事件更新后，回查事件、序列、持仓日期和快照。'}

def stream(t,proof):
    p=Path(read(SNAP)[t]['path'])
    check(sha(p)==proof[t]['sha256'],'source '+t)
    with zipfile.ZipFile(p) as z,z.open(z.namelist()[0]) as f:
        data=csv.DictReader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''),strict=True)
        for n,row in enumerate(data,1):
            yield row
        check(n==proof[t]['rows'],'volume '+t)

def test(db):
    proof=acquisition()['tables']
    dates=defaultdict(set)
    events=defaultdict(dict)
    all_dates=set()
    historical=set()
    current=set()
    ids={}
    papers={}
    for r in stream('sp500',proof):
        day,action,t=r['date'],r['action'],r['ticker']
        date.fromisoformat(day)
        all_dates.add(day)
        key=day,action,t
        check(key not in ids,'duplicate input')
        ids[key]=None
        if action in ('current','historical'):
            (current if action=='current' else historical).add(day)
            dates[day].add(t)
        else:
            check(action in ('added','removed') and t not in events[day],'action')
            events[day][t]=action
            papers[key]=r['contraticker']
    current_day,=current
    first,last=min(historical),max(historical)
    calendar={f'{y}-{md}' for y in range(1998,int(current_day[:4])+1)
             for md in ('03-31','06-30','09-30','12-31') if f'{y}-{md}'<=current_day}
    check(historical==calendar and last<current_day and max(all_dates)==current_day,'quarter anchors')
    ids={k:i for i,k in enumerate(sorted(ids),1)}
    expected=set()
    active={}
    unknown=[]
    windows={}
    since=None
    changes=0
    tests=set()
    for day in sorted(all_dates):
        if day in dates:
            for t in set(active)^dates[day]:
                tests.add((day,t,'ONLY_INTERVAL' if t in active else 'ONLY_SNAPSHOT'))
        for t,action in events[day].items():
            k=ids[day,action,t]
            changes+=1
            if action=='added':
                check(t not in active,'re-entry while present')
                active[t]=(k,day)
            elif t in active:
                start,a=active.pop(t)
                expected.add((t,start,a,k,day,'OBSERVED'))
            else:
                check(day<first,'unexplained exit after initial snapshot')
                unknown.append(k)
                expected.add((t,None,None,k,day,'UNKNOWN_START'))
        if day in dates:
            check(set(active)==dates[day],'forward mismatch')
            windows[day]=dict(previous=since,changes=changes,size=len(active))
            since=day
            changes=0
    for t,(start,a) in active.items():
        expected.add((t,start,a,None,None,'RIGHT_CENSORED'))
    result=db.sql('select ticker,first_event,start_inclusive,last_event,stop_exclusive,bounds from intervals').fetchall()
    check(len(result)==len(expected) and set(result)==expected,'all intervals')
    check(tests==set(db.sql('select * from alternate').fetchall()) and tests and
          db.sql('select count(*) from differences').fetchall()==[(0,)],'off by one controls')
    check(max(all_dates)==current_day,'tail')
    reverse=set(dates[current_day])
    for day in sorted(all_dates,reverse=True):
        if day<first:
            break
        if day in dates:
            check(reverse==dates[day],'reverse mismatch')
            windows[day]['reverse']=len(reverse)
        if day>first:
            for t,action in events[day].items():
                if action=='added':
                    reverse.remove(t)
                else:
                    check(t not in reverse,'reverse exit mismatch')
                    reverse.add(t)
    lookup={}
    for (day,a,t),other in papers.items():
        if other!='N/A':
            check((a,t,other) not in lookup,'repeated pairing')
            lookup[a,t,other]=day
    edges={}
    exposure=[]
    for (a,t,other),day in lookup.items():
        if a!='added':
            continue
        remove=lookup['removed',other,t]
        if day!=remove:
            lower,upper=sorted((day,remove))
            x,y=ids[day,'added',t],ids[remove,'removed',other]
            edges[x]=(y,lower,upper)
            edges[y]=(x,lower,upper)
            limit=(date.fromisoformat(upper)-date.fromisoformat(lower)).days
            exposure.append(dict(in_id=x,out_id=y,start=lower,end_exclusive=upper,
                affected_calendar_days=limit,overlap=day<remove,snapshots=sorted(d for d in dates if lower<=d<upper)))
    check(len(lookup)==2*sum(1 for k in lookup if k[0]=='added'),'unpaired')
    actual={i:(k,a,b) for i,k,a,b in db.sql('select id,paired_id,first_affected,stop_exclusive from dependency').fetchall()}
    check(actual==edges,'cross-day exposure')
    stock={r['ticker']:r for r in stream('tickers',proof) if r['table']=='stocks'}
    aliases=defaultdict(dict)
    relevant={k[2] for k in ids}
    for r in stream('actions',proof):
        if r['ticker'] in relevant and r['action']=='tickerchangefrom':
            t,d=r['ticker'],r['date']
            check(d not in aliases[t],'ambiguous alias')
            aliases[t][d]=r['contraticker']
    numbers=Counter()
    gap_rows=[]
    unmapped=set()
    alias_rows=0
    for i,t,action,d,perm,category,sec,first_px,last_px,hint,code,status in db.sql("""select
        id,ticker,action,date,permaticker,category,secfilings,firstpricedate,lastpricedate,
        next_alias_change,alias_hint,id_state from labels""").fetchall():
        check(ids.pop((d,action,t))==i,'locator')
        entry=stock.get(t)
        if entry is None:
            check(perm is None and status=='NO_STOCK_ID','unknown stock mapping')
            unmapped.add(t)
        else:
            values=[entry[q] for q in ('permaticker','category','secfilings','firstpricedate','lastpricedate')]
            check([perm,category,sec,first_px,last_px]==values,'master identity')
            outside=not first_px<=d<=last_px
            check(status==('OUTSIDE_PRICE_SPAN' if outside else 'CURRENT_ID_ONLY'),'date span')
            if outside and action in ('historical','current'):
                gap_rows.append(dict(row=i,day=d,first=first_px,last=last_px))
        next_day=min((day for day in aliases[t] if day>d),default=None)
        check((hint,code)==(next_day,aliases[t].get(next_day)),'prior symbol')
        alias_rows+=int(hint is not None)
        numbers[status]+=1
    check(not ids,'identity coverage')
    return dict(windows=windows,transitions=len(papers),width=len(expected),unknown=sorted(unknown),
          outside=sorted(gap_rows,key=lambda r:r['row']),alias_hints=alias_rows,by_status=dict(numbers),
          missing_stocks=sorted(unmapped),wrong_day_keys=len(tests),wrong_dates=len({k[0] for k in tests}),cross=exposure)

def run(register):
    guard(OUT,3<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db:
        cfg=inputs(db)
        p=BASE/'区间回放.json'
        evidence=read(p)
        check(read(MAIN/'规则.json')==cfg and sha(MAIN/'规则.json')==evidence['rule'],'scope')
        for k,h in evidence['files'].items():
            check(sha(BASE/k)==h,'file changed')
            db.read_parquet(str(BASE/k),hive_partitioning=False).create_view(Path(k).stem)
        binding=save_new(OUT/'规则.json',dict(versions=[RULE,V],plan=sha(PLAN),program=sha(SCRIPT),source=sha(p),policy=POLICY))
        coverage=test(db)
        check(read(OUT/'规则.json')['program']==sha(SCRIPT),'script')
        states={k:'PARTIAL' for k in cfg['tasks']}
        final=OUT/'成分独立核验.json'
        result=dict(plan=sha(PLAN),snapshot=V,version=RULE,rule=binding,source=sha(p),states=states,summary=evidence['counts'],
                 review=coverage,eligible=False,applied=0,limits='同源双向复核，外部仅抽查公告，缺少历史身份、精确时间、原件和许可证明。')
        print(save_new(final,result),len(coverage['windows']),len(coverage['cross']),len(coverage['missing_stocks']),
              len(coverage['outside']),coverage['alias_hints'],coverage['wrong_day_keys'],coverage['wrong_dates'])
    if register:
        commit({k:(s,final) for k,s in states.items()})

if __name__=='__main__':
    with external_output_lock(M/'指数成分独立验收.lock'):
        check(sys.argv[1:] in ([],['--register']),'mode')
        run('--register' in sys.argv)
