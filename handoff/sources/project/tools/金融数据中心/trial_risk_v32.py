"""Read-only 07T HLC replay for two immutable snapshots. Does not produce watch or order data."""
from collections import Counter, defaultdict
import csv, gzip, math
from datetime import datetime, timezone
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory
from center import O, guard, check, write, read, sha, M, external_output_lock
from normalize import connect
from trial_v32 import TARGET, SRC, PINS, task_check, bind, clock, record, csvfile, EVENT
from verify_trial_v32 import rows
from watch_actions_dec16 import records
from research_gp_clock import CAL

BOARDS={'long':'9d73240b6fb5547a8caf5a870eed8e36e5beaded30070da9fe7dba3cca3ed79d',
        'short':'6aeface4bfc1bab8c4ba2bd9e3f5179d862bc854a3311b4553b47360f19dd524'}
BASE={'stocks':'f5a30a16338de64b929a8ecfc358e31718eefc1d717df9988c28c1efee884a4f',
      'tickers':'0398de923d6f3f23c590157d9543f3a8d59e288bfd178d336db27c4df8239fd8'}
ASOF={'long':'2026-11-27','short':'2026-12-15'}
SEED='2018-01-02'
VERSION='PROJECT_STATE_SEED20180102_DAILY_v1'
SCRIPT=Path(__file__).resolve()

def frame(line,pins):
    p,=[p for p in TARGET.glob('*/manifest.json') if sha(p)==BOARDS[line]]
    bind(p,BOARDS[line],pins)
    doc=read(p)
    check(doc['grade']=='C' and doc['line']==line and not doc['formal'],'scope')
    for k,h in doc['files'].items():bind(p.parent/k,h,pins)
    snap=SRC/(line+'.json')
    bind(snap,PINS[line],pins)
    raw=read(snap)
    limit=clock(doc['cutoff'])
    check(not raw['meta']['outcomes_read'] and raw['meta']['received']==doc['received']
          and max(map(clock,doc['received'].values()))<=min(limit,datetime.now(timezone.utc)),'arrival')
    files={Path(k).name:Path(k) for k in raw['sources']}
    for k in ('actions.zip','tickers.zip'):
        bind(files[k],raw['sources'][str(files[k])],pins)
    pool={r['symbol']:r for r in raw['rows'] if r['decision']=='ELIGIBLE_OBSERVED'}
    check(len(pool)==len(set(r['security_id'] for r in pool.values()))==doc['pool'],'pool')
    return p.parent,doc,files,pool

def parts(table,cut,pins):
    p=O/'02_标准化数据'/table/'20261213-r1/manifest.json'
    bind(p,BASE[table],pins)
    r=read(p)
    check(clock(r['fetched'])<=cut and r['table']==table and not r['conflict_excess'],'base')
    return [bind(Path(k),v,pins) for k,v in r['files'].items()
            if table=='tickers' or any('/year='+str(y)+'/' in k for y in range(2018,2027))]

def sources(db,line,doc,files,pins,days):
    if line=='long':
        p=files['stocks.parquet']
        bind(p,doc['pins'][str(p)],pins)
        check(db.execute('select max(date) from read_parquet(?)',[str(p)]).fetchone()[0]==days[-1],'long endpoint')
        return [str(p)],[],None
    cut=clock(doc['cutoff'])
    old=parts('stocks',cut,pins)
    ids=defaultdict(list)
    for t,s in db.execute("""select ticker,permaticker from read_parquet(?) where "table"='stocks'""",
                          [parts('tickers',cut,pins)]).fetchall():
        ids[t].append('SHARADAR:'+s)
    check(doc['days']==days[-11:] and days[-12]=='2026-11-30','calendar seam')
    recent=[]
    for d in doc['days']:
        f=files[d+'.csv']
        recent.append(bind(f,doc['pins'][str(f)],pins))
        check(all(r['date']==d for r in rows(f)),'session mismatch')
    return old,recent,ids

def eligibility(db,line,doc,files,pool,prior,pins,old,recent):
    blocked=defaultdict(set)
    ids=defaultdict(list)
    for r in records(files['tickers.zip']):
        if r['table']=='stocks':ids[r['ticker']].append('SHARADAR:'+r['permaticker'])
    splits=defaultdict(dict)
    for r in records(files['actions.zip']):
        t,d,k=r['ticker'],r['date'],r['action']
        if d<SEED:continue
        if k in ('split','adrratiosplit'):
            if d>ASOF[line] or (line=='short' and d>='2026-12-01') or d in splits[t]:
                blocked[t].add('快照接缝或拆股口径待核')
            else:splits[t][d]=float(r['value'])
        if d>ASOF[line]:continue
        if k in ('tickerchangeto','tickerchangefrom','mergerto','mergerfrom','spacmerger'):
            for s in (t,r['contraticker']):blocked[s].add('代码或合并沿革待核')
        if k in ('delisted','regulatorydelisting','voluntarydelisting','bankruptcyliquidation','acquisitionby'):
            blocked[t].add('历史主体连续性待核')
    if line=='short':
        overlap=db.execute("""with o as (select ticker,date,high,low,close from read_parquet(?)
              where date between '2026-12-01' and '2026-12-11')
            select ticker,count(*),count(distinct date),count(*) filter(where o.high::double=n.high::double
              and o.low::double=n.low::double and o.close::double=n.close::double)
            from o join read_csv(?,all_varchar=true) n using(ticker,date) group by ticker""",
            [[k for k in old if '/year=2026/' in k],recent]).fetchall()
        continuity={t for t,n,u,m in overlap if n==u==9 and m>=1}
        for t in pool.keys()-continuity:blocked[t].add('两版行情缺完整重叠或无同价锚点')
        bind(EVENT,'4a88ed596b1c16f1f156605e03fe8d3a844279ced648eb12ef705e558be73bc9',pins)
        f=EVENT.parent/'截止前已收事件.parquet'
        bind(f,read(EVENT)['files'][f.name],pins)
        for t,stamp in db.execute("""select symbol,received from read_parquet(?) where slot='pending'
              and effective_day between ? and ? and event in ('Issue Suspensions','Name/Symbol Changes','Security Additions')""",
              [str(f),doc['days'][0],doc['days'][-1]]).fetchall():
            check(clock(stamp)<=clock(doc['cutoff']),'future event')
            blocked[t].add('近期证券事件待核')
    for t,r in pool.items():
        if t=='GM' or ids[t]!=[r['security_id']] or (prior is not None and prior[t]!=ids[t]) or (
           r['vendor_delisted']!='N' or r['vendor_exchange']!='NASDAQ'):
            blocked[t].add('身份或交易所待核')
        first=r['vendor_first_price_date']
        if not first or first>SEED:blocked[t].add('缺起算日行情')
    return blocked,splits

def series(db,paths,recent,tickers):
    args=[paths,SEED,'2026-11-30' if recent else ASOF['long']]
    sql="""select ticker,date,high,low,close,volume,lastupdated,closeunadj from read_parquet(?,hive_partitioning=false)
           where date between ? and ?"""
    if recent:
        sql+=" union all select ticker,date,high,low,close,volume,lastupdated,null from read_csv(?,all_varchar=true)"
        args.append(recent)
    q=db.execute("""select ticker,date,try_cast(high as double),try_cast(low as double),try_cast(close as double),
                    try_cast(volume as double),lastupdated,try_cast(closeunadj as double) from ("""+sql+
                 ") where ticker in (select unnest(?)) order by ticker,date",args+[sorted(tickers)])
    while batch:=q.fetchmany(20000):
        yield from batch

def calc(bars,days,limit,splits):
    seen=set()
    zero=0
    total=0.0
    atr=None
    for i,(_,d,h,l,c,v,stamp,raw) in enumerate(bars):
        if i>=len(days) or d!=days[i]:
            return '交易日缺失或重复',min(d,days[i]) if i<len(days) else d,None,None,None
        if not stamp or stamp>limit or (limit=='2026-12-16' and d<'2026-12-01' and stamp>'2026-12-12') or not all(x is not None and math.isfinite(x) for x in (c,v)) or c<=0 or v<0:
            return '收盘、成交量或日期异常',d,None,None,None
        zero+=int(v==0)
        if i:
            if not h or not l or not math.isfinite(h+l) or not 0<l<=c<=h:
                return '高低收异常',d,None,None,None
            if d in splits:
                seen.add(d)
                if not (raw and prevraw and math.isclose(prevraw*c/(prev*raw),splits[d],rel_tol=0.002)):
                    return '拆股调整比例待核',d,None,None,None
            tr=max(h-l,abs(h-prev),abs(l-prev))
            if i<=14:
                total+=tr
                if i==14:atr=total/14
            else:atr=(13*atr+tr)/14
        prev,prevraw=c,raw
    if len(bars)<len(days):return '交易日缺失',days[len(bars)],None,None,None
    if seen!=set(splits):return '拆股日期待核','',None,None,None
    if atr is None:return '预热不足','',None,None,None
    pct=100*atr/prev
    check(math.isfinite(pct) and pct>=0,'invalid NATR')
    return '快照复算',days[-1],pct,atr,zero

def independent(bars):
    # Directly weight the ranges back from the last session without the recurrence.
    tr=[max(b[2],a[4])-min(b[3],a[4]) for a,b in zip(bars,bars[1:])]
    n=len(tr)
    tail=[v*(13/14)**(n-j-1) for j,v in enumerate(tr) if j>=14]
    return 100*math.fsum(tail+[math.fsum(tr[:14])*(13/14)**(n-14)])/(14*bars[-1][4])

def replay(line,tmp,pins):
    folder,doc,files,pool=frame(line,pins)
    with gzip.open(CAL,'rt') as f:
        days=[r['session_date'] for r in csv.DictReader(f) if SEED<=r['session_date']<=ASOF[line]]
    check(days==sorted(set(days)) and days[0]==SEED and days[-1]==ASOF[line] and len(days)>2000,'days')
    result={}
    errors=[]
    with connect() as db:
        db.execute("set timezone='UTC'")
        old,recent,prior=sources(db,line,doc,files,pins,days)
        blocked,splits=eligibility(db,line,doc,files,pool,prior,pins,old,recent)
        pending={t for t in pool if not blocked[t]}
        print(line,len(days),len(pending),'checking',flush=True)
        for t,g in groupby(series(db,old,recent,pending),lambda x:x[0]):
            bars=list(g)
            check(t in pending and t not in result,'symbol')
            info=calc(bars,days,doc['cutoff'][:10],splits[t])
            if info[2] is not None:
                diff=abs(independent(bars)-info[2])
                check(diff<1e-8,'Wilder comparison '+t)
                errors.append(diff)
            result[t]=info
    out={}
    issues=Counter()
    for t in sorted(pool):
        r=pool[t]
        reasons=sorted(blocked[t])
        if not reasons and t not in result:reasons=['无历史行情']
        status,d,pct,atr,zeros=result.get(t,('，'.join(reasons),SEED if '缺起算日行情' in reasons else '',None,None,None))
        issues.update(reasons or [status])
        out[r['security_id']]=[t,doc['signal'],days[-1],round(pct,9) if pct is not None else None,status,d,
            atr,zeros,len(splits[t]),r['vendor_first_price_date'],SEED,VERSION]
    csvfile(tmp/(line+'.csv'),[['永久ID','代码','信号日','风险观察日','快照NATR14%','状态或缺口','核对日或首个异常日','ATR14',
             '零成交日数','历史拆股事件数','供应商首个价格日','起算日','版本']]+[[sid]+v for sid,v in out.items()])
    check(len(rows(tmp/(line+'.csv')))==doc['pool'] and issues['快照复算']==len(errors),'denominator')
    counts=dict(pool=len(out),sessions=len(days),risk_as_of=days[-1],signal=doc['signal'],cutoff=doc['cutoff'],
        received=doc['received'],replayed=len(errors),unknown=len(out)-len(errors),same_session=len(errors) if days[-1]==doc['signal'] else 0,
        max_abs_error=max(errors,default=None),reasons_nonexclusive=dict(issues))
    print(line,counts['replayed'],issues,flush=True)
    return folder,doc,out,counts

def tests():
    days=[f'2020-01-{i:02}' for i in range(1,18)]
    def run(b,s=None):return calc(b,days,days[-1],s or {})
    bars=[('a',d,101.,99.,100.,10.,d,100.) for d in days]
    check(run(bars)[2]==2 and run(bars[:14])[2] is None,'flat price, warmup')
    check(run(bars[:3]+bars[4:])[2] is None and run(bars+[bars[-1]])[2] is None,'missing and duplicate')
    for field,bad in ((2,98.),(3,101.),(4,0.),(4,float('nan')),(5,-1.),(6,'2020-02-01')):
        b=list(bars)
        r=list(b[3]); r[field]=bad;b[3]=tuple(r)
        check(run(b)[2] is None,'bad HLC or clock')
    b=bars[:]
    b[3]=('a',days[3],101.,99.,100.,0.,days[3],100.)
    check(run(b)[4]==1 and run(b)[2]==2,'zero turnover')
    b[0]=('a',days[0],None,None,100.,0.,days[0],200.)
    check(run(b,{days[1]:2})[2]==2 and run(b,{days[1]:3})[2] is None,'split basis')
    b[-1]=('a',days[-1],122.,119.,120.,10.,days[-1],120.)
    check(abs(run(b)[2]-(26+22)/14/120*100)<1e-10,'gap')

def render(tmp,frames,flags):
    from html import escape
    from show_trial_v32 import CSS
    sections=[]
    nav=['<a href="../长短线研究试排.html">原始五榜与输入</a>']
    for line,(folder,doc,out,counts) in frames.items():
        counts['boards']={}
        for key,board in doc['boards'].items():
            name=board['name']
            nav.append(f'<a href="#{key}">{name}</a>')
            top=rows(folder/(key+'-Top20.csv'))
            full=rows(folder/(key+'.csv'))
            check(top==full[:20] and len(full)==len(out) and {r['永久ID'] for r in full}==set(out),'board')
            cells=[]
            known=0
            for i,r in enumerate(full):
                t,signal,d,pct,issue,*_=out[r['永久ID']]
                check(t==r['代码'] and r['信号日']==signal and r['名次']==(str(i+1) if i<board['scored'] else ''),'join')
                if i>=len(top):continue
                flag=flags[(name,r['永久ID'])]
                check(flag['名次']==r['名次'] and flag['代码']==t,'risk key')
                known+=int(pct is not None)
                note=[issue] if pct is None else []
                if flag['补充检查']!='未触发附加提示':note.append(flag['补充检查'])
                extra=r['风险'].replace('NATR14 未核实','').strip('，、； ')
                if extra:note.append(extra)
                data=[r['名次'],t,r['证券名称'],r['百分位得分'],f'{pct:.2f}%' if pct is not None else '未知',' · '.join(note) or '—']
                cells.append('<tr>'+''.join('<td>'+escape(v)+'</td>' for v in data)+'</tr>')
            counts['boards'][key]=known
            label='11 月 27 日参考' if line=='long' else '12 月 15 日快照'
            sections.append(f"""<section id="{key}"><small>{doc['signal']} · {doc['stage']}</small>
<h2>{name}</h2><p>评分 {board['scored']:,} / {doc['pool']:,}　前 20 中可复算风险 {known} / 20</p>
<p><a href="../{folder.name}/{key}.csv">完整排名与缺口</a>　<a href="{line}.csv">逐股风险表</a></p>
<div class="scroll"><table><thead><tr><th>名次</th><th>代码</th><th>证券名称</th><th>百分位得分</th>
<th>NATR14<br>{label}</th><th>缺口与待核事项</th></tr></thead><tbody>{''.join(cells)}</tbody></table></div></section>""")
    a,b=[frames[k][-1] for k in ('long','short')]
    text=f"""<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>研究试排与波动风险</title><style>{CSS}td:last-child{{max-width:275px}}</style>
<main><header><small>NASDAQ 普通股　/　V3.2　/　07T　/　C 级诊断</small>
<h1>长短线五榜与波动风险</h1>
<p>2026 年历史快照。行情与证券资格仍待核实，缺口可能改变排名。仅供检查，未验证预测效果，不构成推荐。</p>
<p>长线 11 月 30 日收盘风险全部未知。单列 11 月 27 日参考值，可复算 {a['replayed']:,} / {a['pool']:,} 只。</p>
<p>短线 12 月 15 日行情可复算 {b['replayed']:,} / {b['pool']:,} 只。快照早于 12 月 16 日预定截止。</p>
<p>NATR14 将 14 日平滑真实波幅除以收盘价，数值越高表示近期相对波动越大。自 2018 年首个交易日起连续计算。
未知不当作零。全部名次沿用原榜，风险不参与评分。风险覆盖低于 90% 预警线。</p>
<nav>{''.join(nav)}</nav></header>{''.join(sections)}</main></html>"""
    check(text.count('<td>')==600 and len(sections)==5,'render')
    (tmp/'长短线研究试排与风险.html').write_text(text,encoding='utf8')

def main():
    with external_output_lock(M/'V3.2.lock'), TemporaryDirectory(dir=TARGET) as scratch:
        task_check()
        tests()
        pins={}
        bind(CAL,'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14',pins)
        flags=TARGET/'前20逐股风险复核.csv'
        bind(flags,'4db20168a348c8d856a1e256f9576011e47626e06df4b7a205758e351e6b4c23',pins)
        code={k:sha(SCRIPT.with_name(k)) for k in (SCRIPT.name,'show_trial_v32.py','trial_v32.py','verify_trial_v32.py',
              'watch_actions_dec16.py','normalize.py','center.py','research_gp_clock.py')}
        dest=TARGET/('波动风险-'+code[SCRIPT.name][:12])
        tmp=Path(scratch)/'replay'
        tmp.mkdir()
        frames={k:replay(k,tmp,pins) for k in BOARDS}
        render(tmp,frames,{(x['榜单'],x['证券ID']):x for x in rows(flags)})
        check(all(sha(Path(k))==v for k,v in pins.items()),'inputs changed')
        check(all(sha(SCRIPT.with_name(k))==v for k,v in code.items()),'code changed')
        summary={k:v[-1] for k,v in frames.items()}
        info=dict(grade='C',formal=False,scope='冻结试排的快照复算。行情独立来源、身份连续性和当期用途未验收。缺口可重叠。拆股倍率用事件前后原价与调整收盘比值交叉检查，容差0.2%。',
            method=VERSION,prior_branch='2014 年起算分支只适用 2015–2017，未外推。',code=code,inputs=pins,
            source_cut='短线至11月30日取D003，12月1日至15日只用试排各日数据。检查9日重叠至少一个高低收完全一致的交易日。长线止于11月27日。',
            summary=summary,files={p.name:sha(p) for p in sorted(tmp.iterdir())})
        receipt='风险核对.json'
        write(tmp/receipt,info)
        guard(TARGET)
        if not dest.exists():tmp.rename(dest)
        check(read(dest/receipt)==info and all(sha(dest/k)==v for k,v in info['files'].items()),'output drift')
        record('03',dest/receipt)
        print(dest,sha(dest/receipt),flush=True)
        for k,v in summary.items():print(k,v['boards'],v['max_abs_error'])

if __name__=='__main__':main()
