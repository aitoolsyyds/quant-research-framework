"""Isolate three filing/venue disputes in a separate, no-return sensitivity branch."""
from pathlib import Path
from tempfile import TemporaryDirectory
from fractions import Fraction
from itertools import groupby
from zipfile import ZipFile
from center import M,sha,read,check,guard,write,external_output_lock
from trial_v32 import bind,csvfile,task_check,record
from normalize import connect
from history_boards_v32 import ratio,twice,positions
from verify_outcome_scope_v321 import AUDIT,load,OUT as GRID
from show_issuer_history_v321 import BASE,H
from outcome_scope_v321 import CHANGE
from terminal_docs_v32 import RAW,verify_doc
from terminal_clauses_v32 import clean,compact
from settlement_index_check import PACKAGE,filings,verify
from sec_snapshot import RECEIPT
CODE=Path(__file__).resolve()
OUT=CHANGE.parent/('交易场所敏感性-'+sha(CODE)[:12])
REPORT=OUT/'对照.json'
DOCS=[
('AAIIQ','771729/000119312509057197/d8k.htm','fcf6a8b12b3b00247733ced02c518f0aca0c68a28a3ba450582e0e3530c914c9','8-K','intent to delist its common stock','nasdaq global market'),
('AAIIQ','771729/000119312509069328/d25.htm','4d9c9b021fafeab50c312082eb8ce1424b6297b55fd042b7b6dc4c27b00778b7','25','voluntary withdrawal','common stock, par value'),
('GXXM','1681556/000112178117000063/gex8a11917.htm','c766d764fabd7a46d27e9c86a99e086660aa79b6472496463d91f7c9c5b75238','8-A12B','name of each exchange on which each class is to be registered none none'),
('GXXM','1681556/000112178118000014/gex10k123117a.htm','0d469ec723d78b819d36e6c6f3d349d99c85674142247fe16dda7eeb3ca69890','10-K','securities registered pursuant to section 12(b) of the act: none','nasdaq global select market, under the symbol gxxm'),
('GXXM','1681556/000149315219005281/form10-k.htm','2f274fb6c396ef2f3199e56652c41612b836b243d66251e508c2e1e43972012a','10-K','otcqb market, under the symbol gxxm'),
('MENB','919134/000149315215001141/form10-k.htm','fcf866dca7be057ff1c933a69b13eb7e5d8498c31623203f10303da6718e57fd','10-K','otcqb tier of the otc markets under the symbol “menb”'),
('MENB','919134/000149315216008925/form10-k.htm','140a7ef9de214f26a8a27ba710724645db8616638a7520a6c45e1a6cca2e198c','10-K','otcqb tier of the otc markets under the symbol “menb”')]
def sources(db,td):
    pins={}
    bind(AUDIT,'a11d331d8b0354ec08fcb805d7371c1efab42fad7eabb4c6f6ff1a7bc6dcf675',pins)
    rows=read(AUDIT)['zero_keys']
    check(len(rows)==79 and rows[2][3]>rows[3][3],'priority')
    cases={t:('SHARADAR:'+str(i),c) for i,t,c,*_ in rows[:3]}
    check(set(cases)=={x[0] for x in DOCS},'issuers')
    check(verify()=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0','SEC source')
    pins[str(RECEIPT)]=sha(RECEIPT)
    evidence=['主档代码 永久ID CIK 表格 申报编号 申报日 SEC受理UTC 取件UTC 归档原件 原件SHA256'.split()]
    with ZipFile(PACKAGE) as z:
        for s,rel,h,form,*terms in DOCS:
            sid,cik=cases[s]
            folder,acc,name=rel.split('/')
            f=RAW/rel
            bind(f,h,pins)
            info=verify_doc(rel)
            bind(f.with_suffix('.htm.json'),info['receipt'],pins)
            [r]=[v for v in filings(z,cik,form) if v[0].replace('-','')==acc]
            text=compact(clean(f.read_text(errors='replace'))).lower()
            check(int(folder)==int(cik) and r[1]==form and r[6]==name and all(t in text for t in terms),s)
            evidence.append([s,sid,cik,form,r[0],r[3],r[5],info['at'],'https://www.sec.gov/Archives/edgar/data/'+rel,h])
    csvfile(td/'原件核对.csv',evidence)
    load(db,pins)
    db.execute('create temp table subjects(sid varchar primary key, symbol varchar)')
    db.executemany('insert into subjects values (?,?)',[(i,s) for s,(i,_) in cases.items()])
    db.read_parquet(str(GRID/'逐股例外.parquet')).create_view('exceptions')
    bind(H,'193f80f99501dcde259926dbedd02b40c99823c69443327222814954c06fdab8',pins)
    src=[]
    for y in range(2015,2022):
        p=BASE/str(y)/'核对.json'
        bind(p,read(H)['parts'][str(y)],pins)
        n='每日诊断.parquet'
        src.append(bind(p.parent/n,read(p)['files'][n],pins))
    db.read_parquet(src).create_view('input0')
    return pins
def measure(db,td):
    q=db.execute
    check(q("""select count(m_rank),count(eq_rank),count(g_rank),countif(g_rank<=20) from annual join subjects using(sid)""").fetchall()==[(0,0,35,0)],'long intersection')
    q("""create temp table ranked0 as select 'short' lane,b.d,b.sid,b.ticker_hint,b.up_rank a,b.down_rank b0,
      x.x,x.y,null::varchar frac from final_daily b join input0 x using(d,sid,ticker_hint)
      where b.d in (select d from final_daily join subjects using(sid) where up_rank is not null)
      union all select 'long',d,sid,ticker_hint,g_rank,null,null,null,exact_gp from annual
      where d in (select d from annual join subjects using(sid) where g_rank is not null)""")
    counts=q("""select lane,count(*),count(distinct(d,sid)),count(distinct d),count(a),countif(symbol is not null and a is not null),
      countif(symbol is not null and a<=20),countif(symbol is not null and b0<=20)
      from ranked0 left join subjects using(sid) group by all order by 1""").fetchall()
    check(counts==[('long',83278,83278,35,22289,35,0,0),('short',831035,831035,347,570920,363,65,98)],'denominators')
    q('create temp table corrected(lane varchar,d varchar,sid varchar,h int,l int,p double,r double,n int)')
    for lane in ['long','short']:
        values=q("""select d,sid,a,b0,x,y,frac,symbol from ranked0 left join subjects using(sid)
                    where lane=? and a is not null order by d,sid""",[lane]).fetchall()
        out=[]
        def flush():
            if out:q('insert into corrected select '+','.join('unnest(?::'+t+'[])' for t in ['varchar']*3+['int','int','double','double','int']),[list(c) for c in zip(*out)])
            out.clear()
        for d,g in groupby(values,lambda r:r[0]):
            items=list(g)
            raw={s:(ratio(x,y) if lane=='short' else Fraction(v)) for _,s,a,b,x,y,v,t in items}
            orig=positions(raw)
            low=positions({s:-z for s,z in raw.items()}) if lane=='short' else {}
            check(all((orig[s],low.get(s))==(a,b) for _,s,a,b,*_ in items),'prior rank '+d)
            scores=twice({s:raw[s] for _,s,*_,t in items if not t})
            n=len(scores)
            hi=positions(scores)
            lo=positions({s:-z for s,z in scores.items()}) if lane=='short' else {}
            for s,v in scores.items():out.append((lane,d,s,hi[s],lo.get(s),50*v/n,50*(2*n+2-v)/n if lo else None,n))
            if len(out)>=35000:flush()
        flush()
    q("""create temp table cases as select b.lane,b.d,b.sid,b.ticker_hint,b.a,b.b0,c.h,c.l,c.p,c.r,
       count(a) over(partition by lane,d) n_before,count(h) over(partition by lane,d) n_after,
       case when symbol is not null then 'VENUE_REVIEW' when a is null then 'UNSCORED' else 'DIAGNOSTIC' end flag
       from ranked0 b left join corrected c using(lane,d,sid) left join subjects using(sid)""")
    q("""copy (select * from cases order by lane,d,sid) to ? (format parquet,compression zstd)""",[str(td/'敏感性全池.parquet')])
    q("""create temp table changes as select d,sid,ticker_hint,n_after,b.* from cases,
     lateral (values(if(lane='short','追涨','年报毛利资产比'),a,h,p),('反转',b0,l,r)) b(method,prior_rank,new_rank,score)
     where least(prior_rank,new_rank)<=20""")
    q("copy (select * from changes order by d,method,new_rank nulls last,sid) to ? (format csv,header)",[str(td/'受影响日期前20.csv')])
    q("""copy (select * from changes where prior_rank is null or prior_rank>20 or new_rank is null or new_rank>20
       order by d,method,new_rank nulls last,sid) to ? (format csv,header)""",[str(td/'成员进出.csv')])
    q("""create temp table touched as select branch,signal_day,horizon,reason,cohort,scored,seats,countif(c.a is not null and c.h is null) lost
       from grid join cases c on c.lane='short' and signal_day=c.d::date and freq='short'
       where c.flag='VENUE_REVIEW' group by all""")
    check(q('select count(*),sum(lost) from touched').fetchall()==[(2776,2904)],'downstream')
    q("""create temp table impacts as select e.*,c.h,c.l,c.a,c.b0 from exceptions e join cases c
         on c.sid='SHARADAR:'||e.sid and c.lane='short' and e.freq='short' and c.d::date=e.signal_day""")
    check(not q('select 1 from impacts where a is distinct from r1 or b0 is distinct from r2 limit 1').fetchall(),'alignment')
    q("""create temp table windows as with counts as (
      select signal_day,horizon,k.method branch,
        countif((k1!='ONE_KEY' or k2!='ONE_KEY') and k.rnk is not null) missing_new,
        countif((k1!='ONE_KEY' or k2!='ONE_KEY') and k.rnk<=20) top_missing_new,
        countif((z1 or z2) and k.rnk is not null) zero_new,countif((z1 or z2) and k.rnk<=20) top_zero_new,
        countif((p1=3 or p2=3) and k.rnk is not null) diff_new,countif((p1=3 or p2=3) and k.rnk<=20) top_diff_new,
        countif(end_events>0 and k.rnk is not null) end_new,countif(end_events>0 and k.rnk<=20) top_end_new
        from impacts,lateral (values('up',h),('down',l)) k(method,rnk) group by all)
        select g.ver,g.signal_day,g.horizon,g.branch,g.reason,g.cohort,g.scored,g.scored-t.lost scored_new,
        g.top_missing,g.top_zero_volume,g.top_large_diff,g.top_has_end_event,
        coalesce(missing_new,0) miss_n,coalesce(top_missing_new,0) miss_top,
        coalesce(zero_new,0) zero_n,coalesce(top_zero_new,0) zero_top,
        coalesce(diff_new,0) diff_n,coalesce(top_diff_new,0) diff_top,
        coalesce(end_new,0) end_n,coalesce(top_end_new,0) end_top
        from grid g join touched t using(signal_day,branch,horizon) left join counts using(signal_day,branch,horizon)""")
    q('copy (select * from windows order by signal_day,horizon,branch) to ? (format csv,header)',[str(td/'端点敏感性.csv')])
    stats=q("""select branch,sum(top_zero_volume),sum(zero_top),sum(top_missing),sum(miss_top),sum(top_large_diff),sum(diff_top)
      from windows where reason='IN_PERIOD' and horizon=1 group by 1 order by 1""").fetchall()
    return [list(r) for r in counts],[list(map(int,r[1:])) for r in stats]
if __name__=='__main__':
    guard(OUT,4<<30)
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=OUT.parent) as tmp:
        td=Path(tmp)
        task_check()
        pins=sources(db,td)
        counts,stats=measure(db,td)
        data=dict(code=sha(CODE),pins=pins,files={f.name:sha(f) for f in td.iterdir()},coverage=counts,affected=dict(zip(['down','up'],stats)),
          metrics='主期限段内受影响日期前20，零量、缺端点、开盘差异各列原版和敏感性分支。计股票观察次数。',
          formal=False,returns_read=False,labels_released=0,grade='C',scope='事后按主期限前20零量证券日数最多三家选取。按原件冲突全期暂缓评分，不认定每一天均为场外，不改变信号日原榜和应有分母，不以替补或删股取得验收。')
        write(td/REPORT.name,data)
        if not OUT.exists():td.rename(OUT)
        check(read(REPORT)==data and all(sha(OUT/n)==h for n,h in data['files'].items()),'files')
        record('05',REPORT)
        print(REPORT,sha(REPORT),counts,stats)
