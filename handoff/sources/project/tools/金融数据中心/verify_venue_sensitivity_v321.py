"""Independent relative order, cut-off, eligibility and reporting checks. Returns remain sealed."""
from pathlib import Path
from tempfile import TemporaryDirectory
from html import escape
from collections import Counter,defaultdict
from center import M,guard,sha,read,write,check,external_output_lock
from normalize import connect
from trial_v32 import task_check,record
from verify_listing_hold_v321 import tab
from verify_suspension_v321 import TARGET as UI
from outcome_scope_v321 import CAL
from venue_sensitivity_v321 import REPORT,OUT,GRID,CODE
SCRIPT=Path(__file__).resolve()
DEST=OUT/('验算-'+sha(SCRIPT)[:12])
AUDIT=DEST/'核验.json'
REVIEW={'SHARADAR:177928','SHARADAR:121745','SHARADAR:197479'}
def verify(db):
    task_check()
    check(sha(REPORT)=='2bdda67c085ce4bdd5668340d955e4f811ccbdb9e7c54f2f0b34b4904ede2ed4','source')
    doc=read(REPORT)
    check(sha(CODE)==doc['code'] and not doc['returns_read'],'boundary')
    for f,h in {**doc['pins'],**doc['files']}.items():check(sha(OUT/f)==h,f)
    db.read_parquet(str(OUT/'敏感性全池.parquet')).create_view('x')
    q=db.execute
    check(q("""select count(*),count(distinct(lane,d,sid)),countif((flag='VENUE_REVIEW')<>
      (sid in ('SHARADAR:177928','SHARADAR:121745','SHARADAR:197479'))),countif((a is not null and flag!='VENUE_REVIEW')<>(h is not null)),
      countif((b0 is not null and flag!='VENUE_REVIEW')<>(l is not null)) from x""").fetchall()==[(914313,914313,0,0,0)],'all keys')
    check(q("""with ordered as (select *,row_number() over(partition by lane,d order by a) pos1,
        row_number() over(partition by lane,d order by b0) pos2,count(*) over(partition by lane,d) n,
        rank() over(partition by lane,d order by p) i,count(*) over(partition by lane,d,p) ties
        from x where a is not null and flag!='VENUE_REVIEW')
        select count(*), countif(h<>pos1 or n<>n_after or p is null or not isfinite(p) or abs((2*i+ties-1)*50.0/n-p)>1e-9
          or (lane='short' and (l<>pos2 or r is null or not isfinite(r) or abs(r+p-100.0*(n+1)/n)>1e-9))) from ordered""").fetchall()==[(592811,0)],'order')
    q("""create temp table seats as select d,sid,ticker_hint,n_after,b.* from x,
         lateral (values(if(lane='short','追涨','年报毛利资产比'),a,h,p),('反转',b0,l,r)) b(method,prior_rank,new_rank,score)
         where least(prior_rank,new_rank)<=20""")
    keys=lambda x:(x['d'],x['method'],x['sid'],x['prior_rank'],x['new_rank'])
    rows=tab(OUT/'受影响日期前20.csv')
    check(Counter(map(keys,rows))==Counter((d,k,s,str(m or ''),str(n or '')) for d,k,s,m,n in q('select d,method,sid,prior_rank,new_rank from seats').fetchall()),'seats')
    diff=tab(OUT/'成员进出.csv')
    check(Counter(map(keys,diff))==Counter(keys(r) for r in rows if any(int(r[t] or 99)>20 for t in ('prior_rank','new_rank'))),'diff')
    affected=defaultdict(lambda:[[],[]])
    for r in diff:
        old=not r['new_rank']
        check((r['sid'] in REVIEW)==old,'membership')
        affected[r['d'],r['method']][int(not old)].append(r['ticker_hint'])
    check(len(affected)==160 and len({k[0] for k in affected})==157 and len(diff)==326 and all(len(a)==len(b) for a,b in affected.values()),'changes')
    q("set timezone='America/New_York'")
    db.read_parquet(str(CAL.parent/'观察起止时间.parquet')).create_view('dates')
    db.read_parquet(str(GRID/'逐股例外.parquet')).create_view('orig')
    q("""create temp view days as select d::date day0,max(n_before) old_n,count(h) new_n from x where lane='short' group by 1""")
    counts={}
    for day,h,seg,reason,old,n in q("""select signal_day,horizon,cohort,reason,old_n,new_n from dates
              join days on signal_day=day0 where freq='short' and not opened""").fetchall():
        for k in ['up','down']:counts[str(day),str(h),k]=[seg,reason,old,n]+[0]*12
    for d,h,s,i,j,k,l,m,z,v,e in q("""select signal_day,horizon,o.sid,r1,r2,x.h,x.l,
          k1!='ONE_KEY' or k2!='ONE_KEY',z1 or z2,p1=3 or p2=3,end_events>0 from orig o
          join x on x.d::date=signal_day and x.sid='SHARADAR:'||o.sid
          where o.freq='short' and x.lane='short'""").fetchall():
        for b,a,r in [('up',i,k),('down',j,l)]:
            row=counts[str(d),str(h),b]
            for num,test in enumerate([m,z,v,e]):
                if not test:continue
                if a<=20:row[4+num]+=1
                if r:
                    row[8+2*num]+=1
                    if r<=20:row[9+2*num]+=1
    fields='scored scored_new top_missing top_zero_volume top_large_diff top_has_end_event miss_n miss_top zero_n zero_top diff_n diff_top end_n end_top'.split()
    windows=tab(OUT/'端点敏感性.csv')
    check(len(windows)==len(counts)==2776,'windows')
    for r in windows:
        check(counts.pop((r['signal_day'],r['horizon'],r['branch']))==[r['cohort'],r['reason']]+[int(float(r[k])) for k in fields],'recount')
    totals=[sum(int(float(r[k])) for r in windows if r['reason']=='IN_PERIOD' and r['horizon']=='1') for k in ('top_zero_volume','zero_top','top_missing','miss_top','top_large_diff','diff_top')]
    check(totals==[101,26,7,7,130,130],'summary')
    return affected,totals
def render(data,tmp):
    rows=''.join('<tr>'+''.join('<td>'+escape(x)+'</td>' for x in [d,k,'、'.join(a),'、'.join(b)])+'</tr>' for (d,k),(a,b) in sorted(data.items()))
    check(rows.count('<tr>')==160,'table')
    table='<table><thead><tr><th>信号日</th><th>方向</th><th>暂缓评分</th><th>进入前 20</th></tr></thead><tbody>'+rows+'</tbody></table>'
    links=[('历史五榜',UI/'历史五榜.html'),('原始申报索引',OUT/'原件核对.csv'),('受影响日期前 20',OUT/'受影响日期前20.csv'),('五种方法分期核验',GRID/'五法分期.csv')]
    nav=''.join('<a href="'+p.as_uri()+'">'+t+'</a>' for t,p in links if p.is_file())
    check(nav.count('<a ')==4,'links')
    header="""<!doctype html><html lang="zh"><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>停牌与市场归属对历史名单的影响</title>
    <style>body{margin:3em auto;padding:0 16px;max-width:860px;font:16px/1.75 system-ui;color:#142d3f}header{font-weight:650;color:#8e4027}nav{display:flex;gap:16px;flex-wrap:wrap}a{color:#116957}h1{line-height:1.35}th,td{text-align:left;padding:9px;border-bottom:1px solid #dde6e9}th{background:#eaf2f3;position:sticky;top:0}table{width:100%;font-variant-numeric:tabular-nums}strong{color:#914222}td:first-child{white-space:nowrap}</style>
    <header>V3.2.1　历史诊断　·　未读取收益</header><h1>3 只股票的上市市场存疑，影响 157 天的 163 个席位</h1>
    <p>2015–2025 年。按前 20 名对应的零成交量证券日数，优先查了 AAIIQ、GXXM、MENB。申报中分别出现了主动摘牌、上市市场说明冲突、场外报价。现有材料无法证明三者在所有相关日期均符合 Nasdaq 普通股条件。</p>
    <p>保留上版名单和所有记录。另作对照，暂缓这三只的评分，重排 347 个交易日的追涨与反转榜。追涨改动 65 席，反转改动 98 席。年报毛利单榜重排 35 个月，前 20 成员未变。三只均未进入长线同池。</p>
    <p>只看受影响的交易日和 2015–2023 段内一天观察期，两榜前 20 起止日出现零成交量的股票观察从 <strong>101 次降到 26 次</strong>。缺起止行情仍有 7 次，跨源开盘价差异大于 1% 的仍有 130 次。各项可重叠。未认定价差成因。对照采用事后信息，不能代替当时的股票池或作为收益验收依据。</p>"""
    (tmp/'交易场所影响.html').write_text(header+'<nav>'+nav+'</nav><h2>逐日成员差异</h2><p>同一日同方向合并显示。按原榜和对照榜分别列出，不代表替补成交。</p>'+table+'</html>')
if __name__=='__main__':
    guard(DEST,3<<30)
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=OUT) as t:
        tmp=Path(t)
        data,totals=verify(db)
        render(data,tmp)
        result=dict(code=sha(SCRIPT),source=str(REPORT),digest=sha(REPORT),cases=914313,windows=2776,totals=totals,
          changed_days=len({k[0] for k in data}),changed_seats=sum(len(x) for x,y in data.values()),formal=False,returns_read=False,labels_released=0,
          files={p.name:sha(p) for p in tmp.iterdir()})
        write(tmp/AUDIT.name,result)
        if not DEST.exists():tmp.rename(DEST)
        check(read(AUDIT)==result and all(sha(DEST/n)==h for n,h in result['files'].items()),'proof')
        record('05',AUDIT)
        print(AUDIT,sha(AUDIT),totals)
