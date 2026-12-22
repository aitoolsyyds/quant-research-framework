"""Independent SQL and raw R3 tape checks for the risk-only page."""
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from html import escape
from collections import Counter
import csv,gzip,math
from center import guard,check,read,write,sha,M,external_output_lock
from trial_v32 import task_check,record,csvfile,bind
from normalize import connect
from third_trial_v321 import CAPTURE,OUT as BOARD
from risk_origin_v321 import REPORT,OUT,CODE as PRODUCER,CAL
from watch_actions_dec16 import records
from verify_trial_v32 import rows

CODE=Path(__file__).resolve()
DEST=OUT/('复核-'+sha(CODE)[:12])
PROOF=DEST/'核验.json'
PAGE=DEST/'短线风险.html'

def review(db,td):
    pins={}
    task_check()
    bind(REPORT,'3090dd64f1ad9d4a1ff2eac0f3b6f47ce04d16637d9236e0757b953ee5614976',pins)
    proof=read(REPORT)
    check(sha(PRODUCER)==proof['code'],'producer')
    for k,h in proof['files'].items():bind(OUT/k,h,pins)
    for k,h in proof['pins'].items():bind(Path(k),h,pins)
    known={r['代码']:r for r in rows(OUT/'全池风险依据.csv')}
    raw=read(CAPTURE)['pages']
    quotes=sorted(v['path'] for k,v in raw.items() if k.startswith('2026-'))
    old=sorted(k for k in pins if '/stocks/20261213-r1/' in k and k.endswith('.parquet'))
    check(len(quotes)==11 and len(old)==9 and all(p in pins for p in quotes),'source')
    with gzip.open(CAL,'rt') as stream:
        cal=[s['session_date'] for s in csv.DictReader(stream) if '2018-01-02'<=s['session_date']<='2026-12-15']
    check(len(cal)==2251,'time')
    measured={t for t,r in known.items() if r['NATR14%']}
    db.execute("""create temp table audit_quotes as select ticker,date,high::double h,low::double l,close::double c,
                 volume::double v,closeunadj::double u from read_parquet(?,hive_partitioning=false)
                 where date between '2018-01-02' and '2026-11-30' and ticker in (select unnest(?))
                 union all select ticker,date,high::double,low::double,close::double,volume::double,null
                 from read_csv(?,all_varchar=true) where ticker in (select unnest(?))""",[old,sorted(known),quotes,sorted(known)])
    cov=db.execute("""select ticker,min(date),count(*) filter(date>=?),count(distinct date) filter(date in (select unnest(?))
        and h>=c and c>=l and l>0 and v>=0),count(*) filter(v=0 and date>=?),
        count(*) filter(date='2018-01-02' and c>0) from audit_quotes group by ticker""",[cal[-15],cal[-15:],cal[-15]]).fetchall()
    check(len(cov)==len(known)==2636,'full')
    ticker_map={r['ticker']:r for r in records(Path(raw['tickers']['path'])) if r['table']=='stocks' and r['ticker'] in known}
    for t,d,n,m,z,f in cov:
        r=known[t]
        check((r['本段首日'],int(r['近15日行数']),int(r['近15日高低收齐']),int(r['近15日零量日数']),int(r['固定首日有收盘']))==
              (d,n,int(m==n==15),z,f),'basis '+t)
        if '缺起算日' in r['原风险状态']:
            check(not f and r['首条行情登记日']==ticker_map[t]['firstpricedate']>'2018-01-02' and t not in measured,'no first')
    query="""with s as (select *,lag(c) over w pc,row_number() over w i from audit_quotes
        where ticker in (select unnest(?)) window w as(partition by ticker order by date)),
        w as (select *,greatest(h-l,h-pc,pc-l) * pow(13.0/14,least(2236,2251-i)) /14 as part
        from s where i>1)
        select ticker,count(*),arg_max(c,i),sum(part),sum(part) filter(i>2237),arg_max(date,part),max(part)
        from w group by ticker"""
    values=db.execute(query,[sorted(measured)]).fetchall()
    errors=[]
    check(len(values)==len(measured)==1051,'numeric')
    for t,n,c,atr,recent,date,peak in values:
        r=known[t]
        check(n==2250 and r['单日最大贡献日期']==date,'count/peak')
        for col,x in [('ATR美元',atr),('末日收盘',c),('NATR14%',100*atr/c),('最大贡献百分点',peak*100/c),
                     ('最后14次贡献百分点',recent*100/c),('此前贡献百分点',(atr-recent)*100/c)]:
            errors.append(abs(float(r[col])-x))
    check(max(errors)<1e-8,'weight')
    seats=rows(OUT/'前40席.csv')
    ranks=rows(BOARD/'两榜逐席.csv')
    check(len(seats)==len(ranks)==40 and len(set(r['永久ID'] for r in seats))==40,'leaders')
    for x,y in zip(seats,ranks):
        check(all(x[k]==y[k] for k in ['代码','名次','榜单','永久ID','NATR14%']) and x['原风险状态']==y['风险核验']
            and x['近15日高低收齐']=='1' and x['近15日零量日数']=='0','leaders data')
    trail=rows(OUT/'原值分解.csv')
    chosen={r['代码'] for r in seats if r['NATR14%']}
    tape=db.execute("""select ticker,date,h,l,c,v from audit_quotes where ticker in (select unnest(?)) and date>=?
         order by ticker,date""",[sorted(chosen),cal[-61]]).fetchall()
    pairs={(t,d):[t0,c0,h,l,c,v] for (t0,_,_,_,c0,_),(t,d,h,l,c,v) in zip(tape,tape[1:]) if t==t0}
    check(len(pairs)==len(trail)==240,'60 sessions')
    for r in trail:
        t,d=r['代码'],r['日期']
        _,p,h,l,c,v=pairs.pop((t,d))
        tr=max(h-l,abs(p-h),abs(p-l))
        check([p,h,l,c,v,tr]==[float(r[k]) for k in ('前收','高','低','收','成交量','真实波幅美元')],'tape')
        check(abs(tr*100/14/float(known[t]['末日收盘'])*(13/14)**(2250-cal.index(d))-float(r['对末日波动贡献百分点']))<1e-9,'term')
    ev=[r for r in records(Path(raw['actions']['path'])) if r['ticker'] in ('LCU','WHLR','BOXL') and '2026-06-01'<=r['date']<='2026-12-15'
        and r['action'] in ('exchangefrom','exchangeto','split')]
    check({(r['action'],r['contraname']) for r in ev if r['ticker']=='LCU' and r['date']=='2026-10-19'}=={('exchangefrom','OTC'),('exchangeto','NASDAQ')},'market')
    extreme={k for k in measured if float(known[k]['NATR14%'])>100}
    check(extreme=={'BOXL','WHLR'},'high values')
    causes=['代码 峰值交易日 检查日 调整收盘 原收盘 后续拆股倍率 按记录还原差值'.split()]
    for t in sorted(extreme):
        peak=known[t]['单日最大贡献日期']
        before=cal[cal.index(peak)-1]
        for d,c,u in db.execute('select date,c,u from audit_quotes where ticker=? and date in (?,?) order by date',[t,peak,before]).fetchall():
            factor=math.prod(1/float(r['value']) for r in ev if r['ticker']==t and r['action']=='split' and r['date']>d)
            delta=abs(c-factor*u)
            check(delta<1e-5,'peak split adjustment')
            causes.append([t,peak,d,c,u,factor,delta])
    check(len(causes)==5,'peaks')
    csvfile(td/'高波动峰值复权.csv',causes)
    show(td,seats)
    return dict(grade='C',signal='2026-12-15',pool=len(known),numeric=len(values),max_error=max(errors),
        leaders=len(seats),days=len(cal),contributions=len(trail),peak_checks=len(causes)-1,
        formal=False,returns_read=False,code=sha(CODE),pins=pins,files={p.name:sha(p) for p in td.iterdir()})

def show(td,seats):
    html=['''<!doctype html><html lang="zh-CN"><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>12 月 15 日短线风险核对</title><style>body{font:16px/1.7 system-ui;background:#f5f7f8;color:#1c3143;margin:3% auto;padding:0 16px;max-width:1000px}h1,h2{line-height:1.25}small,a{color:#065e62}table{border-collapse:collapse;width:100%;background:white;font-size:15px}td,th{padding:8px 12px;text-align:left;border-bottom:1px solid #d9e0e6}th{background:#173443;color:white}tr.alert{background:#fff3d8}section{overflow:auto}b{color:#a34013}p{max-width:56em}</style>
<small>2026-12-15 · Nasdaq · 第三次收件 · 07T 研究试排 C 级</small>
<h1>短线前 40 席的波动依据</h1>
<p><b>36 席风险未知。</b> 40 席从 11 月 24 日到 12 月 15 日均有 15 天高低收记录且成交量为正。固定起算日缺行情 30 席，其中 13 席另有沿革疑点。其余 6 席中，5 席待核证券沿革，1 席待核拆股。缺值不填零，波动不参与评分。</p>
<p>4 席有快照值。LCU 在供应商记录中于 10 月 19 日从 OTC 转入 Nasdaq，跨市场连续性尚待核实。BOXL 的平均真实波幅约 0.176 美元，末日收盘 0.141 美元，两者相除约为 124.82%。其中最近 14 次贡献 42.63 个百分点，早期递推贡献 82.19 个百分点。该值不代表单日涨跌或未来损失。</p>
<p>全池 2,636 只，1,051 只有快照值，其中 22 只跨新增日待核。全池 1,338 只缺 2018 年 1 月 2 日起点。年限较短的股票更容易缺失。只核对同源记录和算法，未确认交易资格或收益。</p>
<p><a href="../../独立复验-36c3d19da44f/短线双榜.html">返回两榜</a> · <a href="../全池风险依据.csv">全池依据</a> · <a href="../前40席.csv">逐席明细</a> · <a href="../原值分解.csv">逐日贡献</a> · <a href="高波动峰值复权.csv">峰值复权</a></p>''']
    for title in ['短线追涨','短线反转']:
        html.append('<h2>'+title+'</h2><section><table><tr><th>名次</th><th>代码</th><th>风险 NATR14</th><th>首条行情登记日</th><th>核对结果</th></tr>')
        for r in seats:
            if r['榜单']!=title:continue
            val=r['NATR14%']
            text=r['原风险状态'].replace('缺起算日行情','缺 2018 起点')
            fields=[r['名次'],r['代码'],f'{float(val):.2f}%' if val else '未知',r['首条行情登记日'],text]
            html.append(('<tr class="alert">' if val else '<tr>')+''.join('<td>'+escape(x)+'</td>' for x in fields)+'</tr>')
        html.append('</table></section>')
    html.append('<p>原始版本 20261216-watch-r3。目录晚于信号日。试排不作为正式观察、推荐或交易依据。</p></html>')
    text='\n'.join(html)
    check(text.count('<td>')==200,'rows')
    (td/PAGE.name).write_text(text,encoding='utf8')

if __name__=='__main__':
    guard(DEST,4<<30)
    t=perf_counter()
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        td=Path(tmp)
        result=review(db,td)
        write(td/PROOF.name,result)
        if not DEST.exists():td.rename(DEST)
        check(read(PROOF)==result and all(sha(DEST/k)==v for k,v in result['files'].items()),'restored')
        record('03',PROOF)
        print(PAGE,sha(PROOF),result['max_error'],round(perf_counter()-t,3))
