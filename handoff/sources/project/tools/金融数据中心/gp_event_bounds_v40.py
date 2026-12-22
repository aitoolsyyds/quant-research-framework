"""Separate possible continuation from cash exits. All branches remain counterfactual."""
from pathlib import Path
from tempfile import TemporaryDirectory
import csv,math
from decimal import Decimal as D
from returns_v40 import M,check,guard,external_output_lock,connect,read,write,now,sha,inputs
from gp_timing_gaps_v40 import OUT as G,Y,X,A
CODE=Path(__file__).resolve()
OUT=X/('盈利组事件分解-'+sha(CODE)[:12])
NOTE='开发段，毛利资产比前20%事后探索。两端一起晚一天，价格与现金对价只作情景，固定费用差，保留所有未核权重。'
def run(db,td):
    pins=inputs(db)
    db.fetchall()
    for f,h,items in [(G,'b7468ead3d10f9718bd4933d1caa83d5d969446c4a2ae866b72697fc34b9de35',{'逐席缺口.csv':'g','现金收购试算.csv':'deals'}),
        (A,'2b37e3e387d77a6364a6cc665ff8863654acddd9e9c740f32d9097eba2a879d4',{'同日三时点.csv':'timing'}),
        (Y,'825b3fdb27ff71bb15ec3ce0d64e7d463c46cf775eb45600f1b47818be31e784',{'一日延迟逐股.parquet':'y'})]:
        receipt=f/'复验.json'
        check(sha(receipt)==h,'receipt')
        pins[str(receipt)]=h
        for filename,name in items.items():
            p=f/filename
            check(sha(p)==read(receipt)['files'][filename],filename)
            pins[str(p)]=sha(p)
            (db.read_csv if filename.endswith('csv') else db.read_parquet)(str(p)).create_view(name)
    q=db.execute
    q("""create temp table legs as with prices as (
          select ticker,date::date dt,open::double op,low::double lo,high::double hi,volume::double vol
          from stocks where date::date in (select start2 from g union select end2 from g)),
        act as (select ticker,date::date dt,action from actions
          union all select contraticker,date::date,'other:'||action from actions
          where contraticker is not null and contraticker<>ticker and contraticker<>''),
        events0 as (select g.sid,g.d,string_agg(distinct action,',' order by action) actual
          from g join act using(ticker) where dt>g.d and dt<=g.end2 group by 1,2),
        scope0 as (select g.*,y.b,y.vb,c.amount,c.basis,e.actual,
          a.op=g.a and b.op=y.b and a.vol=g.va and b.vol=y.vb and a.vol>0 and b.vol>0
          and a.op between a.lo and a.hi and b.op between b.lo and b.hi and a.lo>0 and b.lo>0
          and isfinite(a.op+b.op+a.vol+b.vol) two_quotes
          from g join y using(d,sid,ticker,start2,end2) left join deals c using(d,sid,ticker)
          left join events0 e using(d,sid)
          left join prices a on g.ticker=a.ticker and g.start2=a.dt
          left join prices b on g.ticker=b.ticker and g.end2=b.dt
          where y.lane='long' and y.new_price is null),
        groups0 as (select *,case when cash_only and basis<>'PENDING' then basis
            when cash_only or two_quotes is not true then 'UNPRICED'
            when actual is null and outcome in ('ORIGINAL_ENTRY_VOLUME','ORIGINAL_EXIT_VOLUME') then 'SHIFT_VOLUME'
            when actual='namechangefrom,namechangeto' then 'RENAME'
            when actual='exchangefrom,exchangeto' then 'VENUE'
            when actual in ('acquisitionof,other:acquisitionby,other:acquisitioncash',
                'acquisitionof,other:acquisitionby,other:acquisitioncash,other:acquisitionstock',
                'acquisitionof,other:acquisitionby,other:acquisitionstock') then 'BUYER'
            else 'UNPRICED' end bucket from scope0)
        select *,case when bucket='UNPRICED' then null when cash_only then amount/a-1 else b/a-1 end trial
        from groups0""")
    check(q("""select count(*),count(distinct(d,sid)),count(trial) from legs""").fetchone()[:2]==(350,350),'scope')
    q("""create temp table grp as select bucket,count(*) seats,countif(picked) held,count(trial) used,
        sum(abs(wt))*100/70 weight_pp,sum(if(picked,wt,0))*100/70 held_pp,sum(if(picked,0,-wt))*100/70 other_pp,
        sum(if(picked,trial/k,0))*100/70 basket_pp,sum(trial/n)*100/70 pool_pp,
        sum(wt*trial)*100/70 change_pp from legs group by 1""")
    for sql,n in [('select *,wt*trial*100/70 effect_pp from legs order by abs(wt) desc,d,sid','逐股情景'),
                  ('select * from grp order by weight_pp desc','分项影响')]:
        q('copy ('+sql+') to ? (format csv,header)',[str(td/(n+'.csv'))])
    rows=list(csv.DictReader((td/'逐股情景.csv').open()))
    groups=list(csv.DictReader((td/'分项影响.csv').open()))
    for r in groups:
        cases=[z for z in rows if z['bucket']==r['bucket']]
        if r['bucket']=='UNPRICED':
            check(all(not z['trial'] and not z['effect_pp'] for z in cases),'no imputation')
            remain=r
            continue
        xs=[]
        for z in cases:
            v=D(z['amount'] if z['cash_only']=='true' else z['b'])/D(z['a'])-1
            xs.append(v*((1/D(z['k']) if z['picked']=='true' else 0)-1/D(z['n']))*100/70)
        check(abs(sum(xs)-D(r['change_pp']))<D('1e-10') and
              abs(D(r['basket_pp'])-D(r['pool_pp'])-D(r['change_pp']))<D('1e-10'),r)
    delta=math.fsum(float(r['change_pp']) for r in groups if r['used']!='0')
    lo,hi,abs_pp=q("""select delay_lo,delay_hi,missing_selected_pp+missing_others_pp from timing
         where scope='fifth' and method='cg' and bps=50""").fetchone()
    check(abs(math.fsum(float(r['weight_pp']) for r in groups)-abs_pp)<1e-10,'tie')
    count=350-int(remain['seats'])
    labels={'FILING_AND_VENDOR':'现金对价有申报线索','VENDOR_HYPOTHESIS':'现金对价按供应商假设',
      'SHIFT_VOLUME':'原交易日零成交，平移后两日均有量','RENAME':'假设更名后持股连续','VENUE':'假设转板后持股连续',
      'BUYER':'假设买方持有人继续持股','UNPRICED':'其他待核，不计入试算'}
    lines=[]
    for r in groups:
        value=f"{float(r['change_pp']):+.5f}" if r['change_pp'] else '待核'
        lines.append(f"|{labels[r['bucket']]}|{r['seats']}|{r['held']}|{value}|")
    threshold=100*(lo+delta)/float(remain['weight_pp'])
    (td/'缺口对盈利组的影响.md').write_text(f"""# 缺价会改变选股结论吗？

2015–2020 年，长线毛利／总资产前 20% 事后探索，70 个月，买卖各延后一个交易日。**现有试算没有改变已知贡献为正的方向，但不足以证明方法有效。** 原定前 20 只仍按原结果记录。

买卖各按 0.50% 计费，选股组减同池等权的月均已知贡献差为 {lo:+.3f} 至 {hi:+.3f} 个百分点。保持原换手费用区间不变，按下列假设估算 350 个未核股票月份中的 {count} 个，月均差变动 {delta:+.4f} 个百分点，变为 {lo+delta:+.3f} 至 {hi+delta:+.3f} 个百分点。

| 假设 | 股票月份 | 其中入选 | 月均影响（百分点） |
|---|---:|---:|---:|
""" +'\n'.join(lines)+f"""

尚有 {remain['seats']} 个股票月份没有估值，其中 {remain['held']} 个入选。若以上估值都成立，其余未估值的入选股都跌、其他股票都涨，涨跌幅同为 {threshold:.2f}% 时可抵消区间下端。这只是敏感性测试，所有 350 个缺口仍保留。

公司行动按同一证券与时间窗口核对。延后报价要求开盘在当日高低价内且成交量为正。收购对价没有确认到账，申报文件提及金额也不能证明最终支付。更名、转板和买方事件仍需证明持有关系。换手费用采用未核头寸期末总值不超过期初两倍的假设，放开后原区间跨零。此处未模拟成交或重新估计费用。

[逐股情景](逐股情景.csv) · [分项影响](分项影响.csv) · [原时点对照](../{A.name}/五榜延迟诊断.md) · [独立性准备](../{G.name}/独立性准备.json)
""")
    return pins,dict(scenario_count=count,unresolved_total=350,impact_pp=delta,remaining_adverse_pct=threshold)
if __name__=='__main__':
    guard(OUT,4<<30)
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        if not OUT.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                pins,stats=run(db,td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,stats=stats,grade='C',formal=False,
                   note=NOTE,files={p.name:sha(p) for p in td.iterdir()}))
                guard(OUT)
                td.rename(OUT)
        doc=read(OUT/'复验.json')
        check(all(sha(OUT/k)==h for k,h in doc['files'].items()) and all(sha(Path(k))==h for k,h in doc['pins'].items()),'readback')
        print(OUT,sha(OUT/'复验.json'),doc['stats'])

