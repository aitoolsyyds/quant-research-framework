"""Independent limits on economic-date overlap and price contribution at unchanged fees."""
from pathlib import Path
from tempfile import TemporaryDirectory
from math import fsum,isclose
from returns_v40 import M,guard,check,external_output_lock,connect,read,write,now,sha,METHODS
from same_jump_v40 import OUT as J,X,TR,TAIL,rows,save
from venue_dates_v40 import OUT as V
CODE=Path(__file__).resolve()
OUT=X/('大涨与开盘压力-'+sha(CODE)[:12])
NOTE='2015–2020 开发段。C 级归因与压力情景，未改名单、分母、权重或收费，未确认开盘成交和完整收益。'
def run(db,td):
    pins={}
    for folder,h in [(TAIL,'06fb85461b5ab511d393836ec9fcd97826bf708133af66e3cca191a7a6e36cc4'),(TR,'0f01c855afe21e1f57c8d9b1062324c67a6f2c0d87f8c0b6bfe1b8d244a1c126'),(J,'1fc157114cf05ca148cd651a6e639b0c900b323e1ec1b60a8e6d8470de68755a'),
                     (V,'cad9f25f83897e33721157c312a4510a7e422aef4d9a0957582bcaf2dec6d9bd')]:
        meta=folder/'复验.json'
        check(sha(meta)==h and not read(meta)['formal'],meta)
        pins[str(meta)]=h
        for f,h0 in read(meta)['files'].items():
            check(sha(folder/f)==h0,f)
            pins[str(folder/f)]=h0
    details=rows(J/'同一交易窗口.csv')
    signs=lambda t:{(x['sid'],x['signal'+t]) for x in details if x['signal'+t]}
    trades=lambda t:{(x['sid'],x['en'],x['ex']) for x in details if x['signal'+t]}
    check(len(signs('0')&signs('1'))==4 and len(trades('0')&trades('1'))==63,'time')
    filings=rows(V/'申报与锁定时间.csv')
    check({(r['ticker'],r['form']) for r in filings if r['known_at_lock']=='true' and r['ticker'] in ('HEIIQ','AGRX')}
         =={('HEIIQ','8-K'),('HEIIQ','25'),('AGRX','10-Q')},'filings')
    flags=rows(J/'超出全日成交量.csv')
    check({r['ticker'] for r in flags}=={'HEIIQ','AGRX'},'trade flags')
    units=[]
    for x in flags:
        for side,col,c,v,u in [('buy','en','buy','vol_in','scale_in'),('sell','ex','sell','vol_out','scale_out')]:
            p,vol,s=map(float,(x[c],x[v],x[u]))
            for t in '01':
                if not x['signal'+t]:continue
                amount=float(x[side+t])
                shares=amount/(p*s)
                check(isclose((vol/s)*(p*s),vol*p) and isclose(shares/(vol/s),amount/(vol*p)),'scaling')
                units.append(dict(ticker=x['ticker'],delay=t,date=x[col],side=side,min_trade_usd=amount,
                    proxy_daily_usd=p*vol,implied_open=p*s,required_shares_proxy=shares,reported_shares_proxy=vol/s,
                    min_share=amount/(p*vol),scale=s))
    save(td/'股数单位.csv',units)
    orig=[r for r in units if r['delay']=='0']
    check(len(orig)==4 and sum(r['min_share']>1 for r in orig)==3,'units')
    vals={(r['method'],r['scope'],r['shift']):r for r in rows(TR/'成交压力与临界值.csv') if r['baseline']=='both'}
    diag=[]
    for t in '01':
        r=vals['down_r','top20',t]
        picked=sorted((z for z in details if z['signal'+t]),key=lambda z:-float(z['px']))
        gains=[float(z['px'])*100/20/1507 for z in picked]
        check(isclose(fsum(gains),float(r['jump_top'])),'price')
        for n in range(0,len(gains)+1):
            removed=fsum(gains[:n])
            diag.append(dict(delay=t,n=n,pp=removed,remaining_lo=float(r['other25_pp_lo'])-removed,
               remaining_hi=float(r['other25_pp_hi'])-removed))
    save(td/'贡献集中度.csv',diag)
    low,high=[next(z['n'] for z in diag if z['delay']=='0' and z['remaining_'+b]<=0) for b in ['lo','hi']]
    p=vals['down_r','top20','0']
    l,h=[100*float(p['break_even_loss_share_'+k]) for k in ('lo','hi')]
    def show(r,f):
        return ' 至 '.join(f"{float(r[f+'_'+k]):+.3f}" for k in ('lo','hi'))
    def lines(m,s):
        a,b=[vals[m,s,t] for t in '01']
        return f"|{METHODS[m]}{'前 20%' if s=='fifth' else ''}|{a['total_jumps']} / {b['total_jumps']}|{show(a,'other25_pp')}|{show(a,'other25_rest')}|{show(b,'other25_pp')}|{show(b,'other25_rest')}|"
    table='\n'.join([lines(m,'top20') for m in METHODS]+[lines('cg','fifth')])
    gap=float(p['jump'])-float(vals['down_r','top20','1']['jump'])
    links=' · '.join(f"[{r['ticker']} {r['form']}]({r['url']})" for r in filings if r['ticker'] in ('AGRX','HEIIQ') and r['known_at_lock']=='true')
    content=f"""# 短线反转能否经得住开盘压力？

**反转前 20 只原定开盘的优势依赖少数大涨。** 保留同池对照、费用和原权重，若只有选股端少拿这些大涨贡献的 {l:.1f}% 至 {h:.1f}%，原时点日均优势就降至零。这个幅度是临界值，实际损失未知。

## 五种方法如何比较

2015–2020 年开发段。长线 70 个月，短线配对 1,507 天。原定选 20 只，末行是事后探索。表内为选股组相对同池等权的平均每期已知贡献差，单位为百分点。买卖单边 0.25%，另估历史监管卖出费。未核头寸期末总值按期初两倍限制，仅用于估算换手。区间仅反映这套费用假设。

|方法|涨幅至少 50% 的席位数，原 / 晚|原定开盘|原定其余贡献|晚一天|晚一天其余贡献|
|---|---:|---:|---:|---:|---:|
{table}

“其余贡献”将双方持有期涨幅至少 50% 的价格贡献单列，现金项和成本不变。缺价、未核权益和未成交仍留缺口。分解没有重选股票，也没有把其余贡献当成一条能交易的策略。

## 为什么既有 4 次又有 63 次？

- 固定同一信号和股票，原来 88 次大涨的下一窗口，4 次仍大涨，82 次涨幅低于 50% 或下跌，2 次缺价。
- 每日都会出新榜。按股票及实际买卖日期对齐，原时点的 88 次与晚一天的 82 次中，63 次对应同一次市场上涨。两套时钟各自独有 25 次、19 次。共同部分贡献日均 +0.204 个百分点。
- 两组各扣同池后，大涨项的日均差只变动 {gap:.3f} 个百分点。时点变化造成的整体差异还包括普通涨跌、现金项、覆盖与换仓费用。不能把全部差异归于错过大涨。

## 承压程度

在选股端单独做压力测试，对照、费用和原始名单保持不变。按贡献从高到低单列 {low} 个大涨席位后，原时点剩余已知差下端不再为正，单列 {high} 个后上端也不再为正。若所有大涨贡献都少拿两成，原时点剩余日均差为 {show(p,'after_20pct_shortfall')} 个百分点。单列是一项事后归因，不能用来调整入选条件。

按固定名义本金 10 万美元，原时点 88 次大涨中，42 次至少一端的最低换仓金额超过交易前 20 日平均成交额的 1%，其中 12 次超过 10%。至少一端缺成交额的有 1 次。日均成交额只衡量压力，无法确定开盘能成交的股数。

- HEIIQ 在 2015 年 2 月 13 日和 17 日按开盘价折算的全日成交金额分别仅 42.07 和 195.08 美元。2007 年退市申报已知，2015 年重新取得 Nasdaq 资格缺证。
- AGRX 在 2019 年 10 月 30 日最低买入额约 5,000 美元，按开盘价折算的全日量约 4,558 美元。按同一比例反向调整股价和股数，需求仍约为全日量的 1.10 倍。季报支持当时挂牌，未查实该时刻的交易状态。原股数由收盘价格比例换算，存在舍入，不能当作原始成交记录。

两项原定开盘合计贡献日均 +0.0134 个百分点。只把这两项选股端的价格贡献单列，剩余日均差仍为 +0.036 至 +0.044 个百分点。它们不足以解释全部结果。详见 {links}。

[SEC 当时的执行质量披露规则](https://www.sec.gov/files/rules/final/34-43590.htm)排除了指定按开盘价成交的订单。[Cboe BZX 的公开报告](https://www.cboe.com/markets/us/equities/regulation/605/bzx)不能作为本研究实际开盘价差和滑点的凭证。未将其计费。仍需开盘竞价量、可成交报价与经纪商费用证据。

[逐期分解](../{TAIL.name}/逐期涨跌贡献.csv) · [费用与涨跌](../{TAIL.name}/涨跌与费用.csv) · [成交压力](../{TR.name}/成交压力与临界值.csv) · [107 个不同窗口](../{J.name}/同一交易窗口.csv) · [超量明细](股数单位.csv) · [贡献集中度](贡献集中度.csv) · [历史收费说明](../卖出费与换股复验-c977909a4ed5/卖出费与换股复验.md)

本页仅供 C 级研究。盈利能力前 20% 晚一天的其余贡献为正，仍需分别评估月份集中度、未核权益和交易成本。五种方法均未通过独立验证。
"""
    (td/'大涨与开盘压力.md').write_text(content)
    return pins,dict(same_signal=4,same_window=63,limits=[low,high],break_even_pct=[l,h],units=len(units))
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

