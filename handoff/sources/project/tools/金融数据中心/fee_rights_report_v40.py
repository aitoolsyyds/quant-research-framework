"""Publish a local, read-only research explanation from verified matched windows."""
from tempfile import TemporaryDirectory
from pathlib import Path
import csv,math
from returns_v40 import M,guard,check,external_output_lock,connect,read,write,now,sha,METHODS
from fee_match_v40 import OUT as C,X,E,P,rows,save
from gp_event_bounds_v40 import OUT as G
CODE=Path(__file__).resolve()
OUT=X/('卖出费与换股复验-'+sha(CODE)[:12])
NOTE='只读开发段 C 级。样本配对、交割请求权、费用和缺失分别呈现。没有实际成交、独立有效性或正式放行。'
def run(db,td):
    pins={}
    for root,h in [(C,'bd919be267dd9b274533db5ce8f6714d139421810fdc641e7227e0afb8845419'),(P,'b788a3dce9f09087e52c37294d3b88b12907363fa430c044e74c582f22edb63b'),(E,'c040f1c9a3eeed09119f3393d621d21757f9bcd8ceca8a72039f33869a36264d'),(G,'3488cf66252c7759cc74d366c470b6ece922917fefda279104f063d6cdc2dbf5')]:
        p=root/'复验.json'
        check(sha(p)==h and not read(p)['formal'],p)
        pins[str(p)]=h
        for name,digest in read(p)['files'].items():
            pins[str(root/name)]=digest
            check(sha(root/name)==digest,name)
    vals={(r['method'],r['scope'],int(r['shift']),r['baseline'],r['segment']):r
        for r in rows(C/'同窗费用复算.csv') if r['cap']=='stress'}
    def show(m,s='top20',t=1,base='both',seg='all',field='other25_pp',ceiling=False):
        r=vals[m,s,t,base,seg]
        return ' 至 '.join(f"{float(r[field+'_'+b])/100:.3f}%" if ceiling else f"{float(r[field+'_'+b]):+.3f}" for b in ['lo','hi'])
    table='\n'.join(f"|{name}|{'每月' if m in ['cm','cg','eq'] else '每日'}|{show(m,t=0)}|{show(m)}|{show(m,field='doubled_pp')}|" for m,name in METHODS.items())
    gp='\n'.join('|'+name+'|'+'|'.join(show('cg','fifth',1,b,v) for v in ('first','last','all'))+'|' for b,name in [('both','双方同费率'),('free_pool','只给选股组计费')])
    before=rows(G/'逐股情景.csv')
    after=rows(E/'剩余132项.csv')
    ids=lambda rr:{(r['d'],r['sid']) for r in rr}
    check(len(ids(before))==350 and ids(after)==ids([r for r in before if not r['trial']]) and len(ids(after))==132,'scope')
    left=[r for r in after if not r['right_price']]
    values=[r for r in after if r['right_price']]
    check(len(left)==125 and len(values)==7 and sum(r['picked']=='true' for r in left)==21,'coverage')
    save(td/'剩余125项.csv',left)
    delta=math.fsum(float(r['delta_pp']) for r in values)
    combined=delta+math.fsum(float(r['effect_pp']) for r in before if r['trial'])
    check(abs(delta-read(E/'复验.json')['stats']['price_effect_pp'])<1e-10 and abs(combined-delta-read(G/'复验.json')['stats']['impact_pp'])<1e-10,'impact')
    threshold=rows(C/'换手临界值-1.csv')
    links=' · '.join(f"[{r['from_in_scope']}]({r['source']})" for r in rows(P/'卖出费率.csv')[1:])
    content=f"""# 交易成本能否改变选股判断？

2015–2020 开发段，70 个月、1,507 个交易日。短线最后一个原窗口平移后越界，配对表两侧同时去掉该日并重算退出费用。原始 1,508 日另存。

**固定选 20 只的五种方法中，只有短线反转在原时点的已知贡献领先。晚一个交易日，这项优势也无法确定。** 盈利能力前 20% 仍值得核查，属于看过结果后新增的探索。

## 原定前 20 只

选股组与同池等权组都按换手计费。表中为平均每期已知贡献差，单位为百分点。买卖各按交易金额的 0.25% 估算佣金、价差和滑点等，再对卖出额按历史监管费率估算。最后一列两项同时加倍。区间反映费用假设，未覆盖缺失收益，也不代表置信区间。

| 方法 | 周期 | 原定开盘 | 晚一天开盘 | 晚一天且费用加倍 |
|---|---|---:|---:|---:|
{table}

若对照不计费，反转前 20 只每笔单边交易可承受的其他成本，从原定开盘的 {show('down_r','top20',0,'free_pool','all','ceiling_bp',True)} 降至晚一天的 {show('down_r','top20',1,'free_pool','all','ceiling_bp',True)}。超过上端，已知贡献便无法抵消费用。

## 探索组的优势有多稳？

同样晚一天交易，毛利／总资产前 20% 的结果如下。给对照计费会降低对照收益，单独列出免费对照可看清影响。

| 成本口径 | 前 35 个月 | 后 35 个月 | 全部 70 个月 |
|---|---:|---:|---:|
{gp}

上述换手估算假设未核持仓的合计期末市值不超过其期初的两倍。另用原单边全包 0.50% 检查，不额外叠加卖出收费。将上限从两倍放宽到约 {float(threshold[0]['low']):.2f} 倍，只给选股组计费时，晚一天的月均差下端降至零。双方计费的对应临界值约为 {float(threshold[1]['low']):.2f} 倍。这是换手费用对估值上限的敏感度，不代表未核股票实际涨幅。

## 收购前后，谁有权拿到钱？

晚一天交易的盈利能力探索组有 28 个入选名额上轮无法估值。本轮核过 10 份公司申报原件，发现 6 个名额在计划买入时已遇合并且没有开盘价，不能给新买家分配旧股东对价。另 7 个按原持有人现金或股票权利试算，月均影响 {delta:+.5f} 个百分点。10 个涉及零成交量，另 5 个涉及股息、转板或其他行动。

换股须把接收方开盘价还原至当时股数口径。例如 [HSNi 收购文件](https://www.sec.gov/Archives/edgar/data/1355096/000155837018001400/lint-20171231x10k.htm)载明每股换 1.65 股 QVC Group A 股。2018 年 1 月 3 日的调整开盘价为 1,246.50 美元，按未调整收盘价与调整收盘价之比还原约为 24.93 美元。直接相乘会放大 50 倍。先前该笔列为缺口，未把错误金额计入主表。

与上轮 218 条试算合并，共 225 条，固定换手费用时合计影响 {combined:+.5f} 个百分点。还有 125 条无估值，其中 21 条入选。情景只估价格或对价，不能证明实际交割、完整分红或再投资。350 条原始缺口仍保留。

## 证据与口径

依据 [SEC 费率目录](https://www.sec.gov/rules-regulations/fee-rate-advisories) 和 [计费日规则](https://www.sec.gov/files/rules/final/34-49928.htm)，按覆盖卖出额折算。按交易日单列，另取随后 7 个日历日内的费率高低做敏感性检查，截止 2020 年底。实际交易场所、费率转嫁和经纪商账单未核实。未将监管费重复叠加到原先的全包情景。

费率生效依据为 {links}。

[三时点结果](../五榜延迟诊断-656144eb32cf/五榜延迟诊断.md) · [同窗费用复算](../{C.name}/同窗费用复算.csv) · [换手敏感度](../{C.name}/未核持仓估值敏感度.csv) · [逐期卖出拆分](../{P.name}/逐期卖出拆分.csv) · [入选 28 项及原件路径](../{E.name}/入选28项.csv) · [剩余 125 项](剩余125项.csv)
"""
    (td/'卖出费与换股复验.md').write_text(content)
    return pins,dict(combined_pp=combined,increment_pp=delta,remaining=125,remaining_picked=21,price_or_terms_hypotheses=225)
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

