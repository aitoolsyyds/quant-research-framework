"""Local read-only report. No remote assets or external callbacks."""
from verify_returns_v40 import X, M, METHODS, check, sha, guard, external_output_lock, read, write, now
from pathlib import Path
from tempfile import TemporaryDirectory
from collections import Counter
import csv,math
CODE=Path(__file__).resolve()
Y=X/'独立复算-389ae5abf048'
Z=X/'归因-c4cfe628db36'
target=X/('报告-'+sha(CODE)[:12])

def rows(path):
    with path.open() as f:return list(csv.DictReader(f))
def report(td):
    pins={}
    for p in [X/'运行回执.json',Y/'复验.json',Z/'归因.json']:
        pins[str(p)]=sha(p)
        for name,h in read(p)['files'].items():
            check(sha(p.parent/name)==h,name)
    data={a['method']:a for a in read(Y/'复验.json')['methods']}
    tails={a[0]:a[1:] for a in read(Z/'归因.json')['results']}
    annual=rows(Z/'年度归因.csv')
    large=[a for a in rows(Z/'榜内待核.csv') if a['method']=='down_r' and a['price_r'] and float(a['price_r'])>=.5]
    ref=Counter((a['cmp1'],a['cmp2']) for a in large)
    agree=sum(n for (a,b),n in ref.items() if a in ('1','2') and b in ('1','2'))
    check(len(large)==88 and agree==23 and ref['4','4']==65,'reversal')
    with (td/'反转大涨复核.csv').open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(large[0]))
        w.writeheader()
        w.writerows(large)
    def num(x):
        return f'<td class="{"pos" if x>0 else "neg"}">{x*100:+.3f}</td>'
    def grid(headers,body):
        return '<div><table><thead><tr>'+''.join('<th>'+s+'</th>' for s in headers.split())+'</tr></thead><tbody>'+''.join('<tr>'+s+'</tr>' for s in body)+'</tbody></table></div>'
    main=[]; years=[]; stress=[]
    for k,label in METHODS.items():
        a=data[k]
        t=tails[k]
        check(abs(a['known_diff']-t[2])<1e-12,'sum')
        title='<td>'+label+(' · 月' if k in ('cm','cg','eq') else ' · 日')+'</td>'
        main.append(title+f"<td>{a['full_top_mean']:+.3%}</td><td>{a['full_top']}/{a['periods']}</td><td>{a['known']:,}/{a['seats']:,}</td>"+num(a['known_diff'])+num(a['median_diff'])+f"<td>{a['wins']}/{a['pairs']}</td>")
        parts=sorted([r for r in annual if r['method']==k],key=lambda x:x['yr'])
        check(len(parts)==6 and abs(sum(float(x['gap'])*int(x['periods']) for x in parts)/a['periods']-t[2])<1e-12,'years')
        years.append(title+''.join(num(float(x['gap'])) for x in parts))
        stress.append(title+num(t[3])+num(t[4])+num(t[5])+f"<td>±{100*a['gap_effect_10pct']:.3f}</td><td>{100*a['cost_10bps']:.3f} / {100*a['cost_25bps']:.3f}</td>")
    html="""<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>五榜历史表现 · V4.0</title>
<style>body{font:16px/1.75 system-ui;color:#172e42;background:#f5f7f8;margin:0}main{max-width:1100px;margin:auto;padding:4vw}h1{font-size:clamp(26px,4vw,40px);margin:.3em 0}h2{font-size:21px;margin:2em 0 .45em}header{border-bottom:2px solid #326760;padding-bottom:1em}small,a,.pos{color:#06665c}.neg{color:#9b432a}div{overflow:auto;background:white;border:1px solid #dfe6e9;border-radius:10px}table{border-collapse:collapse;min-width:100%;font:15px/1.55 system-ui;font-variant-numeric:tabular-nums}th,td{text-align:right;white-space:nowrap;padding:12px;border-bottom:1px solid #e6eced}td:first-child,th:first-child{text-align:left;font-weight:600}th{background:#e5edee}p{max-width:62em}a{margin-right:1em}aside{padding:1em 1.3em;background:#fff4d9;border-left:4px solid #b97824}</style>
<main><header><small>量化研究　/　V4.0　/　2015–2020 开发段　/　仅限研究</small>
<h1>五种选股方法的历史表现</h1><p>短线反转是唯一平均已知贡献差为正的方法，但正值集中在少数大幅上涨的股票。五种方法都还缺少认定有效的证据。</p></header>
<h2>每次选出 20 只，之后平均涨跌多少？</h2>
<p>长线每月一次，短线每天一次。用拆股调整后的开盘价计算，不含分红和交易费。第一列涨跌仅使用本榜 20 只价格齐全的期次，各榜日期不同。最后一列要求同期整个可评分池也齐全。</p>"""
    html+=grid('方法 前20平均涨跌 完整期/总期 有价席位/总席位 平均贡献差 中位贡献差 胜出/可比期',main)
    html+='<p>贡献差以百分点计。每期前 20 的已知涨跌合计除以 20，减去同一可评分池已知涨跌合计除以原池数量。所有期次等权。未核部分仍然未知，贡献差不能当成完整超额收益。长线同池只含两项都能评分的证券。</p>'
    html+='<aside>64,520 个入榜席位中有 419 个缺少可用价格或存在待核事件。对照池中也有缺口，两侧均完整的只有 2 个月和 3 个交易日。不能根据这几期推断胜率。</aside><h2>表现能否持续？</h2><p>按信号年份统计每期平均已知贡献差，单位为百分点。</p>'
    html+=grid('方法 2015 2016 2017 2018 2019 2020',years)
    html+='<h2>哪些股票影响了结果？</h2><p>把平均贡献差拆成三部分。大涨和大跌按持有期涨跌幅至少 50% 统计。这个分界仅用于事后解释，名单没有变化。以下均为百分点。</p>'
    html+=grid('方法 大涨部分 大跌部分 其余部分 缺口压力 费用拖累估计',stress)
    html+='<p>反转出现 88 个单日大涨席位，涉及 68 个证券编号。23 个席位的两端同码参照差异均不超过 1%，其余 65 个缺少参照。优先核实这些价格、公司行动和交易可行性。</p><p>缺口压力假设每个未知涨跌在 ±10% 内，显示按权重差计算的最大偏移，真实损失可更大。费用按名单进出、首尾建仓清仓，假设单边 10 / 25 基点，仅估算前 20 的费用，不含权重漂移和基准费用。</p>'
    html+='<h2>怎样复核？</h2><p>长线月末收盘后锁定，从下月首个交易日开盘到再下月首个交易日开盘。短线在观察日的下一交易日收盘后锁定，随后从下一次开盘持有至再下一次开盘。全部观察终点不晚于 2020 年末。历史资格、实际收件时点、退市权益、开盘成交与独立样本仍需分别核验。</p>'
    for p,t in [(X/'逐期对照.csv','逐期对照'),(X/'前20逐股.csv','逐股明细'),(X/'分段对照.csv','分段统计'),(Y/'五榜历史诊断.md','核算说明'),(Z/'榜内待核.csv','榜内缺口与异常'),(target/'反转大涨复核.csv','88 个大涨席位')]:
        html+=f'<a href="{p.relative_to(target,walk_up=True)}">{t}</a>'
    html+='</main></html>'
    (td/'五榜历史表现.html').write_text(html)
    (td/CODE.name).write_bytes(CODE.read_bytes())
    write(td/'报告.json',dict(pins=pins,at=now(),files={p.name:sha(p) for p in td.iterdir()}))

if __name__=='__main__':
    guard(target)
    with external_output_lock(M/'V4.0.lock'):
        if not target.exists():
            with TemporaryDirectory(dir=X) as tmp:
                report(Path(tmp))
                Path(tmp).rename(target)
        check(all(sha(target/k)==v for k,v in read(target/'报告.json')['files'].items()),'readback')
        print(target)
