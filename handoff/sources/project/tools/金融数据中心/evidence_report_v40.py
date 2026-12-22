"""Combine separately verified diagnostics without changing the original price cohort."""
from pathlib import Path
from tempfile import TemporaryDirectory
import re
from returns_v40 import check,guard,M,sha,write,now,read,external_output_lock,METHODS
from verify_returns_v40 import X
CODE=Path(__file__).resolve()
D=X/('补充诊断-'+sha(CODE)[:12])
S=X/'席位证据-9aa4feb875d9'
C=X/'分红情景-0c3bf0bfa5a4'
P=X/'压力测试-23f1c04fc33f'
H=X/'报告-7441ed6f8311'
def build(td):
    pins={}
    for p,h in [(S/'核对.json','16a5c2e24a841522a75e1fb30b3014ef354d4c9ec81028c4283dcdc148a884fc'),
                (C/'核对.json','0d56771f36dc61e08a720e6f579b16cf9e5ebbe7a7666a0b8f328435da96dada'),
                (P/'复验.json','54c9e0b44df4bc92a56cdffd6a070f5275dc83dcd03ae906a5c2c57543c3b7a7'),
                (H/'报告.json','0ba2713505c0044b79dba5ffea9fb94968dbd1ca1045a307b1c8a2b70a534455')]:
        check(sha(p)==h,p)
        pins[str(p)]=h
        for name,v in read(p)['files'].items():check(sha(p.parent/name)==v,name)
    c=read(C/'核对.json')
    p=read(P/'复验.json')
    s=read(S/'核对.json')
    costs={r[0]:r for r in p['pressures']}
    cash={r[0]:r for r in c['stats']}
    orig=(H/'五榜历史表现.html').read_text()
    style=orig[orig.index('<style>'):orig.index('</style>')+8]
    body='''<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>五榜验证 · 费用与分红</title>'''+style+'''<main><header><small>量化研究　/　V4.0　/　2015–2020 开发段　/　仅限个人研究</small>
    <h1>反转的优势经得起检验吗？</h1><p>暂时无法确认。短线反转的已知价格贡献差平均每天为 +0.211 个百分点。只看缺少第二来源开盘价的 65 个大涨席位，按它们在前 20 与基准中的权重差计算，贡献就达到 +0.205 个百分点。其余所有已知贡献合计约 +0.006 个百分点。</p></header>
    <h2>现金分红与交易费的影响</h2><p>每行比较前 20 和同一可评分池。数字是每期平均已知贡献差，单位为百分点。先加计可建模的现金分红，再对两侧的名单进出金额分别收取假设费用。原始席位、原始权重和所有缺口均保留。</p>
    <div><table><thead><tr><th>方法</th><th>价格</th><th>计入分红</th><th>加单边 0.10%</th><th>加单边 0.25%</th><th>加单边 0.50%</th><th>分红已建模 / 涉及席位</th></tr></thead><tbody>'''
    def cell(v):
        return f'<td class="{"pos" if v>0 else "neg"}">{100*v:+.3f}</td>'
    for k,label in METHODS.items():
        f=cash[k]
        a=costs[k]
        check(abs(f[-2]-a[1])<1e-12,k)
        stress=[f[-1]-(a[2]-a[3])*b/1e4 for b in (10,25,50)]
        check(all(abs(u-(a[j]+f[-1]-f[-2]))<1e-12 for u,j in zip(stress,(7,9,10))),'fee')
        body+=f'<tr><td>{label} · {"日" if k.endswith("_r") else "月"}</td>'+''.join(cell(v) for v in [a[1],f[-1],*stress])+f'<td>{f[2]}/{f[1]}</td></tr>'
    threshold=100*cash['down_r'][-1]/(costs['down_r'][2]-costs['down_r'][3])
    body+=f'''</tbody></table></div><p>假设两侧使用相同费率，反转在含分红情景下的已知贡献差约在单边 {threshold:.3f}% 时归零。实际费用仍未知。这里估计的是名单进出，包括首尾建仓与清仓，未模拟权重漂移、开盘价差、冲击、停牌和真实订单。</p>
    <aside>价格完整的成对样本只有 2 个月和 3 个交易日。五项都缺完整总回报和独立验证，不能解释为预测胜率、实际净收益或交易建议。</aside>
    <h2>88 个单日大涨席位</h2>
    <ul><li>查了持有期内的公司行动，并用原始收盘价和拆股调整收盘价核算调整倍率。未见拆股或倍率变化超过 1%。这只验证同一来源的内部一致性。</li>
    <li>23 个有 Kibot 同码开盘参照，两端差异均不超过 1%。另 65 个缺同码参照。88 个席位中，27 个在两端日期都有 FINRA 报送文件，20 个两日均有同码正报送量。报送量无法确认开盘报价或成交。</li>
    <li>42 个入场日的未复权收盘价低于 1 美元。仅用于事后解释，未据此改变选股。</li>
    <li>按锁定日前含当日 20 个交易日的收盘价乘成交量估算日均成交额。若单个席位成交 5,000 美元，47 个席位超过日均成交额的 1%，另 1 个缺完整历史。此为情景，不代表实际资金或可成交门槛。</li></ul>
    <h2>挂牌资格争议有没有决定结果？</h2>
    <p>使用开封前已有的三家公司暂缓评分情景。523,714 条短线原排序逐项一致，未改动原样本。反转榜 93 个席位变化，贡献差从 +0.211 变为 +0.213 个百分点。追涨榜 61 个席位变化，从 −0.105 变为 −0.109 个百分点。这一情景不排除其他资格问题。</p>
    <h2>哪些数字仍待核实？</h2>
    <p>共 16,329 条当期同池现金事件记录。14,042 条在退出日仅计现金，2,178 条在期间按除息日收盘再投，109 条因缺价、同窗拆股或收盘依据不足未估。按供应商事件日与拆股调整单位一致的假设计算，尚未独立确认支付权、币种和最终结算。尚有 419 个入榜价格缺口及其他基准缺口。</p><p>原始历史诊断、复算表和分项依据都可回查。各项压力情景不修改预注册标准。</p>'''
    for file,label in [(H/'五榜历史表现.html','原始五榜'),(S/'大涨88.csv','大涨逐股'),(S/'缺口419.csv','价格缺口'),(P/'场所情景逐日.csv','挂牌情景'),(P/'逐期名单换手.csv','名单换手'),(C/'逐笔分红.csv','逐笔分红'),(C/'逐期分红.csv','分红贡献')]:
        check(file.is_file(),file)
        body+=f'<a href="{file.relative_to(D,walk_up=True)}">{label}</a>'
    (td/'费用与分红.html').write_text(body+'</main></html>')
    (td/CODE.name).write_bytes(CODE.read_bytes())
    write(td/'回执.json',dict(at=now(),pins=pins,files={f.name:sha(f) for f in td.iterdir()},grade='C',formal=False))
if __name__=='__main__':
    guard(D)
    with external_output_lock(M/'V4.0.lock'):
        if not D.exists():
            with TemporaryDirectory(dir=X) as tmp:
                build(Path(tmp))
                Path(tmp).rename(D)
        doc=read(D/'回执.json')
        check(all(sha(D/k)==h for k,h in doc['files'].items()),'readback')
        page=(D/'费用与分红.html').read_text()
        links=re.findall('<a href="([^"]+)"',page)
        check(len(links)==7 and all((D/file).resolve().is_relative_to(X) and (D/file).is_file() for file in links),'links')
        print(D,sha(D/'回执.json'))
        print(re.sub('<[^>]*>',' ',page.split('<tbody>')[1].split('</tbody>')[0]))
