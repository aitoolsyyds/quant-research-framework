"""Standalone local view for two immutable public filing records, with no remote resources or script."""
from decimal import Decimal
from html import escape as esc
from datetime import datetime
def link(href,text):
    return f'<a rel="noreferrer noopener" referrerpolicy="no-referrer" href="{esc(href,quote=True)}">{esc(text)} ↗</a>'
def clock(t):
    return datetime.fromisoformat(t).isoformat(timespec='seconds',sep=' ')
def record(r):
    a=r['amounts']
    fn=lambda k:f"{a[k]['value']//1_000_000:,}"
    c=r['symbol']
    check=Decimal(r['arithmetic']['value'])*100
    progress=f'{check:.4f}'
    notes=f"封面另有 {r['other_notes_excluded']} 行债券。"
    if r['same_label_notes']:notes+=f"其中 {r['same_label_notes']} 行也使用 {c}。核对类别后已排除。"
    rows=[('营业收入','revenue'),('营业成本','cost'),('年度毛利','gp'),('期末总资产','assets'),('期末负债与权益','balance')]
    table=''.join(f'<tr><th scope="row">{label}</th><td>{fn(key)}</td><td><code>{esc(a[key]["tag"])}</code></td></tr>' for label,key in rows)
    return f'''<section id="{c}" aria-labelledby="{c}-heading">
    <div class="heading"><div><p class="eyebrow">NASDAQ &nbsp; / &nbsp; 普通股 · 申报封面</p>
    <h2 id="{c}-heading">{c}<small>{esc(r["issuer"])}</small></h2></div>
    <span class="date">财年截止 {r["end"]}</span></div>
    <p class="context">本财年从 {r["fiscal_start"]} 开始，编号 CIK {r["cik"]}。{notes}</p>
    <div class="financial"><div><span>年度毛利</span><b>{fn('gp')}</b></div>
    <div><span>期末总资产</span><b>{fn('assets')}</b></div>
    <div class="ratio"><span>毛利 / 总资产</span><b>{progress}%</b></div></div>
    <p class="unit">金额单位为百万美元。比率以同一份年报的期末总资产为分母。</p>
    <details><summary>查看金额复算和原始字段</summary><p>营业收入 {fn("revenue")} − 营业成本 {fn("cost")} = 毛利 {fn("gp")}。负债与权益合计 {fn("balance")}，与总资产一致。</p>
    <div class="scroll"><table><caption>合并报表 · 原件精度为百万美元</caption>
    <thead><tr><th>报表项目</th><th>金额</th><th>iXBRL 标签</th></tr></thead><tbody>{table}</tbody></table></div>
    <p>年度上下文 <code>{esc(a["gp"]["context"])}</code></p><p>期末上下文 <code>{esc(a["assets"]["context"])}</code></p>
    <p>普通股上下文 <code>{esc(r["cover_context"])}</code></p></details>
    <details><summary>核对受理时间、版本和来源</summary>
    <dl><dt>EDGAR 受理 · 纽约</dt><dd>{clock(r["accepted_ny"])}</dd>
    <dt>申报登记日</dt><dd>{r["filed"]}</dd>
    <dt>此份原件下载记录</dt><dd>{clock(r["archive_downloaded_at"])}</dd>
    <dt>首次公开 / 当年首收</dt><dd>均未核实</dd>
    <dt>版本</dt><dd>10-K 原报 · {r["accession"]}</dd>
    <dt>原件 SHA-256</dt><dd><code>{r["sha256"]}</code></dd></dl>
    <p>受理和登记可能跨日。存档能证明本地有这份文件，无法据此还原当年的首收时刻。修订版本需要单独核查。</p></details>
    <footer>{link(r["source"],"打开 SEC 年报")}{link(r["index"],"查看申报登记")}</footer>
    </section>'''
def render(plan,recs):
    page='''<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><meta name="referrer" content="no-referrer">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; base-uri 'none'; form-action 'none'; style-src 'unsafe-inline'">
<title>2020 年报核对 · Nasdaq 普通股研究</title>
<style>
:root{--ink:#152d3d;--soft:#425966;--green:#006252;--edge:#cddbd7;--light:#eef4f1}
*{box-sizing:border-box}body{margin:0;background:#f5f7f5;color:var(--ink);font:16px/1.7 system-ui,"Microsoft YaHei",sans-serif;font-variant-numeric:tabular-nums}
main{max-width:960px;padding:30px 24px 54px;margin:auto}header{padding-bottom:14px}
nav,.heading,footer,.mast{display:flex;align-items:center;gap:14px 23px;flex-wrap:wrap}.heading,.mast{justify-content:space-between}
.mast{padding-bottom:13px;border-bottom:1px solid #afc5be;color:var(--green);font-weight:650}
a{color:var(--green);text-underline-offset:4px}a:hover{text-decoration-thickness:2px}
h1{font-size:clamp(28px,4vw,42px);line-height:1.25;margin:26px 0 12px;letter-spacing:-1px}
p{margin:10px 0}nav{margin:20px 0 6px}h2{line-height:1.35;margin:6px 0 0;font-size:30px}small{display:block;font-size:16px;font-weight:500}
.context,.date,.unit,.about{color:var(--soft);font-size:15px}.eyebrow{margin:0;font-size:13px;letter-spacing:1px;color:var(--green);font-weight:700}
.notice{background:#fff2d8;color:#684616;border-left:4px solid #ab6f19;padding:14px 18px;margin:20px 0 0}
section{padding:26px 30px;margin:15px 0 24px;background:white;border:1px solid var(--edge);border-radius:14px}
.financial{display:grid;grid-template-columns:repeat(3,1fr);gap:10px;margin:20px 0 0}.financial>div{background:var(--light);padding:16px 18px;border-radius:8px}
.financial b{display:block;font-size:clamp(22px,3vw,30px);line-height:1.4}.financial .ratio{color:white;background:#11584e}
.unit{font-size:14px;margin:8px 0 16px}details{border-top:1px solid var(--edge)}summary{font-weight:600;padding:12px 0;cursor:pointer;color:var(--green)}
summary:focus-visible,a:focus-visible{outline:3px solid #ab6f19;outline-offset:4px}.scroll{overflow:auto}table{width:100%;text-align:left;border-collapse:collapse}
caption{text-align:left;color:var(--soft);font-size:14px}td,th{border-bottom:1px solid var(--edge);padding:7px 10px 7px 0}td:nth-child(2){text-align:right}
code{font-size:13px;overflow-wrap:anywhere}footer{border-top:1px solid var(--edge);padding-top:18px}
dl{display:grid;grid-template-columns:180px 1fr;gap:7px}dt{color:var(--soft)}dd{margin:0;min-width:0;overflow-wrap:anywhere}
@media(max-width:650px){main{padding:18px 12px}section{padding:20px 16px}.financial{grid-template-columns:repeat(2,1fr)}.financial>div{padding:12px}.financial .ratio{grid-column:1/-1}.financial .ratio b{display:inline;padding-left:15px}dl{display:block}dd{margin-bottom:9px}th,td{font-size:14px}td code{font-size:12px}}
@media print{body{background:white}section{break-inside:avoid}.financial .ratio{background:none;color:var(--ink)}}
</style></head><body><main><header><div class="mast"><span>量化研究 &nbsp; / &nbsp; 数据核对</span><span>SEC · FY 2020</span></div>
<h1>两份年报里的毛利与资产</h1>
<p>这里使用苹果和微软的真实 10-K 原件。展开任一公司可查同份报表的金额、复算、受理时间和原件摘要。两家财年结束日期不同，按代码排列。</p>
<p class="notice"><strong>仅供历史原件核对</strong>　两份封面各确认一个普通股类别，不能证明整个窗口持续符合资格。历史首次公开和当时首收待核。这里不发布排名、交易信号或续持退出判断。</p>
<nav aria-label="查看公司"><a href="#AAPL">苹果 AAPL</a><a href="#MSFT">微软 MSFT</a><a href="#limits">来源与范围</a></nav></header>'''
    page+=''.join(record(r) for r in recs)
    page+=f'''<div class="about" id="limits"><strong>来源与范围</strong>
    <p>样本固定为两份原始申报。财务金额和封面来自 SEC 公开申报，原件核对完成 2 / 2。合格股票池与信号数量均未知。下载日期、受理日期与首次公开时间分别记录。</p>
    <p>静态历史版本 · {plan['checked']} 核对。查看版本目录中的 manifest.json 可复核输入和代码。打开外部链接前请确认使用项目指定的浏览器 Profile。{link(plan['access_and_reuse'],'SEC 复用与公开时差说明')}</p></div></main></body></html>'''
    return page.encode()
