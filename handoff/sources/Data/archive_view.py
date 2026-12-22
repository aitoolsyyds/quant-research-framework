"""Offline-only, no script, no third-party assets. No raw prices, no simulated portfolios."""
from html import escape as h
from decimal import Decimal
def panel(row,lane):
    m=row['lines'][lane]
    islong=lane=='long'
    first,last=m['input_sessions'][0],m['input_sessions'][-1]
    description=('前 1 个月末收盘价 ÷ 前 12 个月末收盘价 − 1' if islong else '观察日收盘价 ÷ 前 10 个交易日收盘价 − 1')
    basis=('包含拆股、股利和分拆调整' if islong else '按拆股与股票股利调整，不含现金股利和分拆调整')
    label='长线 · 12–1 月动量' if islong else '短线 · 10 日 ROC'
    dates=''.join('<li>'+d+'</li>' for d in m['input_sessions'])
    entries=''.join(f'<span>{k} {n}</span>' for k,n in [('分红记录',m['observed_events'].get('cash_distribution',0)),('拆股记录',m['observed_events'].get('split',0))])
    value=Decimal(m['snapshot_ratio'])*100
    return f'''<article><div class="label">{label}</div>
    <div class="figure"><b>{value:+.4f}%</b><small>存档公式值</small></div>
    <p>{description}</p><div class="basis"><code>{h(m["basis"])}</code>　{basis}</div>
    <div class="range"><time>{first}</time><i></i><time>{last}</time></div>
    <p class="small">{len(m["input_sessions"])} 个{"月末" if islong else "交易日"}均有完整日线和正成交量。</p>
    <details><summary>查看时钟和逐日依据</summary><dl>
    <dt>观察日</dt><dd>{m["observation"]}</dd><dt>计划锁定</dt><dd>{m["planned_lock"]}</dd>
    <dt>存档取得</dt><dd>{m["archive_fetched"]}</dd>
    <dt>时间限制</dt><dd>当年首次收件和首次公开均待核。计划时钟不代表信号已产生。</dd>
    <dt>原始比率</dt><dd>{m["snapshot_ratio"]}，显示时乘以 100 转为百分数。</dd>
    <dt>版本比较</dt><dd>两版快照对应日线相同。{m["updates_after_lock"]} 个日期的更新时间标记晚于计划锁定。</dd>
    <dt>公司行动</dt><dd class="facts">{entries}</dd></dl>
    <p class="small">按窗口起点至锁定日核对供应商事件。记录数为零不能证明没有事件。没有把分红另加到价格上。</p>
    <ul>{dates}</ul><p>公式版本<br><code>{h(m["version"])}</code></p>
    <p>日线摘要<br><code>{m["sha256_input_rows"]}</code></p>
    <p>事件摘要<br><code>{m["sha256_event_rows"]}</code></p></details></article>'''
def render(rows,scope):
    page='''<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="referrer" content="no-referrer"><meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'">
<title>长短线公式核对 · 2020 存档</title><style>
*{box-sizing:border-box}:root{--ink:#102c3f;--sub:#415c6c;--green:#006450;--edge:#d2dfdc;--wash:#eaf4ef}
body{margin:0;color:var(--ink);background:#f4f7f5;font:16px/1.65 system-ui,"Microsoft YaHei",sans-serif;font-variant-numeric:tabular-nums}
main{max-width:1080px;margin:auto;padding:28px 28px 52px}
header,nav,.figure,.range,.facts,h2{display:flex;align-items:center;flex-wrap:wrap;gap:9px 20px}
header{justify-content:space-between;padding-bottom:15px;border-bottom:1px solid #acbfb8;color:var(--green);font-weight:630}
nav{margin:18px 0}h1{font-size:clamp(29px,4vw,42px);line-height:1.3;letter-spacing:-1px;margin:30px 0 12px}p{margin:10px 0}
.notice{padding:16px 20px;background:#fff0d5;color:#6c4300;border-left:4px solid #ae7010;margin:18px 0}
a,summary{color:var(--green);text-underline-offset:4px}summary{cursor:pointer;font-weight:600}summary:focus-visible,a:focus-visible{outline:3px solid #ab6f19;outline-offset:4px}
section{margin:30px 0 40px}h2{margin:0;line-height:1.4;font-size:28px}small{font-size:15px;font-weight:500;color:var(--sub)}
.grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:18px;align-items:start}
article{min-width:0;background:white;border-radius:13px;border:1px solid var(--edge);padding:22px}
.label{font-weight:630;color:var(--green)}.figure b{font-size:clamp(26px,3.5vw,36px);letter-spacing:-1px}
.basis{background:var(--wash);padding:10px 14px;border-radius:6px;font-size:14px;min-height:66px}
.range{margin:20px 0 0;gap:6px 13px;font-size:15px}.range i{flex:1;background:#88a9a0;height:2px}
.small,footer{font-size:15px;color:var(--sub)}details{border-top:1px solid var(--edge);padding-top:12px;margin-top:15px}
dl{display:grid;grid-template-columns:90px 1fr;gap:8px}dt{color:var(--sub)}dd{margin:0;min-width:0;overflow-wrap:anywhere}
ul{list-style:none;display:grid;grid-template-columns:repeat(auto-fit,minmax(95px,1fr));gap:5px;margin:16px 0;padding:0}
li{background:#f0f4f3;text-align:center;padding:3px;font-size:14px}code{font-size:13px;overflow-wrap:anywhere}
footer{padding:16px 0;border-top:1px solid #afc2bc}
@media(max-width:760px){.grid{grid-template-columns:minmax(0,1fr)}main{padding:18px 14px}article{padding:17px}.basis{min-height:0}}
</style></head><body><main><header><span>量化研究 &nbsp; / &nbsp; 个人本机</span><span>开发段 · 2020 存档</span></header>
<h1>同一家公司，两种价格口径</h1>
<p>用已核原报的两家公司检查计算。每个比率均以存档行情复算并对照原公式，正负号只表示窗口两端价格变化。公司按字母排列。</p>
<p class="notice"><strong>历史数据核对 · 无推荐用途</strong>　尚不能证明当时的连续普通股资格、首次公开和实际收件。两线均未发布信号，波动风险未知，续持和退出均待核。这里的公式值不能用于当前决策。</p>
<nav aria-label="跳转"><a href="#AAPL">苹果 AAPL</a><a href="#MSFT">微软 MSFT</a><a href="#scope">范围与版本</a></nav>'''
    for row in rows:
        page+=f'''<section id="{row["symbol"]}"><h2>{row["symbol"]}<small>{h(row['issuer'])}</small></h2>
        <p class="small">原始申报 {row["sec_reference"]}　·　SEC 封面普通股与供应商证券键已核对</p>
        <div class="grid">{panel(row,'long')}{panel(row,'short')}</div></section>'''
    page+=f'''<footer id="scope"><b>仅限订阅有效期间由订阅人本人在本机作非职业研究</b>
    <p><a href="https://sharadar.com/" rel="noreferrer noopener">Data from Sharadar.com</a> · 快照 20261213-r1。个人用途于 {scope["verified_on"]} 确认。请勿共享、上传或公开。订阅或用途改变时停止使用并重新核验。</p>
    <p>这里选定的是两份存档核对对象，未从历史候选池按分数筛选。没有计算入场后的收益、组合表现或命中率。原始价格、完整行情序列和交易建议均未随页提供。</p>
    <p>本页为静态版本。外部链接请使用项目指定的浏览器 Profile。原件、程序和输入摘要见所在目录 manifest.json。存档核对不能替代实时资格或方法有效性验证。</p></footer></main></body></html>'''
    return page.encode()
