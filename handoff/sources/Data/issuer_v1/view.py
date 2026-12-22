"""Static inspection page. No code, embedded third-party assets, raw data connections or live status."""
from html import escape
from datetime import datetime
def ref(url,label):
    return '<a href="'+escape(url,quote=True)+'" rel="noopener noreferrer" referrerpolicy="no-referrer">'+escape(label)+'</a>'
def header():
    return """<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="referrer" content="no-referrer"><meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'">
<title>申报与权益日期核对 · 历史研究</title><style>
:root{--ink:#182e38;--muted:#465c68;--line:#ceddda;--accent:#075e55;--bg:#f3f6f3;--note:#774309}
*{box-sizing:border-box}body{margin:0;color:var(--ink);background:var(--bg);font:16px/1.68 "Segoe UI","Microsoft YaHei",system-ui,sans-serif;font-variant-numeric:tabular-nums}
main{width:min(1080px,96%);margin:auto;padding:28px 12px 52px}header{background:#0d393f;color:#fff;border-radius:14px;padding:clamp(18px,4vw,38px)}
header p{color:#d9f2ea;max-width:820px}h1{font-size:clamp(26px,4vw,42px);line-height:1.28;letter-spacing:.015em;margin:.28em 0}
h2{font-size:22px;margin:0 0 10px}h3{font-size:18px;margin:18px 0 8px}p{margin:.48em 0}nav{display:flex;gap:18px;flex-wrap:wrap;padding:14px 4px}
section{margin:0 0 20px;padding:clamp(14px,2vw,24px);background:#fff;border-radius:12px;border:1px solid var(--line)}
a{color:var(--accent);text-decoration:underline;text-underline-offset:4px}a:hover{color:#1738a0}
small,.sm,footer{color:var(--muted);font-size:14px}summary{font-weight:600;color:var(--accent);cursor:pointer;padding:8px 0}
:focus-visible{outline:3px solid #a95c0a;outline-offset:4px}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(220px,1fr));gap:14px}
.cell{background:#edf6f2;padding:14px 16px;border-radius:10px}.cell b{display:block;color:var(--accent);font-size:18px}
.notice{border-left:4px solid #b0772a;padding:10px 16px;margin:14px 0;background:#fff6e8;color:var(--note)}
.scroll{overflow:auto;margin:12px 0}table{width:100%;font-size:14px;text-align:left;white-space:nowrap;border-collapse:collapse}
caption{font-size:16px;text-align:left;font-weight:600;margin-bottom:6px}td,th{padding:9px 10px;border-bottom:1px solid var(--line)}th{background:#f2f6f7;color:#254857}
td:first-child{font-weight:600}code{font:13px/1.45 Consolas,monospace;overflow-wrap:anywhere}time{white-space:nowrap}details{border-top:1px solid var(--line);padding:3px 0}
strong{color:var(--accent)}.flag{color:var(--note);font-weight:650}li{margin:.4em 0}
@media print{body{background:white}main{width:100%;padding:0}td,th{padding:4px;font-size:11px}header{color:var(--ink);background:white;padding:0}header p{color:var(--muted)}nav{display:none}.scroll{overflow:visible}}
</style></head><body><main><header><div>本机研究　/　真实历史字段　/　2019—2020</div><h1>申报与权益日期核对</h1>
<p>从每笔股息的登记日查到计划支付日，回看拆股前后的每股口径，再按申报编号核对普通股身份。共两家公司，仅供核对字段。历史及当期信号均未发行。</p></header>
<nav aria-label="本页目录"><a href="#window">观察窗口</a><a href="#cash">股息与拆股</a><a href="#sec">证券与申报</a><a href="#limits">适用范围</a></nav>"""
def table(caption,heads,rows):
    return ('<div class="scroll" role="region" aria-label="'+escape(caption)+'" tabindex="0"><table><caption>'+escape(caption)+'</caption><thead><tr>'+
         ''.join('<th scope="col">'+escape(x)+'</th>' for x in heads)+'</tr></thead><tbody>'+
         ''.join('<tr>'+''.join('<td>'+c+'</td>' for c in row)+'</tr>' for row in rows)+'</tbody></table></div>')
def page(filings,events):
    split=next(e for e in events if e['kind']=='split')
    cash=[e for e in events if e['kind']=='cash']
    out=[header(),"""<section id="window"><h2>一个短线窗口，两种股息日期</h2>
<p class="sm">2020 年 11 月 11 日至 25 日的 11 个交易日。以下仅说明公司已经公布的日程，实际到账、持有资格与收益均未核实。</p>
<div class="grid"><div class="cell"><b>AAPL　11 月 12 日计划支付</b>11 月 9 日已经到登记日。仅因为支付日在窗口内就计入股息，可能把不属于持有人的款项计入。</div>
<div class="cell"><b>MSFT　11 月 18 日除息</b>发行人公告写明 11 月 19 日登记。计划支付日为 12 月 10 日，晚于 11 月 27 日的规则截止。</div></div>
<p class="notice">月度窗口取 2019 年 10 月至 2020 年 9 月的 12 个月末。10 月 30 日截止时，两家公司都已声明下一次分红。后续日期只按计划展示，不能回填为此前已经发生的事件。</p></section>""",
    '<section id="cash"><h2>股息与拆股</h2>',
    '<p>苹果将每 1 股拆为 4 股。登记日为 '+split['record']+'，年报记载实施日为 '+split['effected']+'，按拆股后股数交易的首日为 '+split['first_adjusted_trade']+'。见 '+ref(split['exhibit'],'7 月 30 日公告')+' 和 '+ref(next(r['source'] for r in filings if r['accession']==split['annual_accession']),'年度申报')+'。</p>',
    '<p class="sm">金额均为美元／股。苹果拆股前的单股股息除以 4，可与拆股后同一股数口径核对。微软按原每股金额。点击证券代码可查发行人资料。</p>']
    for ticker in ('AAPL','MSFT'):
        vals=[e for e in cash if e['symbol']==ticker]
        out.append(table(ticker+'　发行人日程',['来源','声明日','除息日','登记日','计划支付日','原每股金额','同股数口径'],[
             [ref(e['source'],ticker),e['declared'],e['issuer_ex_date'] or '<span class="flag">待核</span>',e['record'],e['payable'],
              e['nominal_usd_per_share'],e['normalized_usd_per_share']] for e in vals]))
    out.append("""<p>苹果的股息记录只列声明、登记和计划支付日。没有单独证明除息日的原件，未从登记日倒推。计划支付不代表到账。退市、退出对价和权益归属仍待核。</p></section>
<section id="sec"><h2>同一个代码，可能是不同证券</h2><p>10 份申报各定位到 1 个普通股上下文。排除其他 63 个债券上下文，其中有 15 个也写着 MSFT。以下只确认封面记录的交易所和类别，不推断两份申报之间每天都符合资格。</p>""")
    out.append(table('Nasdaq 普通股 · 受理时间采用纽约当地时间',['封面','类别','财季末','申报日','受理时间','正文核对','债券排除','索引'],[
        [ref(r['source'],r['symbol']),r['form'],r['period_end'],r['filed']+(' *' if r['filing_date_conflict'] else ''),
         datetime.fromisoformat(r['accepted_ny']).strftime('%Y-%m-%d %H:%M:%S %z'),
         '本机原文' if r['original_check']['scope']=='local_inline_xbrl' else '公开页字段',str(r['other_note_contexts']),ref(r['index'],'EDGAR')] for r in filings]))
    out.append("""<p class="notice">* 微软 2020 年 10-K 的申报日以 EDGAR 原索引 7 月 30 日为准。附注表另记 7 月 31 日，保留差异。苹果五份申报的财季末以原申报为准。附注表中对应日期为自然季末。</p>
<details><summary>核对每份申报的编号、时钟与上下文</summary><p>附注表受理时刻精确到分钟，和原索引相差 2 至 25 秒。二者都不能单独证明公众首次可见或本机首收。</p>""")
    for r in filings:
        out.append('<p><b>'+r['symbol']+'</b>　'+r['accession']+'　CIK '+r['cik']+'<br>附注表期间 '+r['archive_period']+'，受理时间 '+r['archive_accepted_ny']+'。<br><code>'+escape(r['context'])+'</code></p>')
    out.append("""</details></section><section id="limits"><h2>如何使用这份快照</h2>
<p>本机 2026 年核对记录。4 份本机正文可按摘要复核，另 6 份只核对公开页面字段。发行人原件、SEC 提取表与申报索引可能来自同一披露，不能当成多份独立的效用证据。</p>
<p>只供个人在本机核查。无当年首收、每日连续资格、独立历史排名、当期推荐、持仓或调度授权。无信号时，候选数和续持退出均为未知。</p>
<p>此页离线可读，不能感知撤回。使用前核对当前指针、本次清单及其原件。外部链接按项目约定在已核实的浏览器配置中手动打开。</p>
<p><a href="manifest.json">来源与版本</a>　<a href="filings.json">申报记录</a>　<a href="actions.json">权益日期</a></p></section>
<footer>02 MVP 数据与用途发布　·　真实历史字段核对　·　研究方法待验证</footer></main></body></html>""")
    return ''.join(out).encode()
