"""Read only the two frozen trial snapshots. Join financial alerts without changing eligibility or ranks."""
import csv, gzip, os
from html import escape
from collections import Counter,defaultdict
from tempfile import TemporaryDirectory
from status_filings_v321 import RAW,PLAN,PROOF,CURRENT,STATUS,REG,OUT,seats,rows,verify_doc
from status_extend_v321 import REPORT as PLUS
from status_later_v321 import LIST,RESULT
from status_normal_v321 import REPORT as NORMAL
from status_exhibit_v321 import EX
from class_watch_v321 import LABELS
from review_amounts import clean
from trial_v32 import bind,record
from research_gp_replay import CAL
from pathlib import Path
from datetime import datetime,timedelta
from zoneinfo import ZoneInfo
from center import M,guard,read,write,sha,check,external_output_lock
SCRIPT=Path(__file__).resolve()
DEST=OUT/('席位核对-'+sha(SCRIPT)[:12])
REPORT=DEST/'复核.json'
PIN={
    PLAN:'983f411954f08dd221904ca722487b5ff0d96d32056e24c6b4766654cb548925',
    PROOF:'89f5377ee3d34ee38b31736c67d574bac756ba15cc8e4a5b191b991809e1ffde',
    PLUS:'81b333613e6c282dd3fba8f621014cfaaa4094cac718e17bcdaabd70df7d6907',
    LIST:'5f183f4ce5a567858862f762448657d351b8e7b7c393c6af37d0d542b2848253',
    RESULT:'34143c74841fedb6c93116dd5644ae77c73fefd33c5cd99a084c87e235cd1105',
    NORMAL:'7064366abfc306615f7bbfed9fee4d02e092537d49a472f76960639e3af6dcc3',
    EX:'15cecd06c3e578752289d58cb3fc0fcd9d0efd174e53a607d2ded3912ae90db9',
    CAL:'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14'}
NOTES={
'NWTG':'股东权益未达标。已申请听证，原定 11 月 12 日举行，结果待查。',
'ATER':'最低买价整改期至 2027-03-01，未核实整改结果。',
'PRSO':'最低买价整改期至 2027-01-19，未核实整改结果。',
'SPWR':'三季度报告迟交。2027-01-22 是向交易所提交整改计划的期限。',
'AUID':'股东权益整改获延期至 2027-02-15，最低买价期限另为 2027-02-23。',
'MGRX':'最低买价第二段整改期至 2027-02-01。须跟进最终结果。',
'ESLA':'最低买价与上市证券市值分别待整改，期限为 2027-02-16、03-01。',
'FBLG':'已申请听证。股东权益及最低买价问题仍待裁决。12 月 14 日修订公告另提示治理风险。',
'BOXL':'11 月称拟申请听证，若未及时申请可能于 11 月 30 日停牌。12 月公告仍提示听证风险，结果待核。',
'OBAI':'11 月已披露最低买价恢复合规。公众持股市值及上市证券市值仍待核，原期限 2027-01-11。',
'RIME':'买价整改原期限 12 月 14 日已过。虽披露十股并一股，仍需交易所合规结论。',
'NCPL':'最低买价问题已结。延迟报告获例外安排，须在 2027-02-09 或之前补交。',
'NXAT':'11 月称拟上诉。若未在 11 月 18 日前按期申请，原定 11 月 20 日停牌。实际申请及停复牌待核。',
'OLOX':'最低买价未达标，公司表示拟申请听证。申请和结果待核。',
'UPLD':'拟自愿退市。预计 12 月 18 日左右提交 Form 25、24 日最后交易、28 日左右生效。可变更，场外报价未落实。',
'PPCB':'10 月披露买价问题及上诉意向。11 月 17 日目录由 D 转 N，具体裁决未核实。',
'TRNR':'11 月 27 日披露审计委员会仅两人，已通知交易所。补任及合规结论待核。'}
ANCHORS="""NWTG|11-12|requested a hearing before a Nasdaq Hearings Panel|November 12, 2026|Stockholders’ Equity Requirement
ATER|11-16|March 1, 2027
PRSO|11-13|January 19, 2027
SPWR|11-27|January 22, 2027
AUID|11-12|February 15, 2027|February 23, 2027
MGRX|11-16|February 1, 2027|additional 180 calendar day compliance period
ESLA|11-16|February 16, 2027|March 1, 2027
FBLG|11-30|timely requested a hearing
FBLG|12-08|Additional Staff Determination
FBLG|12-14|even while our existing appeal is pending
BOXL|11-20|intends to timely request a hearing|November 30, 2026
BOXL|12-02|outcome of the Company's hearing
OBAI|07-16|January 11, 2027|publicly held shares|market value of listed securities
OBAI|11-02|regained compliance with the Bid Price Requirement
RIME|11-16|December 14, 2026
RIME|11-20|1-for-10 ratio
NCPL|10-14|regained compliance with Nasdaq Listing Rule 5550(a)(2)
NCPL|11-09|on or before February 9, 2027
NXAT|11-17|Staff Delisting Determination|November 18, 2026|November 20, 2026|plans to appeal
OLOX|12-11|intends to timely request a hearing
UPLD|12-09|December 18, 2026|December 24, 2026|December 28, 2026|OTCQB
PPCB|10-29|intends to request this appeal|Bid Price Requirement
TRNR|11-27|two members|5605(c)(2)(A)|notified The Nasdaq Stock Market"""
def key(r):return r['信号日'],r['永久ID'],r['代码']
def table(p,items):
    with p.open('x',encoding='utf-8-sig',newline='') as h:
        w=csv.DictWriter(h,fieldnames=list(items[0]))
        w.writeheader()
        w.writerows(items)
def source(pins):
    for p,h in PIN.items():bind(p,h,pins)
    docs={}
    for index,receipts in [(PLAN,PROOF),(LIST,RESULT)]:
        data=read(receipts)
        check(data['plan']==PIN[index] and len(data['files'])==len(read(index)['filings']),'inputs')
        for f in read(index)['filings']:
            docs[f['path']]=dict(f,file=data['files'][f['path']])
    for q in (PLUS,NORMAL,EX):
        for f in read(q)['docs'].values():docs[f['path']]=f
    check(len(docs)==144,'distinct')
    for rel,f in docs.items():
        check(verify_doc(rel)==f['file'],'receipt')
    chosen=defaultdict(list)
    for line in ANCHORS.splitlines():
        s,d,*need=line.split('|')
        matches=[r for r in docs.values() if r['symbol']==s and r['filed']=='2026-'+d and
                 all(k.lower() in clean((RAW/r['path']).read_text(errors='replace')).lower() for k in need)]
        check(len(matches)==1,'anchor '+s+' '+d)
        chosen[s].append(matches[0]['path'])
    check(set(chosen)==NOTES.keys(),'notes')
    return docs,chosen
def timing():
    with gzip.open(CAL,'rt') as h: days={r['session_date']:r for r in csv.DictReader(h)}
    start='2026-12-15'
    tail=sorted(d for d in days if d>start)
    eastern=ZoneInfo('America/New_York')
    cutoff=datetime.fromisoformat(days[tail[0]]['close'])+timedelta(seconds=1)
    check(cutoff.isoformat()=='2026-12-16T21:00:01+00:00' and len(tail)==11,'calendar')
    windows=[]
    for n in [1,5,10,20]:
        end=tail[1+n] if 1+n<len(tail) else ''
        windows.append(dict(观察交易日数=n,信号日=start,截止UTC=cutoff.isoformat(),起点开盘纽约=datetime.fromisoformat(days[tail[1]]['open']).astimezone(eastern).isoformat(),
            终点开盘纽约=datetime.fromisoformat(days[end]['open']).astimezone(eastern).isoformat() if end else '',
            UPLD计划影响={1:'拟提交日，跟踪实际交易',5:'预计末日开盘，须核实是否成交'}.get(n,'超过本版日历及预计末日，须查延续场所或终止结算')))
    return windows
def assemble(pins):
    boards=read(CURRENT)
    top=rows(CURRENT.parent/'逐席风险与依据.csv')
    reg={key(r):r['CIK'] for r in rows(REG.parent/'全池登记线索.csv')}
    data={key(a):dict(a,CIK=reg[key(a)]) for a in rows(STATUS.parent/'全池状态.csv')}
    for name,h in boards['files'].items():bind(CURRENT.parent/name,h,pins)
    for v,title in LABELS.items():
        rs=rows(CURRENT.parent/(v+'.csv'))
        cov=boards['coverage'][v]
        check(len(rs)==cov['pool'] and sum(bool(x['名次']) for x in rs)==cov['scored'],'counts')
        for a in data.values():a[title]=''
        for r in rs:
            a=data[key(r)]
            a[title]=r['名次'] or '未评分'
        check([(key(x),x['名次']) for x in rs[:20]]==[(key(x),x['名次']) for x in top if x['榜单']==title],v)
    return top,data
def link(path,label):
    return '<a href="'+escape(os.path.relpath(path,DEST))+'">'+escape(label)+'</a>'
def page(top,chosen,docs):
    out=['''<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>五榜 · 交易所提示核对</title>
<style>body{background:#f3f5f7;color:#152d38;font:16px/1.65 system-ui;max-width:1190px;margin:0 auto;padding:24px}a{color:#006867;text-underline-offset:3px}h1,h2{line-height:1.35}h2{margin:36px 0 6px}article,header{background:white;border:1px solid #d8e1e3;border-radius:12px;padding:18px;margin:16px 0}nav{display:flex;gap:14px;flex-wrap:wrap}small,summary{color:#4c6273;font-size:13px}summary{cursor:pointer}table{width:100%;border-collapse:collapse;min-width:760px;text-align:left;font-size:15px;font-variant-numeric:tabular-nums}section{overflow:auto}td,th{padding:12px 9px;border-bottom:1px solid #dde5ea;vertical-align:top}th{background:#183949;color:#fff}td:first-child{width:5%}td:nth-child(2){width:23%}td:nth-child(3){width:17%}td:nth-child(4){width:16%}.alert{background:#fffaed}.alert b{color:#8c4407}strong{color:#086761}small{display:block}p{max-width:82ch}a:hover{color:#8c4407}</style>
<header id="top"><strong>V3.2.1　/　07T　/　研究试排 C</strong><h1>五榜前 20 · 交易所提示核对</h1>
<p>长线信号日 2026-11-30，短线信号日 2026-12-15。短线为 12 月 16 日 21:00:01 UTC 截止前的快照。目录状态采用原日期，补查公告只作事后核对。不可据此判断当时能买卖、历史有效或正式放行。</p>
<p><b>100 个席位，95 个证券日。</b> 13 席 D（持续上市要求未满足），2 席 E（申报逾期）。85 席 N 中另有 PPCB、TRNR 两份上市事项需要解释。交易所代码和研究数据等级分列。未用提示改变名次。</p><nav>''']
    for v,title in LABELS.items():out.append(f'<a href="#{v}">{title}</a>')
    out.append('</nav><p>'+ ' · '.join([link(CURRENT.parent/'五榜与风险.html','原榜与评分依据')]+[link(DEST/(n+'.csv'),n) for n in ['逐席核对','全池与名次','原件索引','短线观察日历']])+'</p></header>')
    out.append('''<article><strong>先看交易连续性</strong><p>短线反转第 20 名 UPLD 计划自愿退市。按已定规则从 12 月 17 日开盘起算，1 日、5 日终点为 18 日、24 日开盘。后者与预计最后交易日重合。10 日、20 日终点超出本版日历，场所和结算待核。没有读取后续价格。</p>
<small>未获取完整停复牌记录。N 仅指目录财务状态正常。补查覆盖所列申报，原件及时间见索引。SEC 接收时间与本机取件时间分开。原始年报直接核实子集用于毛利榜，等权在两项交集内重算百分位。NATR14 仅提示风险，空缺不作零值。</small></article>''')
    for v,title in LABELS.items():
        group=[r for r in top if r['榜单']==title]
        c=read(CURRENT)['coverage'][v]
        out.append(f'<h2 id="{v}">{title}</h2><p>{group[0]["信号日"]}　已评分 {c["scored"]:,} / {c["pool"]:,}　'+link(CURRENT.parent/(v+'.csv'),'全榜及未评分原因')+'　<a href="#top">返回目录</a></p>')
        out.append('<section><table><thead><tr><th>名次</th><th>证券</th><th>得分与原值</th><th>NATR14</th><th>目录状态与申报核对</th></tr></thead><tbody>')
        for r in group:
            s=r['代码']
            info=r['事项']
            raw=''.join('<small>'+name+' '+escape(r[f])+'%</small>' for name,f in [('涨跌幅','涨跌幅%'),('毛利资产比','毛利资产比%')] if r[f])
            risk=escape(r['NATR14%'])+'%' if r['NATR14%'] else '未知'
            refs=' '.join(link(RAW/a,docs[a]['filed'][5:]+' '+docs[a]['form']) for a in chosen.get(s,[]) if r['信号日']>=docs[a]['filed'])
            css='alert' if info else ''
            detail=escape(info or '未列专项提示，交易状态未核全。')
            out.append(f"""<tr class="{css}"><td>{r['名次']}</td><td><b>{escape(s)}</b><small>{escape(r['证券名称'])}</small><small>{escape(r['永久ID'])}</small></td>
<td>{float(r['百分位得分']):.2f}{raw}<details><summary>入榜依据</summary>{escape(r['入榜依据'])}</details></td>
<td>{risk}<small>{escape(r['风险核验'])}</small></td><td><b>{r['交易所状态']}</b>　{detail}<small>{refs}</small></td></tr>""")
        out.append('</tbody></table></section>')
    return ''.join(out)+'</html>'
def main():
    pins,flagged=seats()
    guard(DEST,3<<30)
    docs,chosen=source(pins)
    top,data=assemble(pins)
    windows=timing()
    by_symbol={r['代码']:key(r) for r in top if r['代码'] in NOTES}
    check(len({key(r) for r in top if r['代码'] in NOTES})==len(NOTES),'unique symbol within scope')
    for ident,a in data.items():
        s=a['代码']
        a['事项']=NOTES[s] if by_symbol.get(s)==ident else ''
        a['正式可交易性']='待核'
    for r in top:
        a=data[key(r)]
        s=r['代码']
        check(a['状态']==r['交易所状态'] and a['目录时间']==r['目录时间'],'status')
        r.update({k:a[k] for k in ('CIK','事项','变动日','原状态','新状态','正式可交易性')})
        if s=='CODX':r['事项']='曾有停牌及重新加入目录记录。场所连续性及拆股调整需核实。'
        r['依据文件']=' | '.join(chosen.get(s,[]))
    idx=[]
    for rel,f in sorted(docs.items()):
        s=f['symbol']
        keys={key(r) for r in top if r['代码']==s}
        check(len(keys)==1,'issuer')
        ident=next(iter(keys))
        a=data[ident]
        check(int(a['CIK'])==int(rel.split('/')[0]) and f['filed']<=ident[0],'mapping')
        idx.append(dict(信号日=ident[0],永久ID=ident[1],代码=s,CIK=a['CIK'],类型=f['form'],申报日=f['filed'],SEC接收UTC=f['accepted'],
          本机取件UTC=f['file']['at'],申报号=f.get('accession',f.get('acc')),原件=rel,链接='https://www.sec.gov/Archives/edgar/data/'+rel,
          本地路径=str(RAW/rel),摘要=f['file']['sha256'],回执摘要=f['file']['receipt'],逐席引用='是' if rel in chosen.get(s,[]) else '否'))
    with TemporaryDirectory(dir=OUT) as tmp:
        stage=Path(tmp)
        for n,ls in [('逐席核对',top),('全池与名次',list(data.values())),('原件索引',idx),('短线观察日历',windows)]:table(stage/(n+'.csv'),ls)
        (stage/'五榜与公告.html').write_text(page(top,chosen,docs),encoding='utf-8')
        hashes={p.name:sha(p) for p in sorted(stage.iterdir())}
        proof=dict(stage='03',code=sha(SCRIPT),pins=pins,files=hashes,docs=len(docs),cited=sum(map(len,chosen.values())),pool=len(data),seats=len(top),
          unique=len(set(map(key,top))),flags=dict(Counter(r['交易所状态'] for r in top)),formal=False,returns_read=False,grade='C',
          scope='只对两期试排作事后登记，未核全盘中、停复牌、交易场所和许可。公告不改变分数、排序或资格。')
        write(stage/REPORT.name,proof)
        if not DEST.exists():stage.rename(DEST)
        check(read(REPORT)==proof and all(sha(DEST/k)==v for k,v in hashes.items()),'readback')
    record('03',REPORT)
    print(REPORT,sha(REPORT),proof['flags'],len(idx),proof['cited'])
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):main()
