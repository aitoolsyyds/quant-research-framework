"""07T. Reconcile year labels against actual filing periods and preserve the frozen comparison."""
from issuer_gap_v321 import NOW,OUT as SOURCE,REPORT as INPUT,load,prepare,table,rows,task_check,csvfile,record,bind
from issuer_gap_v321 import M,guard,external_output_lock,check,sha,read,write,clock,CUTOFF
from trial_v32 import rank,display
from trial_risk_v32 import frame
from sec_snapshot import verify,RECEIPT
from settlement_index_check import PACKAGE,filings
from annual_primary_v32 import fourth_month
from collections import defaultdict,Counter
from datetime import datetime,date
from fractions import Fraction as F
from decimal import Decimal as D
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile
from html import escape
import json,re
CODE=Path(__file__).resolve()
OUT=SOURCE/('财年原件复排-'+sha(CODE)[:12])
REPORT=OUT/'财年复排.json'
DIGEST='ff0f5b7c09d20802775963dd1ed3039787554b4ca6e0f43bc0d53a4ba153b235'
import xml.etree.ElementTree as ET
from terminal_docs_v32 import RAW,verify_doc
def extract(p,cik,end):
    root=ET.parse(p)
    usd={u.get('id') for u in root.findall('.//{*}unit') if len(u)==1 and u.findtext('{*}measure','').endswith(':USD')}
    contexts={}
    for c in root.findall('.//{*}context'):
        if c.find('.//{*}segment') is not None or c.find('.//{*}scenario') is not None:continue
        if int(c.findtext('.//{*}identifier','0'))!=int(cik):continue
        if (c.findtext('.//{*}instant') or c.findtext('.//{*}endDate'))==end:
            contexts[c.get('id')]=c.findtext('.//{*}startDate','')
    meta=defaultdict(set)
    amounts=defaultdict(list)
    for x in root.iter():
        k=x.get('name','')
        cid=x.get('contextRef')
        if cid not in contexts:continue
        s=''.join(x.itertext()).replace('\u200b','').strip()
        if k in ['dei:DocumentFiscalYearFocus','dei:DocumentFiscalPeriodFocus','dei:DocumentType','dei:DocumentPeriodEndDate','dei:EntityCentralIndexKey']:
            meta[k.split(':')[1]].add(s)
        if k not in ('us-gaap:GrossProfit','us-gaap:Assets') or x.get('unitRef') not in usd:continue
        start=contexts[cid]
        if k.endswith('Assets') and start:continue
        if k.endswith('GrossProfit') and (not start or not 349<=(date.fromisoformat(end)-date.fromisoformat(start)).days<=379):continue
        s=s.replace(',','')
        if not re.fullmatch('[0-9.]+',s):continue
        val=D(s)*D(10)**int(x.get('scale','0'))
        amounts[k.split(':')[1]].append([start,str(-val if x.get('sign')=='-' else val),x.get('id'),x.get('scale','0'),cid])
    return {k:sorted(v) for k,v in meta.items()},dict(amounts)

def identify(facts,x):
    hits=defaultdict(set)
    for tag in ('GrossProfit','Assets'):
        for f in facts.get(tag,{}).get('units',{}).get('USD',[]):
            if (f['accn'],f['form'],f['filed'],f['end'],f.get('fp'))!=(x['accession'],'10-K',x['file_day'],x['reportperiod'],'FY'):continue
            start=f.get('start','')
            if tag=='Assets' and start:continue
            if tag=='GrossProfit' and (not start or not 350<=(date.fromisoformat(f['end'])-date.fromisoformat(start)).days+1<=380):continue
            hits[tag].add((str(f.get('fy')),start,D(f['val'])))
    if len(hits['GrossProfit'])!=1 or len(hits['Assets'])!=1:return
    (year,start,gp),=hits['GrossProfit']
    (other,_,assets),=hits['Assets']
    if year!=other or year==x['fiscalperiod'][:4] or not year.isdigit():return
    return year,start,gp,assets

def reconcile(pins,ref,src,held,pool):
    check(verify()=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0','SEC index')
    pins[str(RECEIPT)]=sha(RECEIPT)
    proofs={}
    added=set()
    log=['永久ID 代码 申报编号 供应商年度 SEC财年 原始起日 原始期末 披露日 SEC接收UTC 原快照收件UTC 补查收件UTC 原报毛利 供应商毛利 原报资产 供应商资产 后续年报 处理 原件'.split()]
    with ZipFile(src) as z,ZipFile(PACKAGE) as directory:
        for sid,h in sorted(held.items()):
            x=ref[sid]
            issuer=json.loads(z.read('CIK'+h['CIK'].zfill(10)+'.json'),parse_float=D)
            check(int(issuer['cik'])==int(h['CIK'])==x['cik'],'CIK')
            candidate=identify(issuer['facts'].get('us-gaap',{}),x)
            if not candidate:continue
            fy,start,gp,assets=candidate
            t=x['ticker']
            cases=[v for v in filings(directory,h['CIK'].zfill(10),'10-K') if clock(v[5])<=CUTOFF]
            v,=[w for w in cases if w[0]==h['申报编号']]
            check(v[1]=='10-K' and v[3]==h['申报日']==x['file_day'] and v[4]==h['截止期间']==x['reportperiod']
              and clock(v[5])==clock(x['accepted'])<=x['facts_received']<=CUTOFF,'time')
            later=[w for w in cases if clock(w[5])>clock(v[5])]
            check(all(w[1]=='10-K' and w[4]>v[4] and fourth_month(w[4])>=CUTOFF.date() for w in later),'new eligible version')
            check(fourth_month(v[4])<CUTOFF.date() and date.fromisoformat(v[4])>date(2025,5,31)
                and pool[t]['vendor_first_price_date']<=v[4],'age')
            rel=h['CIK']+'/'+v[0].replace('-','')+'/'+v[6]
            receipt=verify_doc(rel)
            p=RAW/rel
            bind(p,receipt['sha256'],pins)
            bind(p.with_suffix(p.suffix+'.json'),receipt['receipt'],pins)
            meta,amounts=extract(p,x['cik'],v[4])
            check(meta['DocumentFiscalYearFocus']==[fy] and meta['DocumentType']==['10-K']
              and meta['DocumentFiscalPeriodFocus']==['FY'] and len(meta['DocumentPeriodEndDate'])==1 and
              datetime.strptime(' '.join(meta['DocumentPeriodEndDate'][0].split()),'%B %d, %Y').date().isoformat()==v[4],t+' DEI')
            for tag,period,value in [('GrossProfit',start,gp),('Assets','',assets)]:
                check({(d,D(a)) for d,a,*_ in amounts[tag]}=={(period,value)},t+tag)
            ok=gp==D(x['gp']) and assets==D(x['assets'])>0
            if ok:added.add(sid)
            proofs[sid]=dict(ticker=t,relative=rel,meta=meta,values=amounts,receipt=receipt,matched=ok)
            log.append([sid,t,v[0],x['fiscalperiod'],fy,start,v[4],v[3],v[5],x['facts_received'].isoformat(),receipt['at'],
               str(gp),x['gp'],str(assets),x['assets'],' '.join(w[0] for w in later),'同报同期间，研究复排' if ok else '金额不同，继续隔离',
               'https://www.sec.gov/Archives/edgar/data/'+rel])
    check(len(proofs)==13 and len(added)==12 and {proofs[s]['ticker'] for s in proofs.keys()-added}=={'DLTR'},'universe')
    return proofs,added,log

def boards(td,g,m,e,added,pins,ref):
    folder,d,_,pool=frame('long',pins)
    bind(folder/'输入明细.csv',d['files']['输入明细.csv'],pins)
    raw={r['永久ID']:r for r in rows(folder/'输入明细.csv')}
    check(raw.keys()==g.keys(),'raw')
    trial={}
    for s,row in g.items():
        u=raw[s]
        check(row['代码']==u['代码'],'raw id')
        gp=price=None
        if m[s]['名次']:
            price=F(u[d['days'][-1]])/F(u[d['days'][0]])-1
            check(display(100*price)==float(m[s]['动量%'].lstrip("'")),'momentum')
        if row['名次'] or s in added:
            x=ref[s]
            check(u['SEC申报编号']==x['accession'] and u['报告期']==x['reportperiod'] and
                F(u['毛利USD'].lstrip("'"))==F(x['gp']) and F(u['总资产USD'])==F(x['assets'])>0,'identity')
            gp=F(x['gp'])/F(x['assets'])
        trial[s]=dict(price=price,gp=gp)
    initial={s:dict(price=t['price'],gp=None if s in added else t['gp']) for s,t in trial.items()}
    stats={}
    pages=[]
    for idx,title,old in [(1,'毛利资产比',g),(2,'同池等权',e)]:
        origin,prior,_=rank(initial,idx)
        check(all(old[s]['名次']==str(j) and display(prior[s])==float(old[s]['百分位得分']) for j,s in enumerate(origin,1)) and
             len(origin)==sum(bool(x['名次']) for x in old.values()),'original '+title)
        order,scores,parts=rank(trial,idx)
        stats[title]=dict(previous=len(origin),current=len(order),positions=sum(s!=o for s,o in zip(origin[:20],order[:20])),
          entered=[old[s]['代码'] for s in order[:20] if s not in origin[:20]],left=[old[s]['代码'] for s in origin[:20] if s not in order[:20]],
          moved=sum(s!=o for s,o in zip(origin,[s for s in order if s not in added])),
          changed_rank=sum(1 for j,s in enumerate(order,1) if s not in added and int(old[s]['名次'])!=j))
        result=['名次 代码 证券名称 永久ID 信号日 截止时间 原名次 得分 第一项百分位 第二项百分位 毛利资产比% 动量% 说明 NATR14% 风险核验 申报编号 研究状态 来源'.split()]
        snippets=[]
        for j,s in enumerate(order+sorted(g.keys()-scores.keys()),1):
            r=old[s]
            pos=j if s in scores else ''
            reason=('同一原报起止日及直接金额核对，年度标签不同' if s in added and pos else r['入榜依据或未评分原因'])
            if s in added and not pos:reason='年报原件核对，动量缺口保留，'+m[s]['入榜依据或未评分原因']
            if r['代码']=='DLTR':reason='原报毛利和供应商金额不同，未评分'
            gp=trial[s]['gp']
            score=display(scores.get(s))
            result.append([pos,r['代码'],r['证券名称'],s,r['信号日'],r['截止时间'],r['名次'],score,display(parts[0].get(s)),
             display(parts[-1].get(s)) if idx==2 else '',display(100*gp) if gp is not None else '',m[s]['动量%'].lstrip("'"),reason,
             r['NATR14%'],r['风险核验'],raw[s]['SEC申报编号'],'C 级事后对照',r['数据来源']])
            if j<=20:
                snippets.append('<tr>'+''.join('<td>'+escape(str(k))+'</td>' for k in [j,r['代码'],r['名次'] or '未评分',round(score,3),r['NATR14%'] or '未知'])+'</tr>')
        csvfile(td/(title+'.csv'),result)
        pages.append(f'<h2>{title}　{len(origin)} → {len(order)} / 2,647</h2><a href="{title}.csv">查看全榜与缺口</a><table><tr><th>名次</th><th>代码</th><th>原名次</th><th>得分</th><th>NATR14 %</th></tr>'+''.join(snippets)+'</table>')
    return stats,pages

def run():
    pins={}
    table(SOURCE,INPUT.name,DIGEST,pins)
    g,m,e,held=load(pins)
    _,pool,src,ref=prepare(pins)
    proofs,added,log=reconcile(pins,ref,src,held,pool)
    with TemporaryDirectory(dir=SOURCE) as tmp:
        td=Path(tmp)
        stats,pages=boards(td,g,m,e,added,pins,ref)
        csvfile(td/'财年差异.csv',log)
        doc="""<!doctype html><html lang="zh-CN"><meta charset="utf-8"><title>年报核对与长线复排</title>
<style>body{max-width:960px;margin:40px auto;padding:0 18px;font:16px/1.65 system-ui;color:#18354b}a{color:#125ba1}table{width:100%;border-collapse:collapse;text-align:left;font-variant-numeric:tabular-nums}td,th{padding:7px;border-bottom:1px solid #c9d5de}tr:nth-child(even){background:#eff6fa}article{padding:18px;background:#fff4ce}</style>
<p>2026-11-30　Nasdaq 普通股　07T 研究试排</p><h1>按同一份年报的实际期间重新核对</h1>
<article>仅作事后对照。两榜保留全部 2,647 个候选记录。截止时间为 11 月 30 日 21:00:01 UTC。12 月补查的原件只验证原有快照，未认定当时可交易或方法有效。未签发 07A。</article>
<p>旧版额外要求供应商年度和 SEC 财年标签一致。13 只股票能在原快照定位同一份年报的直接毛利和总资产。12 只原始金额一致，DLTR 毛利冲突继续隔离。保留原报期间、SEC 接收及两次收件时间。未用收入减成本代替直接金额。</p>
<p><a href="财年差异.csv">13 份原报依据</a>　<a href="../逐股缺口.csv">原 1,210 项缺口</a>　<a href="../../五榜与风险.html">原版五榜</a></p>
<p>两项分别在同一交集内重算百分位后等权。NATR14 只提示波动，不参与评分。</p>"""+''.join(pages)+'</html>'
        (td/'长线复排.html').write_text(doc,encoding='utf8')
        result=dict(code=sha(CODE),pins=pins,files={p.name:sha(p) for p in td.iterdir()},stats=stats,proofs=proofs,
          version='V3.2.1',date='2026-11-30',cutoff=CUTOFF.isoformat(),grade='C',formal=False,returns_read=False,
          scope='候选 1210 项仅复核同份原报年度标签差异。已冻结数据和名次不覆盖，事后原件不得回填历史收件。')
        write(td/REPORT.name,result)
        if not OUT.exists():td.rename(OUT)
        check(read(REPORT)==result and all(sha(OUT/n)==h for n,h in result['files'].items()),'readback')
        record('07T.long',REPORT)
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    guard(OUT,2<<30)
    with external_output_lock(M/'V3.2.lock'):run()
