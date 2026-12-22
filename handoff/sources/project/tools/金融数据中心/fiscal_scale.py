"""Trace the thousandfold total-asset discrepancies that reach an archived denominator back to the filing."""
import html
from collections import Counter
from decimal import Decimal
from datetime import date
from pathlib import Path
import re

from center import M,V,guard,external_output_lock,read,sha,check
from evidence import save_new
from governance import PLAN,RULE,WORK
from normalize import connect
from fiscal_amount_impact import OUT as EFFECT,POLICY as P
from fiscal_link import OUT as LINK
from vintages import old

SCRIPT=Path(__file__)
OUT=WORK/'资产分母原件单位'/sha(SCRIPT)[:16]
POLICY=dict(P,目标='追查所有实际分母中的千倍金额分歧，检查哪一侧与原文表头和整表金额相符。',
 范围='旧试算实际分母与千倍差异的完整交集，按申报号及日期核对。其他金额、非千倍、其他币种和未采用期间继续单列。',
 输入='历史风险引用、原始 SEC 申报 HTML、旧归档摘要和路径、季度报表与历史试算定位。',
 输出='日期列、总资产原文、表头单位证据、可核的行内 XBRL 上下文、数值对应及影响月份。',
 判断规则='取资产负债表首个合计行，核对首列月日、年份与同表千单位。没有明确单位不默认一美元，不用 XBRL 缩放取代表头。另核行内标签的币种、申报主体、日期、分部、格式和单位。',
 独立验收='对照清除格式的全文和 HTML 表格行。行内标签按主体、时点及 USD 单位重建。逐申报号回查原件摘要并与实际引用逐月对齐。',
 修复边界='仅定位和比较原件，原文、结构化值和重述不一致需补证。不得以倍数或单份文件证明历史输入有效。',
 完成条件='千倍分母各原件和观察月全部归属。无表头、冲突或只得到标签的记录不计为通过。')

def strip(text):
    return ' '.join(html.unescape(re.sub('<[^>]*>',' ',text)).replace('\u200b',' ').split())

def inline(src,cik,period):
    matches=[]
    for m in re.finditer(r'(?is)<ix:nonfraction\b([^>]*\bname="us-gaap:Assets"[^>]*)>(.*?)</ix:nonfraction>',src):
        a=dict(re.findall(r'(\w+)="([^"]+)"',m[1]))
        if not a.get('contextRef') or not a.get('unitRef') or 'sign' in a:
            continue
        c=re.search(r'(?is)<xbrli:context\b[^>]*\bid="'+re.escape(a['contextRef'])+r'"[^>]*>(.*?)</xbrli:context>',src)
        u=re.search(r'(?is)<xbrli:unit\b[^>]*\bid="'+re.escape(a['unitRef'])+r'"[^>]*>(.*?)</xbrli:unit>',src)
        if not c or not u or not re.fullmatch(r'(?i)(?:\w+:)?USD',strip(u[1])) or strip(c[1])!=cik+' '+period:
            continue
        if a.get('format','').lower() not in ('ixt:numdotdecimal','ixt:num-dot-decimal'):
            continue
        value=strip(m[2]).replace(',','')
        scale=int(a.get('scale','0'))
        if not re.fullmatch(r'[0-9]+',value) or abs(scale)>12:
            continue
        matches.append(dict(context=a['contextRef'],unit=a['unitRef'],scale=scale,decimals=a.get('decimals'),
                     value=str(Decimal(value)*Decimal(10)**scale),displayed=value,offset=m.start()))
    return matches

def review(source,ticker,cik,period,old_value,structured):
    text=strip(source)
    total=r'(?i)total assets\s*\$?\s*([0-9][0-9,]+)'
    first=re.search(total,text)
    table=next(r for r in (strip(b) for b in re.findall(r'(?is)<tr\b[^>]*>.*?</tr>',source)) if re.match(total,r))
    check(first and re.match(total,table)[1]==first[1],'table mismatch '+ticker)
    start=list(re.finditer(r'(?i)balance sheets?|statements? of financial (?:position|condition)',text[:first.start()]))[-1].start()
    header=text[start:first.start()]
    check(len(header)<1600,'too far from statement '+ticker)
    expected=date.fromisoformat(period)
    day=re.search(r'(?i)\b(January|February|March|April|May|June|July|August|September|October|November|December)\s+(\d{1,2})\b',header)
    year=re.search(r'\b(19|20)\d{2}\b',header)
    check(day and day[1].lower()==expected.strftime('%B').lower() and int(day[2])==expected.day and year and
          int(year[0])==expected.year,'date '+ticker)
    check(not re.search(r'(?i)\b(millions|billions)\b',header),'unknown scale')
    units=re.search(r'(?i)\bin thousands\b',header)
    raw=Decimal(first[1].replace(',',''))
    restored=raw*1000 if units else None
    using='UNSTATED_SCALE'
    if restored is not None:
        using='MATCHES_ARCHIVE' if restored==Decimal(old_value) else 'MATCHES_TAG' if restored==Decimal(structured) else 'UNRESOLVED'
    tags=inline(source,cik,period)
    return dict(column=period,heading=header[:196],offset=first.start(),table_row=table[:128],scale=1000 if units else None,
          displayed=str(raw),interpreted=str(restored) if units else None,relation=using,inline=tags,
          tag_reproduced=bool(tags) and all(Decimal(i['value'])==Decimal(structured) for i in tags),eligible=False)

def run():
    guard(OUT)
    OUT.mkdir(parents=True,exist_ok=True)
    origin=EFFECT/'回查/回读.json'
    doc=read(origin)
    data=read(LINK/'依据.json')
    check(doc['binding']==sha(EFFECT/'范围.json') and read(EFFECT/'范围.json')['binding']==sha(LINK/'依据.json')
          and all(sha(origin.parent/k)==v for k,v in doc['files'].items()) and
          all(sha(Path(k))==v for k,v in data['sec'].items()),'input link')
    ledger=old/'all_context.json'
    ctx=read(ledger)
    key=save_new(OUT/'范围.json',dict(program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,policy=POLICY,
             ledger=sha(ledger),origin=sha(origin)))
    with connect() as d:
        d.read_parquet(str(origin.parent/'关联变化.parquet')).create_view('history')
        d.read_parquet(str(origin.parent/'历史风险引用.parquet')).create_view('imp')
        d.read_parquet(list(data['sec'])).create_view('sec')
        rows=d.execute("""select h.ordinal,h.ticker,h.security_id,h.cik,h.possible_id,h.reportperiod,h.date,h.assets,h.amount,h.unit,
           h.currency,s.primaryDocument,s.form,list(i.observation_date order by i.observation_date) from history h
           join imp i on i.idx=h.ordinal and i.security_id=h.security_id and i.relation='DENOMINATOR'
           join sec s on s.cik=h.cik and s.accessionNumber=h.possible_id and s.reportDate=h.reportperiod and s.filingDate=h.date
           where h.thousand and h.assets=h.original and h.result='DIFFERENT_NUMBER' group by all order by 1""").fetchall()
    check(sum(len(x[-1]) for x in rows)==doc['results']['selected']['thousand'],'months')
    evidence=[]
    counts,months=Counter(),Counter()
    for idx,ticker,sid,cik,acc,period,filed,prior,other,unit,ccy,name,form,dates in rows:
        info=ctx[acc]
        path=old/'originals'/(acc+'.html')
        check(sha(path)==info['sha256'] and info['url']=='https://www.sec.gov/Archives/edgar/data/'+str(int(cik))+'/'+acc.replace('-','')+'/'+name
           and info['form']==form and info['reportperiod']==period and info['date']==filed and unit==ccy=='USD','filing '+acc)
        result=review(path.read_text(errors='replace'),ticker,cik,period,prior,other)
        counts[result['relation']]+=1
        months[result['relation']]+=len(dates)
        evidence.append(dict(ordinal=idx,ticker=ticker,security=sid,cik=cik,accession=acc,prior=prior,structured=other,
                        dates=dates,url=info['url'],source=str(path),sha256=info['sha256'],comparison=result))
    receipt=OUT/'单位与原件.json'
    print(save_new(receipt,dict(rule=key,counts=dict(counts),months=dict(months),evidence=evidence,eligible=False)),
          dict(counts),dict(months))
if __name__=='__main__':
    with external_output_lock(M/'分母原件复核.lock'):
        run()
