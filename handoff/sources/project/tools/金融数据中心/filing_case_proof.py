"""Read visible statement headers and first monetary columns independently of filing_case_basis."""
import re,hashlib
from pathlib import Path
from collections import Counter,defaultdict
from decimal import Decimal
from datetime import date
from html.parser import HTMLParser
from center import M,V,guard,check,sha,read,external_output_lock
from governance import WORK,RULE,PLAN
from evidence import save_new
from filing_case_sources import OUT as SOURCE,REPORT,CASES,SCOPE,POLICY as BASE,key
from filing_contexts import PROOF as CHECKED,REPORT as FACTS,FULL
SCRIPT=Path(__file__)
OUT=WORK/'特殊申报报表正文独立验收'/sha(SCRIPT)[:16]
PROOF=OUT/'报表证据.json'
POLICY=dict(BASE,目标='逐个用申报正文中的合并报表、时间和单位及两个财报包确认7t的重点差异。',
 输入='公开主件HTML、报表XML双解结果、三份窗口原始财报、按字段定位的申报和范围映射。',
 判断规则='用独立HTML事件读取可视单元格。以列标题和原报币种为依据逐行定位，资产、负债和权益分别核对。仅在明确按千列示、同一期间、第一列金额及标签定位吻合时确认列示依据。分列负债复查整项和分项。清算报告与前期权益、母子主体分别保留。',
 范围='7t全部31份原件、65个不同财报键和168个字段引用。保留其他字段的缺口，不把相同金额跨期移用。',
 独立验收='以完整主件的文件名、序号、摘要和价目位置定位，复核期间和单位，保持时间戳与修订版本未决。')
class Visible(HTMLParser):
    def __init__(self):
        super().__init__();self.tokens=[];self.hide=0
    def handle_starttag(self,t,a):
        if t in ('style','script','ix:header','ix:hidden'):self.hide+=1
    def handle_endtag(self,t):
        if t in ('style','script','ix:header','ix:hidden'):self.hide-=1
    def handle_data(self,x):
        if not self.hide:self.tokens.append(x)
def visible(f,entry):
    raw=f.read_bytes()
    segments=re.split(rb'(?m)^<DOCUMENT>\r?$',raw)
    hits=[]
    for item in segments[1:]:
        head,_,payload=item.partition(b'<TEXT>')
        if re.search(rb'(?m)^<FILENAME>'+re.escape(entry['primary'].encode())+rb'\s*$',head):
            hits.append(payload.partition(b'</TEXT>')[0])
    check(len(hits)==1 and hashlib.sha256(hits[0]).hexdigest()==entry['digest'],'正文定位')
    p=Visible();p.feed(hits[0].decode('utf8','replace'));p.close()
    check(p.hide==0,'隐藏节点')
    t=' '.join(' '.join(p.tokens).replace('\u200b',' ').replace('\ufeff',' ').replace('‐','-').replace('–','-').split())
    names=re.findall(rb'COMPANY CONFORMED NAME:\s*([^\n]+)\s*CENTRAL INDEX KEY:\s*(\d+)',segments[0])
    return t,{i.decode():n.decode().strip() for n,i in names}
def exactly(t,pattern):
    hits=list(re.finditer(pattern,t,re.I))
    check(len(hits)==1,'列标题或数值未唯一定位 '+str((pattern,len(hits))))
    return hits[0]
def columns(t,x):
    day=date.fromisoformat(x['reportperiod'])
    first=day.strftime('%B ')+str(day.day)+', '
    dates=first+str(day.year)
    if x['ticker']=='POLCQ':dates='December 31, December 31, 2022 2021 (As Restated)'
    if x['ticker']=='MNIQQ':dates=first+'December 29, 2020 2019'
    header=exactly(t,r'in thousands[^)]{0,52}\) '+re.escape(dates))
    return header.start(),t[header.start():header.start()+4600]
def money(t,label):
    row=exactly(t,label+r' (?:\$ )?([0-9,]+)(?![0-9,])')
    return int(row[1].replace(',',''))*1000,row.start()
def run():
    guard(OUT,4<<30)
    check(sha(REPORT)=='a797904bf758b587be3b7ef748ed0b34b64a92e4ef52c474199406cf15ef44b5'
       and sha(CHECKED)=='f6bd2c6d0d490ce33a10fd90004c66a1efd9d542e764eed6f297f50c4b0ee271'
       and read(CHECKED)['source']==sha(FACTS) and read(FACTS)['source']==sha(FULL),'依据')
    r=read(REPORT);binding=read(SOURCE/'范围.json')
    check(r['binding']==sha(SOURCE/'范围.json') and binding['scope']==sha(SCOPE) and binding['tracked']==sha(CASES)
       and r['base']==sha(SOURCE/'base.json') and r['current']==sha(SOURCE/'snapshot.json'),'财报定位')
    old=read(SOURCE/'base.json')['located'];new=read(SOURCE/'snapshot.json')['located']
    targets={tuple(k):str(i) for i,k in enumerate(binding['targets'])}
    c=read(CASES);q=read(SCOPE);records=read(FULL)['items'];xml=read(FACTS)['docs'];date_checks=read(CHECKED)['results']
    by=defaultdict(list)
    for i,trial in date_checks.items():
        x=q['fields'][int(i)]
        if trial['vendor_on_day']!=trial['package_on_day'] or x['ticker']=='LLL1':by[x['possible_id']].append(i)
    check(by.keys()==c['cases'].keys() and len(by)==31,'独立分组')
    results={};covered=set();groups=Counter()
    for k,field_ids in by.items():
        v=c['cases'][k];h=records[k];f=Path(h['file']['path'])
        check(sha(f)==h['file']['digest'] and set(field_ids)==set(v['fields']),'主文件')
        t,names=visible(f,v);first=q['fields'][int(field_ids[0])]
        ticker=first['ticker'];day=first['reportperiod']
        lines={};cases={};label=v['report']['basis']
        if ticker=='LLL1':
            m=exactly(t,r'L-3 Communications Holdings, Inc\. derives all of its operating income and cash flows from its wholly-owned subsidiary, L-3 Communications Corporation')
            check('HOLDINGS' in names['0001056239'].upper() and 'CORP' in names['0001039101'].upper(),'母子关系')
            lines['relationship']=[m.start(),m.end()]
        else:
            offset,table=columns(t,first)
            lines['units']=offset
        for i in field_ids:
            x=q['fields'][int(i)];u=targets[key(x)]
            check(x['reportperiod']==day and x['possible_id']==k and x['currency']==x['unit']=='USD','期间与货币')
            for row in (old[u]['fields'],new[u]['fields']):
                check(key(row)==key(x) and row[x['field']]==x['original'],'跨版原始值')
            covered.add(u);groups[ticker]+=1
            value=int(x['original']);tag=x['tag']
            raw=[r for r in xml[k]['facts'] if r['tag']==tag and not r['dimensioned']]
            onday=[r for r in raw if r['cik']==x['cik'] and r['day']==day]
            if ticker=='LLL1':
                check(x['cik']=='0001039101' and {r['cik'] for r in raw}=={'0001056239'} and not onday and
                   label=='COFILED_SEPARATE_ENTITIES','报表主体差异')
            elif ticker=='MNIQQ':
                a,ia=money(table,'Total liabilities not subject to compromise')
                b,ib=money(table,'Liabilities subject to compromise')
                check(a==Decimal(x['amount']) and a+b==value and label=='COMPROMISE_SPLIT' and
                   all(Decimal(r['value'])==a for r in onday) and onday,'受重组与非重组债务')
                lines['split']=[ia,ib,a,b,a+b]
            elif ticker=='LUB':
                check('Consolidated Statement of Net Assets in Liquidation (Liquidation Basis)' in t[offset-110:offset],'清算列')
                assets,ai=money(table[:750],'Total Assets')
                liabilities,li=money(table[:750],'Total Liabilities')
                net,ni=money(table[:750],r'Net assets in liquidation \(Note 3\)')
                prior,pi=money(t,"Total Shareholders' Equity as of November 18, 2020")
                check(prior==Decimal(x['amount']) and prior!=net and value not in (net,prior)
                   and (assets,liabilities)==(int(row['assets']),int(row['liabilities'])) and label=='LIQUIDATION_REVIEW','清算差异')
                lines['liquidation']=[ai,li,ni,assets,liabilities,net];lines['prior_equity']=[pi,prior]
            else:
                line={'Assets':'Total assets','Liabilities':'Total liabilities','StockholdersEquity':"Total stockholders[’'] equity"}[tag]
                amount,loc=money(table,line)
                dates=sorted({r['day'] for r in raw if r['cik']==x['cik'] and r['unit']=='USD' and r['value'] and Decimal(r['value'])==Decimal(x['amount'])})
                check(onday and all(Decimal(r['value'])==amount==value for r in onday)
                   and dates and day not in dates and dates==date_checks[i]['package_dates'] and label=='PACKAGE_OTHER_DATE','报表期间')
                lines[tag]=[loc,amount,dates]
            cases[i]=[u,x['field'],r['keys'][u]['legacy']]
        results[k]=dict(primary=v['primary'],digest=v['digest'],reportperiod=day,ticker=ticker,markers=lines,items=cases,basis=label)
    check(covered=={u for u,x in r['keys'].items() if x['focus']} and len(covered)==65 and dict(groups)==c['flags'],'原件覆盖')
    result=dict(program=sha(SCRIPT),policy=POLICY,plan=sha(PLAN),version=RULE,snapshot=V,binding=sha(REPORT),source=sha(CASES),
        facts=sha(CHECKED),results=results,keys=len(covered),fields=sum(groups.values()),groups=dict(groups),eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,result),len(results),len(covered),groups,flush=True)
    check(read(PROOF)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
