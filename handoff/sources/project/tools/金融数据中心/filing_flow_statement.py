"""Check statement headers and actual first quarter columns for nine scale/sign controls."""
from pathlib import Path
from datetime import date
from html.parser import HTMLParser
import re,hashlib
from decimal import Decimal
from collections import Counter
from center import M,V,read,sha,guard,external_output_lock,check
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_flow_xml import OUT as DOCS,SCOPE,accepted,path,FREEZE
from filing_flow_fragments import OUT as LEGACY,POLICY as BASE
from symbol_documents import parse,clean
SCRIPT=Path(__file__)
OUT=WORK/'原报正文口径对照'/sha(SCRIPT)[:16]
PROOF=OUT/'主表核对.json'
POLICY=dict(BASE,目标='以原报利润表首列核对符号、千美元、百万美元和美元四种对照，留存可复查原行。',
 范围='KMB、MTG、ELAB、BGSF 全部九份入选报表、25 处。对照用于检验方法，不外推到未核字段。',
 判断规则='独立定位合并主表标题、金额单位、当期列、季度日期和原文行。原件 XML 与可见正文分别登记，不把正文与公司事实当成两个独立来源。按正文明确金额单位换算，绝不按比值推测。表内交叉加总与列示合计分别核对。')
CONTROLS={
 '0000055785-10-000019':('KMB',21,[4835,3188,1647]),
 '0001140361-10-032337':('MTG',97,[406355]),
 '0001213900-23-094571':('ELAB',82,[554654,188509,366145]),
 '0001474903-23-000065':('BGSF',92,[75316,48532,26784]),
 '0001474903-23-000086':('BGSF',93,[80800,51226,29574]),
 '0001474903-23-000124':('BGSF',108,[83484,53505,29979]),
 '0001474903-24-000034':('BGSF',94,[68765,45327,23438]),
 '0001474903-24-000068':('BGSF',94,[68137,44507,23630]),
 '0001474903-24-000089':('BGSF',95,[71186,46857,24329])}
LABELS={
 'KMB':('CONSOLIDATED INCOME STATEMENT','Millions of dollars, except per share amounts',1000000,['Net Sales','Cost of products sold','Gross Profit']),
 'BGSF':('UNAUDITED CONSOLIDATED STATEMENTS OF OPERATIONS','in thousands, except per share and dividend amounts',1000,['Revenues','Cost of services','Gross profit']),
 'ELAB':('Condensed Consolidated Statements of Operations','Expressed in United States dollar',1,['Revenue','Cost of sales','Gross profit']),
 'MTG':('CONSOLIDATED STATEMENTS OF OPERATIONS','In thousands of dollars, except per share data',1000,['Total revenues'])}
class Reader(HTMLParser):
    def __init__(self):
        super().__init__();self.active=None;self.rows=[]
    def handle_starttag(self,tag,attrs):
        if tag=='tr':self.active=[]
    def handle_data(self,d):
        if self.active is not None:self.active.append(d)
    def handle_endtag(self,t):
        if t=='tr' and self.active is not None:
            self.rows.append(' '.join(' '.join(self.active).replace(chr(8203),'').split()));self.active=None
def run():
    guard(OUT,4<<30);cfg=read(SCOPE)
    check(sha(FREEZE)=='4b83d23d4f747e1269ed5a39a4b081971f04ce0f4a12c6b429f2daaebfd149fb' and sha(SCOPE)==read(FREEZE)['scope'],'目标')
    cases={i:r for i,r in enumerate(cfg['rows']) if r['ticker'] in LABELS}
    check({v['acc'] for v in cases.values()}==CONTROLS.keys() and len(cases)==25,'选取范围')
    records={};count=Counter()
    for k,(ticker,start,values) in CONTROLS.items():
        t=cfg['tasks'][k];ref=accepted(t);p=DOCS/(k+'.json');doc=read(p)
        check(ref==doc['ref'] and doc['binding']==sha(FREEZE),'提交文件')
        if 'exception' in doc:
            prior=LEGACY/p.name
            check(read(prior)['source']==sha(p),'例外核对')
            amounts={r['ordinal']:r['value'] for r in read(prior)['detail']['facts']}
        else:
            prior=p
            check(all(v['status'] in ('SINGLE_EQUAL','REPEATED_EQUAL') for v in doc['replay']['items']),'XML状态')
            amounts={r['request']['ordinal']:r['candidates'][0]['value'] for r in doc['detail']['matches']}
        h,txt=parse(t,ref)
        check(all(v for k2,v in h['checks'].items() if k2!='documents') and len(h['primary'])==1,'原始头')
        prim=h['primary'][0];info=h['docs'][prim]
        b=path(t).read_bytes().split(b'<DOCUMENT>')[info['position']].split(b'<TEXT>',1)[1].partition(b'</TEXT>')[0]
        check(hashlib.sha256(b).hexdigest()==info['body_sha256'],'主件')
        html=b.decode('utf8','replace');s=txt[prim];reader=Reader();reader.feed(html);reader.close()
        rows=list(re.finditer(r'(?is)<tr\b[^>]*>(.*?)</tr\s*>',html))
        heading,unit,scale,labels=LABELS[ticker]
        loc=s.find(' '+clean(rows[start][1])+' ')
        a=s.rfind(heading,0,loc)
        check(0<a<loc and loc-a<1300 and unit in s[a:loc] and clean(rows[start][1])==reader.rows[start],'主表单位 '+k)
        end=date.fromisoformat(t['reportDate']);month=end.strftime('%B')+' '+str(end.day)
        period=s[a:loc]
        check(month in period and str(end.year) in period and t['form']=='10-Q','期间')
        if ticker=='BGSF':check('Thirteen Weeks Ended' in period,'单季')
        else:check('Three Months Ended' in period or 'Three months ended' in period,'首季列')
        output=[]
        for j,(label,v) in enumerate(zip(labels,values,strict=True)):
            row=start+j+(ticker=='KMB' and j==2)
            item=['revenue','cor','gp'][j]
            text=clean(rows[row][1]);prefix=r'^'+re.escape(label)+r'\s+(?:\$\s*)?([0-9,]+)(?=\s|$)'
            x=re.match(prefix,text);ind=reader.rows[row].removeprefix(label).strip().lstrip('$').split()[0]
            check(x and int(x[1].replace(',',''))==v and ind==f'{v:,}' and text==reader.rows[row],'列金额 '+k)
            matched=[(i,r) for i,r in cases.items() if r['acc']==k and r['item']==item]
            (i,r),=matched
            check(ticker==r['ticker'] and r['currency']=='USD' and r['reportperiod']==t['reportDate'] and
                r['date']==t['filingDate'] and (end-date.fromisoformat(r['begin_day'])).days+1 in range(90,93),'日期 '+k)
            check(Decimal(amounts[i])==Decimal(r['raw_value']) and v*scale==r['ar'] and v*scale!=Decimal(amounts[i]),'数值 '+k)
            output.append(dict(ordinal=i,item=item,unit=unit,scale=scale,shown=v,xml=amounts[i],ar=r['ar'],row=row,
              offset=rows[row].start(),text=text,eligible=False))
            count[r['priority']]+=1
        if len(values)==3:check(values[0]-values[1]==values[2],'毛利')
        else:
            terms=[('Net premiums earned',309174),('Investment income, net of expenses',62868),('Realized investment gains, net',31702),('Other revenue',2611)]
            check(all(label+' '+f'{v:,}' in period for label,v in terms) and sum(v for _,v in terms)==values[0] and
                'Net impairment losses recognized in earnings -' in period,'收入合计')
        records[k]=dict(source=sha(prior),ref=ref,header=h['checks'],main=info,ticker=ticker,
             header_start=a,header_end=loc,period=period,items=output,eligible=False)
    OUT.mkdir(exist_ok=True,parents=True)
    result=dict(program=sha(SCRIPT),snapshot=V,plan=sha(PLAN),version=RULE,policy=POLICY,scope=sha(SCOPE),records=records,
        counts=dict(count),eligible=False,corrected=0)
    print(save_new(PROOF,result),count);check(read(PROOF)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
