"""Read the actual period columns, disclosures and bridges without promoting a historical value."""
import hashlib,re
from decimal import Decimal
from pathlib import Path
from collections import Counter
from center import M,V,check,guard,read,sha,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from kreisler_cells import Tables
from filing_amendment_scope import PROOF as SCOPE_PROOF,SCOPE,REPORT,FILES,FS,parse,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'非结构化报表及后续重述'/sha(SCRIPT)[:16]
PROOF=OUT/'原表列与版本.json'
POLICY=dict(BASE,目标='核实非结构化修订报表的列和单位，查前后金额差异所在的实际申报。',范围='本组七份修订件的可见金额及四份后报的重述对比表。全量记录每个可见位置及无金额的位置。',判断规则='读取表头和明细单元格，用列示分项、原值、调整额、重述值和累计期间交叉检查。按报告期间和实际接收时间分别存放。',核验依据='原 SEC 文本与完整附件，原始结构化实例、报表范围引文及可见财务表格。',业务边界='未明确币种的金额仅按报表符号和上下文对比。修订范围、实际时钟、供应商到达和正式资格分开。晚报中的前期比较栏单独保留。',完成条件='全部83个缺口逐项登记，后报差异及同一字段重复引用可追溯，无数值的修订不自动拼接。')
TAN=('1',282,5,'Consolidated Statements of Income and Comprehensive Income (In US Dollars) For the Years Ended December 31, 2015 2014','2015-01-01','2015-12-31',1,{'revenue':(2,'Revenues'),'cor':(3,'Cost of revenues'),'gp':(4,'Gross Profit')})
VISIBLE={
'0000930413-14-002872':('1',12,6,'CONSOLIDATED CONDENSED STATEMENTS OF OPERATIONS (Unaudited) (In Thousands, Except Per Share Amounts) 13 Weeks Ended 26 Weeks Ended March 29, 2014','2013-12-29','2014-03-29',1000,{'revenue':(5,'Total revenues')}),
'0001144204-14-058024':('1',117,11,'Cemtrex, Inc. Consolidated Statement of Operations For the Fiscal Year Ended September 30, 2013 September 30, 2012','2012-10-01','2013-09-30',1,{'revenue':(5,'Total Revenue'),'gp':(10,'Gross profit')}),
'0001144204-16-136617':TAN,'0001144204-16-140599':TAN,
'0001279569-15-001446':('2',16,5,'Expressed in thousands of United States dollars, except share and per share amounts) Years ended December 31, 2014 2013 2012','2014-01-01','2014-12-31',1000,{'revenue':(4,'')}),
'0001393905-14-000280':('1',9,8,'BLUE EARTH, INC. AND SUBSIDIARIES Consolidated Statements of Operations For the Year Ended December 31, 2013 2012 2011','2013-01-01','2013-12-31',1,{'revenue':(5,'REVENUES'),'cor':(6,'COST OF SALES'),'gp':(7,'GROSS PROFIT')}),
'0001437749-14-011403':('1',81,11,'Paulson Capital Corp. and Subsidiaries Consolidated Statements of Operations For the year ended December 31, 2013 2012','2013-01-01','2013-12-31',1,{'revenue':(10,'')})}
SHIPPING='shipping and handling costs in selling expenses whereas in prior financial statements these expenses had been partially reported in cost of sales'
BB='0001393905-15-000537'
OLD='0001393905-14-000280'
LATER={
'0001144204-16-105957':(18,10,'Three months ended March 31, 2015 Three months ended March 31, 2014 As reported Adjustment Restated','2015-01-01','2015-03-31',1000,{'cor':(6,'Cost of sales'),'gp':(7,'Gross profit')},SHIPPING),
'0001144204-16-105961':(18,10,'Three months ended June 30, 2015 Three months ended June 30, 2014 As reported Adjustment Restated','2015-04-01','2015-06-30',1000,{'cor':(6,'Cost of sales'),'gp':(7,'Gross Profit')},SHIPPING),
'0001437749-14-011638':(39,9,'For the Three Months Ended March 31, 2013 As Previously Restatement Reported Adjustments Restated (in thousands, except per share data)','2013-01-01','2013-03-31',1000,{'revenue':(7,'Total revenues')},'being filed to restate'),
BB:(54,9,'2014 2014 2013 2013 2012 2012 (restated) (original) (restated) (original) (restated) (original)','2014-01-01','2014-12-31',1,{'revenue':(6,'REVENUES'),'cor':(7,'COST OF SALES'),'gp':(8,'GROSS PROFIT')},'discontinuance of a significant component of its operations')}
def number(s):
    if s=='-':return 0
    check(re.fullmatch(r'\(?\d{1,3}(?:,\d{3})*',s),'数额 '+s)
    return int(s.replace('(','-').replace(',',''))
def amounts(row,label):
    if label:check(row[0]==label,'表项 '+label)
    return [number(u) for u in row[int(bool(label)):] if u not in ('$',')','c')]
def grid(k,seq,index,limit,title,cfg,doc):
    p=FILES/(k+'.json');check(sha(p)==doc['files'][k],'来源')
    d=read(p);t=cfg['tasks'][k];h,txt=parse(t,d['receipt']);b=txt[seq]
    check(h==d['header'] and all(v for key,v in h['checks'].items() if key!='documents') and title in b,'时点及表头 '+k)
    entry=h['docs'][seq];raw=Path(d['receipt']['path']).read_bytes().split(b'<DOCUMENT>')[entry['position']].partition(b'<TEXT>')[2].partition(b'</TEXT>')[0]
    check(hashlib.sha256(raw).hexdigest()==entry['body_sha256'],'附件')
    cell=Tables();cell.feed(raw.decode('utf8','replace'));cell.close()
    rows=[r for r in cell.tables[index] if r][:limit];check(len(rows)==limit,'截断')
    return dict(seq=seq,ref=sha(p),name=entry['name'],table=index,rows=rows,header=title,offset=b.index(title),
         issuer=t['cik'],received=t['acceptanceDateTime'],eligible=False),b
def run():
    guard(OUT,3<<30);up=read(SCOPE_PROOF);doc=read(REPORT);cfg=read(SCOPE);targets={r['rid']:r for r in read(FS)['rows']}
    check(sha(SCOPE_PROOF)=='e2d0a2efa8a15cdd78260948f57b8bf642f695c0bb96b9591d6b4fa25423e66c'
      and cfg['facts']==sha(FS) and doc['scope']==sha(SCOPE) and sha(PLAN)==doc['plan']==up['plan'],'来源')
    cases=up['cases'];check(VISIBLE.keys()=={k for k,d in cases.items() if d['search_hints']},'全部线索')
    documents={};references=[];stats=Counter();comparative={}
    for k,(seq,index,limit,title,start,end,scale,labels) in VISIBLE.items():
        g,b=grid(k,seq,index,limit,title,cfg,doc);r=g['rows']
        check(end==cfg['tasks'][k]['reportDate'] and set(labels)=={w['item'] for w in cases[k]['refs']},'会计期')
        amounts_by_item={item:amounts(r[j],label)[0] for item,(j,label) in labels.items()}
        g.update(start=start,end=end,scale=scale,display=amounts_by_item,labels={i:list(v) for i,v in labels.items()})
        def first(i):return amounts(r[i],r[i][0])[0]
        if index==12:check(r[0]==['13 Weeks Ended','26 Weeks Ended'] and first(3)+first(4)==first(5),'季度列')
        if index==117:check(first(3)+first(4)==first(5) and first(7)+first(8)==first(9) and first(5)-first(9)==first(10),'合计')
        if index==16:check(first(2)+first(3)==amounts_by_item['revenue'] and 'EX-99.2'==read(FILES/(k+'.json'))['header']['docs'][seq]['kind'],'附表')
        if index==81:check(sum(first(i) for i in range(3,10))==amounts_by_item['revenue'],'收入分项')
        if 'cor' in labels:check(amounts_by_item['revenue']-amounts_by_item['cor']==amounts_by_item['gp'],'毛利')
        documents[k]=g
    for k,(index,limit,title,start,end,scale,labels,explanation) in LATER.items():
        g,b=grid(k,'1',index,limit,title,cfg,doc);r=g['rows']
        check(explanation in b and end==cfg['tasks'][k]['reportDate'],'重述说明')
        if index==18:check('thousands, except share and per share' in b and r[1][:3]==['As reported','Adjustment','Restated'],'调整列')
        a={item:amounts(r[j],label) for item,(j,label) in labels.items()}
        values={}
        for item,x in a.items():
            if k==BB:
                check(len(x)==6 and r[4]==['2014','2014','2013','2013','2012','2012'] and r[5]==['(restated)','(original)']*3,'先重述再原报')
                before,after=x[1],x[0];delta=after-before
                check(documents[OLD]['display'][item]==x[3] and documents[OLD]['issuer']==g['issuer'] and documents[OLD]['received']<g['received'],'后报前期')
                comparative[item]=dict(period='2013-12-31',earlier=x[3],restated=x[2],source=k,received=g['received'],eligible=False)
            else:
                before,delta,after=x[:3];check(before+delta==after,'重述计算')
            values[item]=[before*scale,delta*scale,after*scale]
        if index==18:
            cost,gp=a['cor'],a['gp'];exp=amounts(r[8],'Operating expenses');inc=amounts(r[9],'Operating income')
            check(cost[1]==-gp[1]==-exp[1] and inc[1]==0 and all(gp[i]-exp[i]==inc[i] for i in range(3)),'列间抵销')
        if index==39:check(all(u+v==w for u,v,w in zip(amounts(r[5],'Products'),amounts(r[6],'Services'),a['revenue'],strict=True)),'产品服务')
        if k==BB:check(all(u-v==w for u,v,w in zip(a['revenue'],a['cor'],a['gp'],strict=True)),'各期毛利')
        g.update(start=start,end=end,scale=scale,values=values,explanation=explanation,why=b.index(explanation),labels={i:list(v) for i,v in labels.items()})
        documents[k]=g
    for k,d in cases.items():
        for ref in d['refs']:
            rid=ref['rid'];v=targets[rid];item=v['item'];left=ref['left'];right=ref['right']
            state='SCOPE_ONLY';link=None
            if k in VISIBLE:
                g=documents[k];value=g['display'][item]*g['scale']
                check(not ref['different'] and value==Decimal(v['raw_value'])==Decimal(v['candidate']),'数字')
                state='VISIBLE_MATCH';link=k
            elif ref['different']:
                link=right[0];g=documents[link];before,delta,after=g['values'][item]
                check([before,after]==[Decimal(left[2]),Decimal(right[2])] and delta!=0 and left[1]<cfg['tasks'][k]['acceptanceDateTime']<right[1]==g['received'],'时序')
                state='LATER_BRIDGE'
            if link:check((v['begin_day'],v['reportperiod'],v['cik'],v['currency'])==(g['start'],g['end'],g['issuer'],'USD'),'期间与主体')
            stats[state]+=1;references.append(dict(rid=rid,amendment=k,source=link,state=state,index=ref['index'],eligible=False))
    check(len(references)==83 and len({w['rid'] for w in references})==77 and {w['source'] for w in references if w['source']}==set(documents),'回查')
    result=dict(policy=POLICY,program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,source=sha(SCOPE_PROOF),
        documents=documents,references=references,comparative=comparative,counts=dict(stats),eligible=False,applied=0)
    OUT.mkdir(exist_ok=True,parents=True);print(save_new(PROOF,result),stats);check(read(PROOF)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
