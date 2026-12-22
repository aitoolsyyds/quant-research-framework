"""Read the 25 filings still referenced in historical experiments by actual column and period."""
import re
from pathlib import Path
from decimal import Decimal
from datetime import date
from collections import Counter,defaultdict
from center import M,V,read,sha,check,guard,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_statement_index import TRACE,REPORT as INDEX,OUT as STORE,state,FREEZE,POLICY as BASE
from filing_flow_xml import SCOPE
from filing_adtx_verify import PROOF as OLD
from filing_adtx_contrast import RESULT as CONTROL
SCRIPT=Path(__file__)
OUT=WORK/'旧试算所涉未核主表'/sha(SCRIPT)[:16]
REPORT=OUT/'逐项金额.json'
POLICY=dict(BASE,目标='逐一核对旧试算实际使用且尚缺主表的字段，连同相同申报其他优先差异。',
 范围='25 份报告、39 个字段，30 个实际使用。覆盖正负号、千或百万单位、年报单季表、费用扣减和冲突。',
 判断规则='按原表题名、单位、期末、年度或季度列读取，不按金额选列。营业亏损表中的收入冲减费用和费用在收入下列负号均按完整小计复验。季度明细与年报冲突保留两者。未写数量级的美元主表单列证据。',
 独立验收='再次用原提交表格按申报身份定位，对照人工转录值、列和换算。保留 ADTX 既有隔离更正，不因本次对照更改正式数据。')
# Index in the frozen order, historical ticker, primary row numbers for revenue/cost/gross, column (zero based).
CASES=[
 ('FTEK',709,710,None,3),('FTEK',765,766,None,3),('IMPLQ',172,173,174,0),
 ('RAVE',48,None,None,0),('RAVE',42,None,None,0),('MVIS',80,84,86,0),('MVIS',81,85,87,0),
 ('UNXLQ',616,None,None,3),('ORMP',79,80,None,0),('ORMP',80,81,None,2),('ADTX',127,128,129,0),
 ('RMGN',83,89,90,0),('RMGN',213,219,220,0),('RMGN',74,80,81,0),
 ('DJCO',432,None,None,3),('DYAI',81,84,None,0),('UNXLQ',790,None,None,3),
 ('GRNQ',97,363,None,3),('ETON',103,105,107,0),('KLXI',781,782,None,3),
 ('VANI',90,91,92,0),('WRAP',84,85,86,0),('ATRI',268,269,270,0),
 ('SMID',122,124,126,0),('APCX',206,207,208,0)]
NUM=re.compile(r'\(\s*[\d,]+(?:\.\d+)?\s*\)|-?[\d,]+(?:\.\d+)?|[-—–]')
def numbers(row):
    m=re.search(r'(?=[(]\s*\d|[-—–]?\d|[-—–](?: |$))',row)
    check(m is not None,'无数值')
    tail=row[m.start():].replace('$','')
    vals=NUM.findall(tail);check(not NUM.sub('',tail).strip() and all(v!=',' for v in vals),'非纯数列 '+row)
    return [Decimal(0) if v in ('-','—','–') else Decimal(v.replace(',','').replace('(','-').replace(')','').replace(' ','')) for v in vals]
def lead(rows,j):
    return ' '.join([a for r in rows[max(0,j-28):j] for a in [r[3],r[2]] if a]+[rows[j][3]])[-750:].strip()
def limits(j,rows,start,end,dim):
    title=lead(rows,start);sub=title.lower()
    dt=date.fromisoformat(end);md=dt.strftime('%B').lower()+' '+str(dt.day)
    check(str(dt.year) in title and (md in sub or j in (7,16)),'期末 '+str(j))
    if j in (0,1,7,14,16,19):
        check(dim=='ARQ' and ('quarter' in sub) and ('fourth' in sub or 'september 30' in sub),'单季')
    else:
        check(('three months ended' in sub if dim=='ARQ' else 'year' in sub and 'ended' in sub) and 'statements of' in sub,'主表标题 '+str(j))
    if j in (0,1,19):
        annual=[274,287][j] if j!=19 else 421
        full=lead(rows,annual)
        check('statements of' in full.lower() and str(dt.year) in full,'年度单位')
    else:full=title
    multiple=1 if j in (10,15,17) else 1000000 if j==19 else 1000
    if multiple==1:
        check('$' in rows[start][2] or '$' in full,'币种')
        check(not re.search('in (?:thousands|millions)',full[-365:],re.I),'未缩放')
    else:check(('millions' if multiple==1000000 else 'thousands') in full.lower(),'量级 '+str(j))
    return title,full,multiple
def detail(j,k,trace,task):
    ticks,r,c,g,col=CASES[j];rows=state(k)['rows']
    fs=[trace['fields'][n] for n in trace['pending'][k]]
    t=fs[0];sym,dim,pub,end,_=t['key']
    check(ticks==sym and task['reportDate']==end and pub==task['filingDate'] and task['form'] in ('10-K','10-Q'),'申报 '+str(j))
    days=(date.fromisoformat(end)-date.fromisoformat(t['begin'])).days+1
    check((75<=days<=105 if dim=='ARQ' else 350<=days<=380) and all(f['begin']==t['begin'] and
        f['key'][:4]==t['key'][:4] and f['acc']==k and f['currency']=='USD' for f in fs),'期间')
    title,full,mult=limits(j,rows,r,end,dim)
    refs={};checks=[]
    def line(n,h=0):
        a=rows[n];check(a[4],'行不一致')
        refs[str(n)]=dict(text=a[2],start=a[0],end=a[1])
        return numbers(a[2])[h]
    def test(name,x,y):
        check(x==y,f'{j} {name} {x} {y}');checks.append([name,str(x),str(y)])
    nums={}
    for tag,n in zip(('revenue','cor','gp'),(r,c,g)):
        if n is None:continue
        prefix=rows[n][2].lower()
        check(re.search({'revenue':'revenue|sales','cor':'cost','gp':'gross'}[tag],prefix),'科目')
        nums[tag]=line(n,0 if j==17 and tag=='revenue' else col)
    if g is not None:test('毛利',nums['revenue']-nums['cor'],nums['gp'])
    if j in (0,1,19):
        for n,annual in zip((r,c),{0:(274,276),1:(287,289),19:(421,424)}[j]):
            test('分季合计'+str(n),sum(line(n,x) for x in range(4)),line(annual))
    elif j in (7,16):
        total=line(329 if j==7 else 467)
        check(sum(line(r,x) for x in range(4))!=total,'季度与全年列示不符')
        test('各季绝对值合计仅为线索',sum(abs(line(r,x)) for x in range(4)),total)
    elif j in (8,9):
        test('亏损表费用与收入',sum(line(x,col) for x in range(r,r+4)),line(r+4,col))
        check('operating loss' in rows[r+4][2].lower() and 'comprehensive loss' in title.lower(),'列示方向')
    elif j==17:
        test('分部成本',sum(line(c,i) for i in range(3)),nums['cor'])
        test('主表成本合计',line(100)+line(101),nums['cor'])
        test('营业费用',nums['cor']+line(102),line(104))
        test('营业损益',line(97)+line(104),line(106))
        check('Corporate Total' in lead(rows,363) and 'March 31, 2018' in lead(rows,363),'合计列')
    elif j==15:test('收入合计',line(79)+line(80),line(81))
    elif j in (11,12,13):test('收入分项',sum(line(n) for n in range(r-3,r)),line(r))
    result=[]
    for v in fs:
        name=v['key'][4];shown=nums[name]*mult
        norm=-shown if ((j in (8,9) and name=='revenue') or (j==17 and name=='cor')) else shown
        if j in (7,16):status='QUARTER_ANNUAL_CONFLICT';norm=None
        elif j==10:
            check(name=='cor' and norm==Decimal(v['xml'])==v['mr'] and -norm==v['ar'] and
              sorted(a[1] for a in v['uses'])==read(OLD)['monthly_uses'],'ADTX')
            status='PRIOR_ISOLATED_CORRECTION'
        else:
            check(norm==v['ar'] and norm!=Decimal(v['xml']),'经济值 '+str(j))
            status='PRESENTATION_AR' if shown!=norm else 'SHOWN_AR'
        result.append(dict(ordinal=v['ordinal'],shown=str(shown),economic=None if norm is None else str(norm),
             state=status,uses=v['uses'],eligible=False))
    return dict(rows=refs,cases=result,checks=checks,display_column=col,header=title,unit_header=full if title!=full else None,
       scale=mult,unit_basis='DOLLAR_COLUMNS' if j in (10,15) else 'ANNUAL_CROSSFOOT' if j in (0,1,19) else 'EXPLICIT',
       start=t['begin'],end=end,filing=pub,eligible=False)
def run():
    guard(OUT,4<<30)
    check(sha(INDEX)=='c1e01f2f7ab2791cc032a7df449e0f6055e4b1db4f960c4e3f0928299e0454a9' and read(INDEX)['binding']==sha(FREEZE)
        and sha(TRACE)==read(FREEZE)['source'] and sha(SCOPE)==read(FREEZE)['scope'] and
        sha(OLD)=='3e882bbe517bd3b58dbdcd3f4ef5c679f4f1afd37e46d533a0e402194319684e' and
        sha(CONTROL)=='acc1c036829b2a49f5346467ce936c045055d506d58391e8ff3c7b43754ba4b2','来源')
    trace=read(TRACE);tasks=read(SCOPE)['tasks'];files=read(INDEX)['files']
    order=[k for k in trace['order'] if any(trace['fields'][n]['uses'] for n in trace['pending'][k])]
    check(order==trace['order'][:25] and len(order)==len(CASES),'优先范围')
    results={};summary=Counter();usage=defaultdict(set);obs=set()
    for j,k in enumerate(order):
        check(sha(STORE/(k+'.json.gz'))==files[k]['file'],'表格')
        results[k]=detail(j,k,trace,tasks[k])
        for v in results[k]['cases']:
            summary[v['state']]+=1
            for sec,d,_ in v['uses']:usage[v['state']].add((sec,d));obs.add((sec,d))
    check(sum(summary.values())==39 and len(obs)==97 and sum(bool(v['uses']) for r in results.values() for v in r['cases'])==30,'历史影响')
    counts={k:len(v) for k,v in usage.items()}
    out=dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,source=sha(INDEX),prior=sha(OLD),
       control=sha(CONTROL),results=results,states=dict(summary),months=counts,unique_months=len(obs),eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(REPORT,out),summary,counts);check(read(REPORT)==out,'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
