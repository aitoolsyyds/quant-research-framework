"""Independently check all 16 primary statements and every comparison quarter, retaining original version boundaries."""
import re,hashlib
from pathlib import Path
from collections import Counter
from center import M,V,guard,check,external_output_lock,read,sha
from governance import PLAN,WORK,RULE
from filing_split_sources import BIND,RAW,path
from filing_split_amounts import REPORT,POLICY as BASE
from filing_directory_check import inspect
from filing_revision_replay import parse
from review_amounts import clean
from evidence import save_new
SCRIPT=Path(__file__)
PROOF=WORK/'季度比较主件复核'/sha(SCRIPT)[:16]/'复验.json'
POLICY=dict(BASE,判断规则='检查全部主件原文、目录计数、XML 元素及主表列原位。分开公司重新列报、业务小计、无法确认的错误和后续版本。年度比较值不用于更早期间。',
  独立验收='独立读取原始主件、原件提交包与目录。核全部季度、年内累计和四季合计、接收时间与金额传导。')
def statement(k,t,v):
    f=path(t);main=f.with_name(t['primaryDocument']);idx=f.with_name(k+'-index.htm')
    check(sha(main)==v['primary'],'原报')
    state=inspect(k,idx,v['directory'])
    raw=f.read_bytes()
    block=re.split(rb'(?m)^<DOCUMENT>\r?$',raw)[1]
    part=block.split(b'<TEXT>',1)[1].partition(b'</TEXT>')[0].strip()
    if part.startswith(b'<XBRL>') and part.endswith(b'</XBRL>'):part=part[6:-7].strip()
    ext=main.read_bytes().split(b'<TEXT>',1)[-1].partition(b'</TEXT>')[0]
    ext,n=re.subn(rb'<script\b[^>]*></script>',b'',ext,flags=re.I)
    check(n==1 and ext.strip()==part,'单独发布正文 '+k)
    seq,digest,cx,units,observed,*_=parse(raw,{'Revenues','CostOfGoodsSold'})
    check(digest==v['xml'] and seq==v['instance'],'实例')
    facts=[]
    for i,ns,tag,a,s in observed:
        c=cx[a['contextRef']]
        if '/us-gaap/' not in ns or c.get('dim') or c['identifier']!=t['cik'] or not s:continue
        if units[a['unitRef']]!=['USD'] or a.get('decimals')!='-3':continue
        facts.append((i,c['startDate'],c['endDate'],tag,int(s)))
    return clean(ext.decode('utf-8','replace')),facts,state
def run():
    guard(PROOF,4<<30)
    check(sha(REPORT)=='7e46bef61d2cbde87a7fb83b295bfa6887deec3efd08740efe76f4f1ffd52645' and read(REPORT)['scope']==sha(BIND),'输入')
    cfg=read(BIND);d=read(REPORT)
    data={k:statement(k,t,d['filings'][k]) for k,t in cfg['tasks'].items()}
    state=Counter(v[-1] for v in data.values())
    def page(code,n):return data[cfg['keys'][code][n]][0]
    anchors={
     'LAUR':[(2,'Brazil was classified as a Discontinued Operation for all periods presented'),
       (2,'the operations of the Brazil, Central America, Rest of World and Online & Partnerships segments have been excluded'),
       (2,'For the nine months ended September 30, 2020 2019 (Unaudited) (Unaudited) Revenues $ 739,698')],
     'COHR':[(1,'completed the discontinuance of its tellurium product line'),
       (1,'Prior periods have been restated to present this product line on a discontinued operation basis'),
       (1,'Revenues $ 697 $ 782 $ 1,849 $ 5,076'),
       (2,'Total Revenues 495,340 397,045 Costs, Expenses and Other Expense (Income) Cost of goods sold 330,945')],
     'REGI':[(0,'230,814 219,012 Services 104 28 230,918'),(1,'373,733 332,859 604,547 551,871 Services 29 59 133 87 373,762'),
       (2,'394,824 384,126 999,371 935,997 Services 32 132 165 219 394,856 384,258 999,536'),
       (3,'1,387,149 1,273,406 1,498,011 Services 195 425 127 1,387,344')],
     'AXAS':[(0,'40,594 18,787 Other 36 15 40,630'),(1,'30,915 13,136 71,509 31,923 Other 1 16 37 31 30,916'),
       (2,'41,613 24,707 113,122 56,630 Other 12 15 49 46 41,625 24,722 113,171'),
       (3,'Other 62 75 137 Total Revenue 56,555 86,264 149,167')]}
    markers={c:[[n,page(c,n).index(v),len(v)] for n,v in items] for c,items in anchors.items()}
    checks=[];targets=set()
    for row in d['results']:
        c=row['code'];field=row['field']
        tag='Revenues' if field=='revenue' else 'CostOfGoodsSold'
        master=cfg['keys'][c]
        counter=0
        for role in ('original_report','annual_comparative','cumulative'):
            for j,f in enumerate(row[role]):
                k=master[-1] if role=='annual_comparative' else master[j]
                start,end=f['period']
                values=[i for i,b,e,t,x in data[k][1] if (b,e,t,x)==(start,end,tag,f['amount'])]
                check(k==f['accession'] and values==[q['ordinal'] for q in f['locations']] and len(values)>0,'标签')
                counter+=1
        q=[v['amount'] for v in row['annual_comparative']]
        original=[v['amount'] for v in row['original_report']]
        cum=[v['amount'] for v in row['cumulative']]
        for j,v in enumerate(original):
            check(v%1000==0 and format(v//1000,',') in page(c,j),'主件季度值')
        shown=q[::-1] if c=='LAUR' else q
        label='Cost of goods sold ' if field=='cor' else 'Net revenues $ ' if c=='COHR' else 'Net revenue $ ' if c=='AXAS' else 'Revenues $ '
        sep=' ' if field=='cor' else ' $ '
        seq=label+sep.join(format(v//1000,',') for v in shown)
        anchor=page(c,3).index(seq)
        check(sum(q)==cum[3] and sum(q[:3])==cum[2] and q[3]==original[3],'同口径')
        check(sum(row['ar'])==row['ay'] and q[3]-row['ar'][3]==row['q4_gap'],'原值')
        if c=='COHR' and field=='revenue':check(1849000-697000==original[0]-q[0],'产品线')
        if c=='LAUR':check(sum(original[:2])-sum(q[:2])==824060000 and sum(q[:2])+original[2]==cum[2],'终止经营')
        if c=='REGI':check([q[j]-row['ar'][j] for j in range(4)]==[104000,29000,32000,30000] and sum(q)-sum(row['mr'])==104000,'服务')
        if c=='AXAS':check([q[j]-row['ar'][j] for j in range(4)]==[36000,1000,12000,-49000],'其他收入')
        targets.update(map(tuple,row['uses']))
        checks.append(dict(code=c,field=field,variants=counter,offset=anchor,quarterly=q,authority='ISSUER_COMPARATIVE',
           cumulative=cum,delta=row['q4_gap'],months=row['uses'],eligible=False))
    check(sum(state.values())==16 and len(checks)==5 and len(targets)==26,'覆盖')
    out=dict(plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,program=sha(SCRIPT),source=sha(REPORT),directories=dict(state),
       observations=[list(v) for v in sorted(targets)],anchors=markers,checks=checks,corrected=0,eligible=False,
       review=['LAUR 和 COHR 历史重分类，未逐一证明所有成本变化的组成。','AXAS 和 REGI 含业务小计。REGI 重述季度和比年报总收入少 104000 美元。','保留全部早期版本。到达和衍生影响须另核。'])
    PROOF.parent.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,out),len(targets),state)
    check(read(PROOF)==out,'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
