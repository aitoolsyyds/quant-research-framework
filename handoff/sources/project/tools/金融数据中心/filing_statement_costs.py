"""Check signed costs against reported subtotals including genuine credits and scope mismatches."""
from pathlib import Path
from collections import Counter
from decimal import Decimal
import re
from center import M,V,read,sha,check,guard,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from normalize import connect
from filing_sxtc import REPORT as SX,META,TRACE,SCOPE,INDEX,STORE,state,numeric
from filing_sxtc_check import PROOF,POLICY as BASE
from filing_statement_prior import REPORT as PRIOR
from symbol_documents import parse
from filing_flow_statement import Reader
SCRIPT=Path(__file__)
OUT=WORK/'费用方向与毛利对照'/sha(SCRIPT)[:16]
REPORT=OUT/'复查.json'
POLICY=dict(BASE,目标='扣除已有实际引用主表复验的 25 份后，重列 184 份中原始成本为负的全部待核项。',
 判断规则='主表可见收入与毛利差额反推费用，逐项比较原值、结构化标签与手工抄录。单列成本冲减、仅租赁子项和收入漏项。单位为千元时使用原币，按表头年份和列序读取。',
 独立验收='两种解析重新读取主表，与手工列值及原始和重述分区对照。用真实负成本及不可比小计作为反例。',业务边界='原始总额与最新重述金额分开。TKC 购买力日期、GADS 租赁小计、历史证券主体和修订待追证。禁止据此统一翻转成本。')
# cost row, revenue offset, gross offset, column from right (or zero for first), three signed cells in thousands
CASES={
86:(585,-3,1,-1,64525,-42141,22384),99:(1111,-3,1,-1,100443,-61353,39090),
87:(827,-4,4,-3,61544274,-53013405,8530869),89:(880,-4,4,-3,107116184,-84418035,22698149),
88:(679,-4,4,-2,537402,-614010,-76608),90:(637,-4,4,-2,460513,-434694,25819),
167:(684,-4,4,-2,485633,-542530,-56897),168:(677,-4,4,-2,472085,-624494,-152409),
169:(673,-4,4,-2,383956,-463118,-79162),130:(499,-1,1,0,3506,-3506,0),
177:(74,-1,1,0,0,-472,472),194:(394,-1,1,0,0,-500,500),208:(247,-1,1,0,0,-130,130),
196:(74,-1,1,0,15,-1,14)}
def run():
    guard(OUT,4<<30)
    check(sha(PROOF)=='8b023cc1827fec07dd43d071c9c8eeaee282dd208a1fa54c2bff2b429486a6a1' and
      sha(SX)==read(PROOF)['source'] and sha(PRIOR)=='6b86221ca188e60b585c9dca0064ce178f12edaa1a8c1643d42d781a797bca3b','前件')
    sx=read(SX);d=read(TRACE);t=read(SCOPE)['tasks'];idx=read(INDEX)['files']
    check(sha(INDEX)==sx['index'] and sha(TRACE)==sx['trace'] and sha(META)==sx['meta'],'绑定')
    docs={};counts=Counter()
    left=set(d['order'])-set(read(PRIOR)['results'])
    cases=[(j,k,d['fields'][n]) for j,k in enumerate(d['order']) if k in left for n in d['pending'][k]
      if d['fields'][n]['key'][4]=='cor' and d['fields'][n]['ar']<0]
    check(len(left)==184 and len(cases)==22 and {k for j,k,f in cases}==set(sx['documents'])|{d['order'][j] for j in CASES},'范围')
    with connect() as db:
        db.read_parquet(list(read(META)['files']),hive_partitioning=False).create_view('r')
        for j,k,f in cases:
            if k in sx['documents']:
                docs[k]=dict(state='COMPONENT_AND_SIGN',ordinal=f['ordinal'],proof=sha(PROOF),eligible=False)
                counts['COMPONENT_AND_SIGN']+=1;continue
            n,a,b,col,rev,cost,gp=CASES[j];sym,dim,date,end,_=f['key'];year=end[:4]
            check(sha(STORE/(k+'.json.gz'))==idx[k]['file'] and end==t[k]['reportDate'],'原件')
            rows=state(k)['rows'];loc=[n+a,n,n+b]
            ref=d['docs'][k]['ref'];p=Path(ref['path']);check(sha(p)==ref['digest'],'申报')
            h,_=parse(t[k],ref)
            check(all(h['checks'][s] for s in ('cik','accession','primary','filed','form','bytes')),'索引')
            pos=h['docs'][h['primary'][0]]['position']
            body=p.read_bytes().split(b'<DOCUMENT>')[pos].split(b'<TEXT>',1)[1].split(b'</TEXT>',1)[0]
            reader=Reader();reader.feed(body.decode());reader.close()
            title=' '.join(a for r in rows[n-24:n+a] for a in r[3:1:-1] if a)[-550:]
            check(year in title and 'thousand' in title.lower(),title)
            if sym=='TKC':check('Turkish Lira' in title and f['currency']=='TRY','土耳其里拉')
            elif sym=='CCM':check('RMB RMB RMB US$' in title and f['currency']=='CNY','人民币')
            else:check(f['currency']=='USD','币种')
            lines=[reader.rows[i] for i in loc]
            check(lines==[rows[i][2] for i in loc] and all(rows[i][4] for i in loc),'主表')
            for line,m in zip(lines,[rev,cost,gp]):
                check(numeric(re.sub(r'(?<!\S)-(?!\S)','0',line))[col]==m,line)
            ar,mr=db.execute("""select dimension,date,revenue,cor,gp from r where ticker=? and reportperiod=?
              and dimension in (?,?) order by 1""",[sym,end,dim,'M'+dim[1:]]).fetchall()
            revenue,expense,profit=(int(x) for x in ar[2:])
            check(ar[1]==date and expense==cost*1000==f['ar']==-Decimal(f['xml']) and profit==revenue-expense,'金额')
            if sym=='GADS':
                check(lines[-1].startswith('Net rental income') and rev+cost==gp and revenue!=rev*1000,'租赁')
                status='RENTAL_SUBTOTAL'
            else:
                check('gross' in lines[-1].lower() and revenue==rev*1000,'主表收入')
                if gp==rev-cost:
                    check(profit==gp*1000 and sym in ('VANI','CMRO'),'负费用')
                    status='CREDIT_SUPPORTED'
                else:
                    check(gp==rev+cost and profit!=gp*1000,'费用方向')
                    status='COST_SIGN_CONFLICT'
            docs[k]=dict(state=status,ordinal=f['ordinal'],key=f['key'],ref=ref,header=title,positions=loc,lines=lines,
                 currency=f['currency'],scale=1000,column=col,reported=[rev,cost,gp],xml=f['xml'],original=list(ar),latest=list(mr),eligible=False)
            counts[status]+=1
    check(counts==dict(COMPONENT_AND_SIGN=8,COST_SIGN_CONFLICT=10,CREDIT_SUPPORTED=3,RENTAL_SUBTOTAL=1),'分类')
    result=dict(version=RULE,snapshot=V,plan=sha(PLAN),policy=POLICY,program=sha(SCRIPT),proof=sha(PROOF),source=sha(TRACE),index=sha(INDEX),
       meta=sha(META),prior=sha(PRIOR),scope=sha(SCOPE),records=docs,counts=dict(counts),eligible=False,applied=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(REPORT,result),counts);check(read(REPORT)==result,'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
