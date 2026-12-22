"""Separate as-filed, restated and mixed-vintage fourth-quarter arithmetic."""
from pathlib import Path
from decimal import Decimal
from center import M,V,check,guard,read,sha,external_output_lock
from governance import PLAN,WORK,RULE
from evidence import save_new
from filing_amendment_q4 import SCOPE,REPORT,LEDGER,BRIDGE,get,POLICY as BASE
from filing_statement_prior_check import numeric
from filing_amendment_review import locate
from symbol_documents import parse
SCRIPT=Path(__file__)
OUT=WORK/'第四季累计金额版本差异'/sha(SCRIPT)[:16]
PROOF=OUT/'交叉回读.json'
POLICY=dict(BASE,独立验收='按原始申报中的年报、九个月累计、修订调整表及直接季度披露核算。用四份原始实例核对相同语境金额。按引用日分别标明尚未披露的件。')
def run():
    guard(OUT,3<<30);OUT.mkdir(exist_ok=True,parents=True)
    cfg=read(SCOPE);refs=read(REPORT)['files']
    check(sha(REPORT)=='a6690ce2149520607511523407191fb44483030eeee8cad7b9bd4bd20f40f3bf' and read(REPORT)['scope']==sha(SCOPE)
      and cfg['ledger']==sha(LEDGER) and cfg['bridge']==sha(BRIDGE) and cfg['plan']==sha(PLAN),'来源')
    cases=[v for z in read(LEDGER)['details'] for v in z['events'] if v['rid']==11703]
    check(len(cases)==2 and all(v['ticker']=='AMAG' and v['cik']=='0000792977' and v['currency']=='USD' for v in cases),'引用')
    v=cases[0];docs={};nums=[]
    for k,i,c,j in zip(cfg['order'],[97,696,300,90],[2,0,0,3],[None,None,949,489],strict=True):
        t=cfg['tasks'][k];p=Path(refs[k]['path'])
        h,_=parse(t,refs[k]);check(all(h['checks'][k] for k in ('cik','form','accession','filed','primary','bytes')),'主件')
        b,r=get(k,cfg['tasks'])
        start=i-(5 if i==97 else 6)
        end='2019-09-30' if c else '2019-12-31'
        check(('Nine Months Ended September 30,' if c else 'Years Ended December 31,') in r[start]
            and r[start+1].split()[c]=='2019' and r[i].startswith('Total revenues'),'报表列')
        val=numeric(r[i])[c];check(val==sum(numeric(r[k])[c] for k in range(start+3,i)),'收入组成')
        pos=b.find(r[i]);check(pos>0 and 'in thousands' in b[pos-850:pos].lower(),'单位')
        value=int(val*1000);nums.append(value)
        x=locate(p.read_bytes(),[dict(tag=v['tag'],cik=t['cik'],begin='2019-01-01',key=['','','',end],
            currency='USD',ordinal=i,ar=value,xml=value)])
        check(x['status']=='READ' and x['facts'][0]['status']=='AS_VENDOR','累计实例 '+k)
        if j:
            a,d,s=numeric(r[j])[-3:]
            check(a+d==s and s==val and a*1000==nums[1 if i==300 else 0] and 'As adjusted' in r[j-2],'调整')
        docs[k]=dict(header=h['checks'],raw=refs[k]['digest'],row=i,printed=r[start:i+1],unit=b[pos-850:pos],
            cumulative=value,instance=x,adjustment=r[j-3:j+1] if j else [])
    y0,a0,a1,y1=nums;ar=a0-y0;mixed=a1-y0;revised=a1-y1
    check(ar==v['ar']==89708000 and mixed==v['mr']==88503000 and revised==89484000 and
         ar-Decimal(v['raw_value'])==revised-Decimal(v['new_value'])==1000 and
         a1-a0-(y1-y0)==Decimal(v['new_value'])-Decimal(v['raw_value'])==-224000,'版本拆解')
    dates={r['observation_date']:[k for k in cfg['order'] if cfg['tasks'][k]['filingDate']>r['observation_date']] for r in cases}
    check([len(dates[k]) for k in sorted(dates)]==[2,1],'未来件')
    result=dict(policy=POLICY,snapshot=V,version=RULE,plan=sha(PLAN),program=sha(SCRIPT),source=sha(REPORT),
      documents=docs,as_filed_subtraction=ar,mixed_subtraction=mixed,revised_subtraction=revised,
      directly_reported=[v['raw_value'],v['new_value']],published_later=dates,eligible=False,applied=0)
    print(save_new(PROOF,result),nums,dates);check(read(PROOF)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
