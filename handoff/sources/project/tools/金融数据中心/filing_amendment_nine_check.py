"""Replay original and subsequent nine-month facts, never splicing a later comparative into a prior period."""
from pathlib import Path
from collections import Counter,defaultdict
from datetime import date,datetime,timedelta
from decimal import Decimal
from center import M,V,guard,read,sha,check,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_amendment_forms_check import inspect
from filing_amendment_nine import SCOPE,REPORT,TIMES,POLICY as BASE
from filing_amendment_notes import PROOF as NOTES
SCRIPT=Path(__file__)
OUT=WORK/'表单差异季度分解'/sha(SCRIPT)[:16]
PROOF=OUT/'累计与季度.json'
POLICY=dict(BASE,目标='按原始披露时序验证差异季度倒算与直接披露是否相同。',判断规则='仅早于原年度、报告期即九个月截止日、结构化语境一致且时钟可核的原始季报进入初始倒算。其余列作比较。',业务边界='精确的算术解释不证明供应商推导方法。披露矛盾、金额精度及身份连续性另验。禁止把已知错年件用于倒算。')
def prior(t,v,x):
    if not x['verified'] or t['reportDate']!=x['end'] or t['form']!='10-Q' or x['form']!=t['form']:return False
    return datetime.fromisoformat(t['acceptanceDateTime'])<datetime.fromisoformat(v['raw_time'])
def run():
    guard(OUT,3<<30);c=read(SCOPE);refs=read(REPORT);note=read(NOTES)
    check(sha(REPORT)=='5d07edc09a1b96d539cb52b5ec7ab6c5162a163f0fb701e0f630999666ed4c4f'
      and sha(NOTES)=='4c70d77c537ce72d87b293cc4454409e56936bf5c7f7310a79ce5d72586162a9'
      and refs['scope']==sha(SCOPE) and c['series']==sha(TIMES) and c['plan']==sha(PLAN),'输入')
    tasks=c['tasks'];group=defaultdict(list);requests={};observed={};docs={}
    for rid,row in c['items'].items():
        v=row['request']
        for x in row['lines']:
            n=len(requests);k=x['acc'];requests[n]=(rid,x)
            check(tasks[k]['filingDate']==x['filed'] and tasks[k]['cik']==v['cik'],'主体')
            group[k].append(dict(v,rid=n,begin_day=x['begin'],reportperiod=x['end'],candidate=x['amount']))
    check(group.keys()==refs['files'].keys()==tasks.keys(),'全部文件')
    for k,wants in group.items():
        t=tasks[k];d=inspect(t,refs['files'][k],wants);h=d['header']
        check(d['state']=='READ' and len(wants)==len(d['results']),'缺少实例 '+k)
        docs[k]=dict(checks=h['checks'],instance=d['instance'],labels=d['labels'],source=d['receipt']['digest'])
        for item in d['results']:
            i=item['rid'];rid,x=requests[i];v=c['items'][rid]['request']
            check(x['acc']==k and i not in observed,'定位')
            observed[i]=dict(rid=rid,**x,hits=item['hits'],state=item['status'],stamp=t['acceptanceDateTime'],
               verified=item['status']=='MATCH' and h['checks']['timestamp'] and d['labels'].get('EntityCentralIndexKey')==[t['cik']]
                    and d['labels'].get('DocumentPeriodEndDate')==[t['reportDate']] and k!=note['lgnd'][1])
    check(observed.keys()==requests.keys(),'遗漏')
    stats=Counter();results={}
    for rid,row in c['items'].items():
        v=row['request'];lines=[observed[i] for i in sorted(observed) if observed[i]['rid']==rid]
        years={x['acc']:x for x in lines if x['kind']=='YEAR'};old=years[v['acc']]
        check(sum(x['kind']=='YEAR' for x in lines)==len(years)==2 and old['stamp']==v['raw_time']
          and years[v['revised']]['stamp']==v['stamp'],'年度')
        early=[]
        for x in lines:
            if x['kind']!='NINE':continue
            check(date.fromisoformat(x['end'])+timedelta(days=1)==date.fromisoformat(v['begin_day']) and x['begin']==old['begin'],'期限')
            x['prior']=prior(tasks[x['acc']],v,x)
            if x['prior']:early.append(Decimal(x['amount']))
            if x['verified'] and old['verified']:
                x['difference_vs_direct']=str(Decimal(old['amount'])-Decimal(x['amount'])-Decimal(v['raw_value']))
        if not old['verified'] or len(set(early))!=1:status='UNRESOLVED';value=None
        else:
            value=str(Decimal(old['amount'])-early[0])
            matches=(Decimal(value)==v['ar'],Decimal(v['raw_value'])==v['ar'])
            status={(True,True):'BOTH',(True,False):'SUBTRACTION_ONLY',(False,True):'DIRECT_ONLY',(False,False):'NEITHER'}[matches]
        stats[status]+=1
        results[rid]=dict(request=v,lines=lines,prior_calculation=value,status=status,eligible=False)
    lg=results['132866']
    check(lg['status']=='SUBTRACTION_ONLY' and lg['prior_calculation']=='14736000' and
         sum(x.get('prior',False) for x in lg['lines'])==1 and len(results)==12,'已知例')
    out=dict(policy=POLICY,program=sha(SCRIPT),scope=sha(SCOPE),notes=sha(NOTES),input=sha(REPORT),snapshot=V,version=RULE,plan=sha(PLAN),
        documents=docs,results=results,counts=dict(stats),positions=len(requests),applied=0,eligible=False)
    OUT.mkdir(exist_ok=True,parents=True);print(save_new(PROOF,out),stats,len(observed));check(read(PROOF)==out,'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
