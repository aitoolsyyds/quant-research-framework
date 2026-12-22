"""Reproduce each type of lead with full Decimal precision from the reviewed raw locators."""
from pathlib import Path
from collections import defaultdict,Counter
from decimal import Decimal
from center import M,V,guard,read,sha,check,external_output_lock
from evidence import save_new
from governance import WORK,PLAN,RULE
from normalize import connect
from filing_flow_patterns import MATCH,ROWS,REPORT,POLICY as BASE,PROOF as LOC
from filing_flow_links import INDEX,USES
SCRIPT=Path(__file__)
OUT=WORK/'差异归因线索独立回查'/sha(SCRIPT)[:16]
PROOF=OUT/'复验.json'
POLICY=dict(BASE,独立验收='逐字段核对所有同期间科目、跨申报先后、累计数、金额精度和引用数。核对没有线索、多个候选及不得越期匹配的反例。')
def decide(row,fact):
    a,pub,form,start,t,pos,x,y,z=row
    k,d,r,b,name,j,v=fact;pair=None
    if k!=a:
        if (t,start)!=(name,b):return
        kind='EARLIER' if d<pub else 'LATER' if d>pub else 'SAME_DAY'
    else:
        if (pub,form)!=(d,r):return
        if name==t:
            if b<start:kind='LONGER'
            elif b==start and j==pos:kind='ANCHOR'
            else:return
        elif start==b:kind='COMPANION'
        else:return
    plus=minus=False
    if kind=='COMPANION':
        if x and y:
            plus=y+v==x;minus=y-v==x
        if not (plus or minus or (v==x and x!=0)):return
        if plus:
            if (t,name)==('CostOfGoodsSold','CostOfServices'):pair='GOODS_SERVICES'
            if (t,name)==('RevenueFromContractWithCustomerExcludingAssessedTax','RevenueNotFromContractWithCustomer'):pair='CONTRACT_OTHER'
    return kind,x==v,y==v,z==v,plus,minus,pair
def tests():
    t='CostOfGoodsSold';o='CostOfServices'
    def hit(acc='a',day='2',tag=o,start='b',amount='2',ar=10):
        result=decide(('a','2','Q','b',t,'9',ar,Decimal('8'),None),(acc,day,'Q',start,tag,'9',Decimal(amount)))
        return None if not result else (result[0],result[-1])
    check(hit()==('COMPANION','GOODS_SERVICES') and hit(amount='2.00000001') is None and
      hit('b','3') is None and hit('a','1') is None and hit(start='a') is None and hit(ar=0,amount='8') is None and
      hit('b','1',t)==('EARLIER',None) and hit('b','2',t)==('SAME_DAY',None) and hit('b','3',t)==('LATER',None)
      and hit(tag=t,start='a')==('LONGER',None) and hit('b','3',t,'a') is None and hit(tag=t)==('ANCHOR',None),'反例')
    return 12
def run():
    guard(OUT,5<<30)
    check(sha(REPORT)=='427f69f149b64ac9a5d4891aefe24e7ce8036277196a77a85f37d0427113eec9'
       and read(REPORT)['source']==sha(LOC) and all(sha(Path(k))==h for d in (read(REPORT)['files'],read(LOC)['parts']) for k,h in d.items()),'摘要')
    with connect() as db:
        q=db.execute
        for name,file in [('i',str(INDEX)),('u',str(USES)),('m',str(MATCH)),('r',str(ROWS))]:
            db.read_parquet(file).create_view(name)
        check(q('select count(*) from i').fetchall()[0][0]==28153,'分母')
        cols=','.join('"'+x[0]+'"' for x in q('select * from i limit 0').description)
        check(not q('select * from i except all select '+cols+' from r').fetchall(),'字段')
        keys='ticker,dimension,date,reportperiod,item'
        history=Counter(q('select '+keys+' from u').fetchall())
        expected=Counter(q('select '+keys+',cik,ns,currency,tag,pos,acc,pub,form,begin_day,val,rel,equals_ar,equals_sec,equals_mr,add_to_sec,subtract_from_sec,composition from m').fetchall())
        ref=q('select '+keys+',cik,ns,currency,acc,original_form,begin_day,tag,pos,ar,amount,mr,anchors,later,later_ar,later_sec,later_mr,first_later_ar,earlier,same_day,longer,longer_ar,companion_ar,additions,subtractions,defined_pair,historic_reads,lead_types,priority from r').fetchall()
        groups=defaultdict(lambda:defaultdict(list))
        for row in ref:groups[row[5]][row[6],row[7],row[3]].append(row)
        totals=Counter();pairs=Counter();by=defaultdict(Counter);seen=set()
        for f in read(LOC)['parts']:
            facts=defaultdict(list)
            for c,ns,t,u,j,b,e,a,d,form,x in q('select * from read_parquet(?)',[f]).fetchall():
                facts[c,ns,u,e].append((a,d,form,b,t,j,x))
            for c in {k[0] for k in facts}:
                for (ns,u,e),entries in groups.pop(c).items():
                    for row in entries:
                        key=row[:5];k,form,start,t,pos,x,y,z=row[8:16];vals=Counter();later=[]
                        for a,d,r,b,tag,j,v in facts[c,ns,u,e]:
                            h=decide((k,row[2],form,start,t,pos,x,y,z),(a,d,r,b,tag,j,Decimal(v)))
                            if h is None:continue
                            check(expected.pop((*key,c,ns,u,tag,j,a,d,r,b,v,*h),0)==1,'线索位置')
                            kind,old,sec,mr,add,sub,pair=h
                            totals[kind]+=1;vals[kind]+=1
                            if kind=='LATER':
                                if old:later.append(d)
                                vals['sec']+=sec;vals['mr']+=mr
                            if old:vals[kind+'_old']+=1
                            vals['add']+=add;vals['sub']+=sub
                            if pair:pairs[pair]+=1;vals['pair']+=1
                        leads=sum([bool(later),bool(vals['LONGER_old']),bool(vals['COMPANION_old']),bool(vals['add']+vals['sub'])])
                        n=history.pop(key,0)
                        check(row[16:-1]==(1,vals['LATER'],len(later),vals['sec'],vals['mr'],min(later,default=None),vals['EARLIER'],
                          vals['SAME_DAY'],vals['LONGER'],vals['LONGER_old'],vals['COMPANION_old'],vals['add'],vals['sub'],vals['pair'],n,leads),'分类')
                        check(key not in seen,'重复字段');seen.add(key)
                        bucket=by[row[-1] or 'OTHER']
                        bucket.update(dict(fields=1,later_ar=int(bool(later)),later_sec=int(bool(vals['sec'])),no_lead=int(leads==0),
                          paired=int(bool(vals['pair'])),usage=n,used_fields=int(n>0)))
        check(len(seen)==28153 and not history and not expected and not groups and totals==read(REPORT)['counts'],'完整')
    result=dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,source=sha(REPORT),
        counts=dict(totals),pairs=dict(pairs),groups={k:dict(v) for k,v in by.items()},tests=tests(),eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,result),pairs,by)
    check(read(PROOF)==result,'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
