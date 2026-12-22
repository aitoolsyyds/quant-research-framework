"""Recompute period deltas from independent signed observations and raw EDGAR rows."""
from decimal import Decimal
from collections import Counter
from pathlib import Path
from center import M,V,read,sha,guard,check,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from symbol_documents import parse
from filing_statement_totals import REPORT,FREEZE,FILES,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'季度合计与主表差异复验'/sha(SCRIPT)[:16]
PROOF=OUT/'复验.json'
POLICY=dict(BASE,独立验收='对主表六个位置逐项转录检查。按报告中列示的正负方向读取，保留直接金额与推导金额，未应用更正。时期与申报号逐笔对应。')
# Unscaled Q1, Q2, Q3, nine months, year, standalone fourth quarter as displayed, followed by monetary exponents.
VALUES={
 'BA2010':{'cor':('-12144 -12540 -13746 -38430 -51843 -13413','666666')},
 'DJCO2014':{'revenue':('9951000 10828000 11147000 31926000 43423000 11497','000003')},
 'FTEK2013':{'cor':('13052 17227 18455 48734 62521 13787','333333')},
 'FTEK2014':{'cor':('10810 11677 11582 34069 43889 9820','333333')},
 'IESC2013':{'gp':('17980 15996 15653 49628 66960 17331','333333'),'revenue':('127264 121995 121552 370810 494593 123782','333333')},
 'UNXLQ2015':{'revenue':('6750 1362127 1498 2867 3757 -890','003333')},
 'UNXLQ2016':{'revenue':('850 957 907 2714 4100 -1386','333333')},
 'CMPR2011':{'cor':('62833 78834 70738 212405 287806 75401','333333')},
 'HWCC2020':{'revenue':('83533 66777 70247 220557 286017 65460','333333'),'gp':('19592 14236 14990 48818 63049 14231','333333')},
 'SPR2011':{'revenue':('1049.6 1465.6 1129.7 3644.9 4863.8 1218.9','666666')},
 'NGVC2014':{'revenue':('120580 130343 134036 384959 520674 135715','333333'),'gp':('35381 38753 38612 112746 151502 38756','333333')},
 'KLXI2016':{'cor':('323.9 315.3 279.1 918.3 1202.4 284.1','666666'),'revenue':('431.5 412.7 365.0 1209.2 1567.4 358.2','666666')}}
def run():
    guard(OUT,4<<30)
    check(sha(REPORT)=='72681d6e3ad4857e19699a656ed6481786af8fdf52199cac6c52458afc6725b1' and
       sha(FILES)==read(REPORT)['source'] and sha(FREEZE)==read(FILES)['source'],'依据')
    cfg=read(FREEZE);src=read(REPORT);refs=read(FILES)['files'];amounts={};cases=Counter();status=Counter();used=set()
    for k,r in src['cases'].items():
        g=cfg['groups'][k];name=r['name'];rows=g['rows'];texts={}
        for field in rows[:4]:
            acc=field['acc'];t=cfg['tasks'][acc];h,doc=parse(t,refs[acc])
            check(all(h['checks'][c] for c in ('primary','cik','accession','form','filed','bytes')),'原件')
            texts[acc]=doc[h['primary'][0]];used.add(acc)
            status['count_check' if h['checks']['documents'] else 'count_review']+=1
        check(set(VALUES[name])==set(r['fields']),'科目')
        amounts[name]={}
        for item,(words,exps) in VALUES[name].items():
            v=r['fields'][item];raw=[]
            for j,(position,s,exp) in enumerate(zip(v['refs'],words.split(),exps,strict=True)):
                acc=rows[[0,1,2,2,3,3][j]]['acc']
                x=Decimal(s);value=x*10**int(exp)
                text=position['text'];token=format(abs(x),',f')
                if x<0:token='('+token+')'
                check(position['acc']==acc and text in texts[acc] and token in text.replace(' ','') and
                     value==Decimal(position['selected']) and int(position['scale'])==10**int(exp),'可见原文 '+name)
                raw.append(-value if name=='BA2010' else value)
            a,b,c,t,annual,q=raw;orig=rows[3][item]
            check([a,b,c,annual]==[rows[j][item] for j in (0,1,2,4)],'原始输入 '+name)
            check(Decimal(v['early_gap'])==t-a-b-c and Decimal(v['derived_gap'])==annual-(orig+t) and
               Decimal(v['quarter'])==q and v['vendor']==orig,'期间金额')
            if q!=orig:
                check(name.startswith('UNXLQ') and q==-orig and annual==t+orig,'方向冲突')
                state='DIRECT_CONFLICT'
            elif annual!=t+orig:
                check(name=='IESC2013' and t+1000==a+b+c and annual==q+a+b+c,'前三季累计差额')
                state='YTD_DIFFERENCE'
            else:
                check(annual==a+b+c+q and t==a+b+c,'季度复算')
                state='TIED'
            check(state==v['state'],'分类');cases[state]+=1
            amounts[name][item]=dict(original=orig,shown=str(q),derived=str(annual-t),state=state)
    check(len(used)==48 and cases==src['states'] and len(amounts)==12,'分母')
    result=dict(version=RULE,plan=sha(PLAN),snapshot=V,policy=POLICY,program=sha(SCRIPT),source=sha(REPORT),
        counts=dict(cases),headers=dict(status),amounts=amounts,eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,result),cases,status);check(read(PROOF)==result,'复查')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
