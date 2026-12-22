"""Reconcile component versus total cost in the actual filings and the printed restatement bridges."""
from pathlib import Path
from center import M,V,guard,read,sha,check,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from filing_amendment_documents import REPORT as REPORT_IN,POLICY as BASE
from filing_amendment_documents import OUT as DOCS,USAGE,LEDGER
from filing_statement_siblings import path,accepted
from symbol_documents import parse
from filing_flow_statement import Reader
from filing_statement_prior_check import numeric
from decimal import Decimal
import re
def get(k,tasks):
 t=tasks[k];ref=accepted(t);h,texts=parse(t,ref);seq=h['primary'][0]
 doc=h['docs'][seq]
 html=Path(ref['path']).read_bytes().split(b'<DOCUMENT>')[doc['position']].split(b'<TEXT>')[1].split(b'</TEXT>')[0]
 r=Reader();r.feed(html.decode('utf-8','replace'));r.close()
 return texts[seq],r.rows

SCRIPT=Path(__file__)
OUT=WORK/'历史引用调整表与成本合计'/sha(SCRIPT)[:16]
PROOF=OUT/'逐期双向核算.json'
POLICY=dict(BASE,目标='解释已取得修订金额早于引用日而与原始和最新两个输入都不同的全部 13 次引用。逐项复查，禁止把案例映射推广至其他发行人。',
 判断规则='核对原报、修订主表及调整表的原文表头、起止期、金额单位与组成项。成本取表内列为成本的费用合计，括号按列示方式处理。调整前、变化金额、调整后和另两版供应商值分别比对。仅能解释口径，不提供更正或可用授权。')
# main rows in original and amendment, bridge row, period heading
CASES={11703:(1236,840,884,'December 31, 2019'),16018:(104,105,260,'June 30,'),16021:(86,87,243,'September 30,'),
       118597:(137,141,318,'March 31,'),118600:(135,142,383,'June 30,')}
def amounts(line):
    return numeric(re.sub(r'\(1\)','',line))
def run():
    guard(OUT,4<<30);OUT.mkdir(exist_ok=True,parents=True)
    doc=read(REPORT_IN);ledger=read(LEDGER);tasks=read(USAGE)['tasks']
    check(sha(REPORT_IN)=='f0e87ef5589e1608602bf38badd2c3f1d1344e41b0461506a6f6b9c239b63fdb' and doc['binding']['ledger']==sha(LEDGER)
      and doc['binding']['usage']==sha(USAGE) and ledger['plan']==sha(PLAN) and ledger['snapshot']==V and ledger['version']==RULE,'输入')
    hot={};keys={}
    for row in ledger['details']:
        for v in row['events']:
            if v['comparison']=='CHANGED' and v['timing']=='EARLIER' and not v['matches_mr'] and not v['matches_ar']:
                n=v['rid'];hot[n]=v;keys.setdefault(n,[]).append(row['key'])
    check(set(hot)==set(CASES) and sum(map(len,keys.values()))==13,'范围')
    results={};matched=0
    for rid,v in hot.items():
        tick=v['ticker'];unit=1000000 if tick=='INSE' else 1000
        a,b,j,period=CASES[rid];section=[];amount=[]
        check(v['currency']=='USD' and v['dimension']=='ARQ' and v['item']==('revenue' if tick=='AMAG' else 'cor'),'列')
        for k,i in [(v['acc'],a),(v['revised'],b)]:
            p=DOCS/(k+'.json');check(sha(p)==doc['files'][k] and any(z['rid']==rid and z['status']=='MATCH' for z in read(p)['results']),'原始实例')
            body,rows=get(k,tasks)
            if tick=='AMAG':
                search='Total revenues $ 75,';start=i-1
                values=[numeric(rows[i])[-1]]
                check(rows[i].startswith('Total revenues') and rows[start].endswith(period),'第四季')
            elif tick=='INSE':
                search='Cost of service (1)';start=i-8
                check(rows[i].startswith(search) and rows[i+1].startswith('Cost of product sales') and '2023' in rows[start+1],'服务及产品成本')
                values=[-amounts(line)[0] for line in rows[i:i+2]]
            else:
                search='License fees and revenue share '+rows[i].split()[5];start=i-(5 if i==b else 4)
                check(tick=='APPS' and rows[i].startswith(search) and rows[i+1].startswith('Other direct costs of revenues') and '2021' in rows[start+1],'分成与其他成本')
                values=[numeric(line)[0] for line in rows[i:i+2]]
            check(period in rows[start] and tasks[k]['reportDate']==v['reportperiod'],'报告期')
            offset=body.index(search);header=body[offset-710:offset]
            check(('in millions' if unit==1000000 else 'in thousands') in header.lower() and period in header,'金额口径')
            amount.append(values)
            section.append(dict(acc=k,raw=read(p)['ref']['digest'],header=header,offset=offset,row=i,main=rows[start:i+2],
                 components=[str(x*unit) for x in values],sum=str(sum(values)*unit)))
        x,y=amount
        check(x[0]*unit==Decimal(v['raw_value']) and y[0]*unit==Decimal(v['new_value']),'直接项')
        for off,(before,after) in enumerate(zip(x,y,strict=True)):
            zz=amounts(rows[j+off])
            if tick=='AMAG':zz=zz[3:]
            z0,z1,z2=zz[:3]
            if tick=='INSE':z0,z1,z2=-z0,-z1,-z2
            check(z0==before and z2==after and z0+z1==z2,'调整表 '+str(rid))
        balance=[int(sum(x)*unit)-v['ar'],int(sum(y)*unit)-v['mr']]
        if tick=='AMAG':check(balance==[-1000,980000],'余差')
        else:
            check(balance==[0,0],'成本合计');matched+=len(keys[rid])
        results[str(rid)]=dict(ticker=tick,reads=keys[rid],item=v['item'],ar=v['ar'],mr=v['mr'],unit=unit,
            statements=section,bridge_row=j,bridge=rows[j-4:j+len(x)],residual=balance,eligible=False)
    check(matched==12,'累计引用')
    result=dict(policy=POLICY,version=RULE,plan=sha(PLAN),snapshot=V,source=sha(REPORT_IN),program=sha(SCRIPT),
       details=results,explained_component_reads=matched,remaining_revenue_reads=1,eligible=False,applied=0)
    print(save_new(PROOF,result),matched);check(read(PROOF)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
