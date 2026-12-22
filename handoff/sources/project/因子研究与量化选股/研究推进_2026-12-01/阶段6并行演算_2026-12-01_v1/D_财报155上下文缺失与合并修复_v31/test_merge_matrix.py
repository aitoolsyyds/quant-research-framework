"""Independent finite-completion oracle against literal frozen merge semantics."""
from pathlib import Path
from itertools import product
from fractions import Fraction as F
import json
import fiscal_context as m
R=Path(__file__).resolve().parent

def literal(a,q,ad,qd):
 if a is None:return q
 if q is not None and qd>ad:return q
 return a

def run(output):
 results=[]
 for ad,qd in [('2020-12-31','2020-09-30'),('2020-12-31','2020-12-31'),('2020-09-30','2020-12-31')]:
  for ast,qst in product(['FINITE','SOURCE_NULL','HELD'],repeat=2):
   for av,qv in [(F(0),F(3)),(F(11),F(23))]:
    a=dict(value=av if ast=='FINITE'else None,state=ast,dimension='ARY',reportperiod=ad,reason=ast)
    q=dict(value=qv if qst=='FINITE'else None,state=qst,dimension='ARQ',reportperiod=qd,reason=qst)
    possibles=lambda state,value:[None,F(-2),F(0),F(7)]if state=='HELD'else[None]if state=='SOURCE_NULL'else[value]
    values={literal(x,y,ad,qd)for x,y in product(possibles(ast,av),possibles(qst,qv))}
    expect='HELD'if len(values)>1 else'SOURCE_NULL'if values=={None}else'FINITE'
    source=m.components(m.SPEC['JKP153:cash_at'])[0].merge
    chosen,why,required=m.resolve_merge(dict(ARY=a,ARQ=q),source)
    assert chosen['state']==expect,(a,q,chosen,expect)
    if expect=='FINITE':assert chosen['value']==next(iter(values))
    results.append(dict(annual=ast,quarter=qst,ad=ad,qd=qd,annual_value=str(av),quarter_value=str(qv),expected=expect,actual=chosen['state'],required=required,why=why))
 output.write_text(json.dumps(dict(status='PASS',checks=len(results),cases=results,oracle='literal source merge over all finite/NULL completions; no producer resolve used as expected'),indent=2)+'\n');print('PASS',len(results),'merge truth cases')
if __name__=='__main__':
 import argparse
 p=argparse.ArgumentParser();p.add_argument('--output',type=Path,required=True);args=p.parse_args();run(args.output)
