"""Reconcile reported quarterly values against annual and nine-month columns, with no sign coercion."""
from pathlib import Path
from collections import Counter
from decimal import Decimal
from datetime import date
import re
from center import M,V,guard,read,sha,check,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_statement_quarters import FREEZE,REPORT as FILES,accepted,POLICY as BASE
from filing_statement_index import body,Reader,clean
from filing_statement_prior_check import PROOF as PRIOR,numeric
SCRIPT=Path(__file__)
OUT=WORK/'方向量级年度与前三季复算'/sha(SCRIPT)[:16]
REPORT=OUT/'核对.json'
POLICY=dict(BASE,目标='按主表实际列验证单季、年内累计、全年和年报分季明细。明确方向冲突和小额不一致，不改变历史原值。',
 独立验收='不同 HTML 解析方式和人工列的交叉核对。逐字段比较三个单季合计、九个月累计、全年减累计和明细加总。差异即使符合四舍五入可能也需要单列。',
 判断规则='按明确标题定位金额单位、年度、当前列次序。年报季度排序独立确定。成本作为收入扣减的负号单独说明，不对其他字段取绝对值。跨期归属仅用于核对，后来的重列不能填回。')
# Statement positions for Q1, Q2, Q3, nine months, annual, annual breakdown. Column order is checked separately.
LINES={
'BA2010':{'cor':[81,83,84,84,439,1388]},
'DJCO2014':{'revenue':[91,93,94,128,208,432]},
'FTEK2013':{'cor':[100,98,99,99,276,710]},
'FTEK2014':{'cor':[98,98,98,98,289,766]},
'IESC2013':{'gp':[137,148,152,201,385,1028],'revenue':[134,145,149,198,382,1027]},
'UNXLQ2015':{'revenue':[73,86,87,87,329,616]},
'UNXLQ2016':{'revenue':[88,88,89,89,467,790]},
'CMPR2011':{'cor':[107,104,103,103,536,1047]},
'HWCC2020':{'revenue':[90,92,94,94,219,558],'gp':[92,94,96,96,221,559]},
'SPR2011':{'revenue':[43,34,48,48,316,1351]},
'NGVC2014':{'revenue':[72,72,73,73,469,752],'gp':[74,74,75,75,471,754]},
'KLXI2016':{'cor':[81,82,79,79,424,782],'revenue':[78,79,76,76,421,781]}}
def load(t,ref):
    h=body(t,ref).decode()
    rdr=Reader();rdr.feed(h);rdr.close()
    matches=list(re.finditer(r'(?is)<tr\b[^>]*>(.*?)</tr\s*>',h))
    check(len(matches)==len(rdr.rows),'行数')
    return h,rdr.rows,matches
def field(data,currency,kind,n,index,period,slot):
    h,rows,ms=data;text=rows[n];pos=ms[n]
    check(text==clean(pos[1]),'行位置')
    header=clean(h[max(0,pos.start()-70000):pos.start()])[-840:]
    sub=header.lower().replace('i n m illions','in millions');yr=period[:4]
    if slot==5:
        check('quarter' in sub and yr in sub,'季度表 '+kind)
        if kind in ('HWCC','BA','SPR'):
            check('4th 3rd 2nd 1st' in sub or 'fourth quarter third quarter' in sub or
                'december 31, 2011(1) september 29, 2011(2)' in sub,'季度倒序')
        else:check('first' in sub and 'fourth' in sub or
           re.search('march 31.{0,22}june 30.{0,20}september 30',sub),'季度顺序 '+kind)
    else:
        check('statement' in sub and yr in sub,'主表期间 '+kind+' '+str(slot))
        if slot==3:check('nine' in sub or '9 months' in sub,'九月累计')
        if slot in (1,2) and kind=='BA':check('three' in sub,'季度列')
        if currency>1:check(('thousand' if currency==1000 else 'million') in sub,'缺少单位 '+kind+' '+str(slot))
        else:check('$' in sub or '$' in text,'货币列')
    amounts=numeric(text.replace('Cost of revenue (1)','Cost of revenue'))
    check(len(amounts)>index,'金额列 '+text)
    return dict(physical=n,header=header,text=text,position=pos.start(),column=index,scale=currency,
      visible=[str(x) for x in amounts],selected=str(amounts[index]*currency))
def run():
    guard(OUT,6<<30)
    check(sha(FILES)=='6ce89a86a1a01228349c0a863e4db1397c0ccf45a780d4bb7799ff5735f73ead' and
        sha(FREEZE)==read(FILES)['source'] and sha(PRIOR)=='811ec318248c1211457202a77ca682bba582c3c4e2fbc5e3fbd693b9fd8992a5','绑定')
    cfg=read(FREEZE);raw=read(FILES)['files'];result={};states=Counter()
    for k,g in cfg['groups'].items():
        r=g['rows'];code=g['code'];slug=code+r[4]['reportperiod'][:4];spec=LINES[slug]
        check(set(g['items'])==spec.keys(),'科目范围')
        docs=[load(cfg['tasks'][t['acc']],raw[t['acc']]) for t in r[:4]]
        scale=1000000 if code in ('KLXI','SPR','BA') else 1000
        slots=[0,1,2,2,3,3]
        indices=[0,0,0,0 if code in ('DJCO','IESC') else 2,0,0 if code in ('HWCC','BA','SPR') else 3]
        if code=='BA':indices[1:4]=[2,2,0]
        vals={}
        for item,ns in spec.items():
            refs=[]
            for i,(n,doc,col) in enumerate(zip(ns,slots,indices,strict=True)):
                unit=1 if (code=='DJCO' and i<5) or (slug=='UNXLQ2015' and i<2) else scale
                line=field(docs[doc],unit,code,n,col,r[doc]['reportperiod'],i)
                line['acc']=r[doc]['acc'];refs.append(line)
            sign=-1 if code=='BA' else 1
            q1,q2,q3,ytd,annual,direct=[sign*Decimal(t['selected']) for t in refs]
            quarters=[sign*Decimal(t)*scale for t in refs[-1]['visible'][:4]]
            if not indices[-1]:quarters.reverse()
            check(len(quarters)==4 and direct==quarters[3],'季序')
            prior=q1+q2+q3;derived=annual-ytd;vendor=r[3][item]
            status=('DIRECT_CONFLICT' if direct!=vendor else 'YTD_DIFFERENCE' if derived!=vendor else
                'PRIOR_DIFFERENCE' if prior!=ytd else 'TIED')
            states[status]+=1
            vals[item]=dict(refs=refs,sign=sign,annual=str(annual),ytd=str(ytd),first_three=str(prior),quarter=str(direct),
              annual_less_ytd=str(derived),reported_quarters=[str(t) for t in quarters],vendor=vendor,state=status,
              early_gap=str(ytd-prior),annual_gap=str(annual-sum(quarters)),derived_gap=str(derived-vendor),
              original_deltas=[str(v-r[j][item]) for j,v in enumerate([q1,q2,q3,direct,annual])],eligible=False)
        result[k]=dict(name=slug,labels=g['labels'],fields=vals)
    return result,states
def publish():
    out,counts=run()
    result=dict(policy=POLICY,program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,source=sha(FILES),
        prior=sha(PRIOR),cases=out,states=dict(counts),eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(REPORT,result),counts)
    for x in out.values():
        for k,v in x['fields'].items():
            if v['state']!='TIED':print(x['name'],k,v['quarter'],v['annual_less_ytd'],v['early_gap'],v['annual_gap'])
    check(read(REPORT)==result,'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):publish()
