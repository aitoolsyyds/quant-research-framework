"""Verify source-specific interpretation candidates against a second extraction path; refuse changes to vendor values."""
import re
from collections import Counter
from pathlib import Path
from decimal import Decimal
from center import V,M,read,guard,sha,check,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_usage_supplier import PROOF as SUP,CASES,LEDGER,SCOPE,POLICY as BASE
from filing_usage_documents import OUT as DOCS
from filing_usage_terms import OUT as TERMS,BIND
from symbol_documents import parse
SCRIPT=Path(__file__)
OUT=WORK/'原表差异独立复核与隔离'/sha(SCRIPT)[:16]
PROOF=OUT/'核对版本.json'
FINAL=DOCS/'引用复验-511-c3877c6fc32a8513.json'
POLICY=dict(BASE,目标='独立验证明确的千元、百万元和错年列。核对前期差额和历史引用，不覆盖原件及供应商。',独立验收='从正文重新定位年份、期间、单位、合计与分项，独立核对结构化实例。按实际财报主键验证与供应商一致的原始值不可再乘倍数。',完成条件='只允许本次验证视图按申报、原始位置与摘要精确匹配。还原后与原值完全一致。供应商到达未知及各日期冲突不赋予正式资格。')
def raw_doc(k,t,p):
    h,texts=parse(t,p['receipt'])
    check(h['checks']==p['checks'] and all(v for n,v in h['checks'].items() if n!='documents'),'提交身份')
    return texts[h['primary'][0]]
def amounts(s,cik):
    if cik=='0001617898':
        m=re.search(r'Year Ended January 31, 2016 First Second Third Fourth Quarter Quarter Quarter \(3\) Quarter \(4\) Revenues \$ ([\d.]+) \$ ([\d.]+) \$ ([\d.]+) \$ ([\d.]+) Cost of sales ([\d.]+) ([\d.]+) ([\d.]+) ([\d.]+)',s)
        check(m and '(In millions, except share and per share data) 1. DESCRIPTION' in s[:m.start()],'第四季度')
        vals=[Decimal(v)*1000000 for v in m.groups()]
        return {'SalesRevenueNet':vals[3],'CostOfGoodsAndServicesSold':vals[7]}
    if cik=='0000718332':
        m=re.search(r'STATEMENTS OF OPERATIONS \(In thousands, except share and per share amounts\) \(Unaudited\) Three Months Ended Nine Months Ended March 30, March 24, March 30, March 24, 2014 2013 2014 2013 REVENUES: \$ ([\d,]+)',s)
        check(m and 'United States $ 10,666' in s and 'Foreign countries 246' in s,'千元与地区')
        x=Decimal(m[1].replace(',',''));check(x==10666+246,'地区合计')
        return {'Revenues':x*1000}
    check(cik=='0001807887','范围')
    check('June 30, 2021 June 30, 2021 June 30, 2020 June 30, 2020 Net revenue $ 914,492 $ 1,890,517 $ 559,851' in s,'原表年份')
    check('Product Sales $ 898,053' in s and 'Service revenue/other 16,439' in s and 'Gross margin 750,737' in s,'分项')
    revenue=898053+16439
    return {'Revenues':revenue,'CostOfRevenue':revenue-750737}
def run():
    guard(OUT,3<<30)
    raw=read(SUP);cases=read(CASES);cfg=read(SCOPE);doc=read(FINAL);terms=read(BIND)
    check(sha(FINAL)=='dc795c1ff84fa39fbf209c88d37bdcc4e5ce080c42b35750eb9282ab177a61b6' and
        sha(SUP)=='8e8191c3b7865093e413c5612090aa222db31db124577d986dd56f0a95a314a4' and sha(CASES)==raw['cases'] and
        sha(BIND)=='7a86c4e90abaa669060020a7e7d6776b2853955e17278578581aa951c6887535' and
        sha(SCOPE)==doc['source']==raw['source']==terms['scope'] and sha(PLAN)==doc['plan'],'输入')
    evidence={};lines={};corrections=[];keys=set()
    for c in cases['candidates']:
        i=c['index'];e=cfg['events'][i];k=e['acc'];f=DOCS/(k+'.json');t=cfg['tasks'][k]
        check(sha(f)==doc['files'][k] and e['pos']==c['pos'] and e['start_day']==c['start'] and e['end_day']==c['end'] and
            e['scope']=='EXACT' and e['unit']==c['unit']=='USD' and e['ns']==c['ns']=='us-gaap' and t['cik']==c['cik'] and e['tag']==c['tag'],'核验主键')
        d=read(f)['raw'];text=raw_doc(k,t,d);amount=amounts(text,c['cik'])[c['tag']]
        x,=[v for v in d['results'] if v['rid']==i]
        check(d['receipt']['digest']==c['origin'] and x['status']=='MATCH' and x['hits'] and all(Decimal(v[-1])==Decimal(c['source_value']) for v in x['hits'])
          and amount==c['statement_value'] and Decimal(c['source_value'])!=amount,'原申报校验')
        key=(k,c['origin'],e['pos'],e['ns'],e['tag'],e['unit'],c['start'],c['end'])
        check(key not in keys,'多次赋值');keys.add(key)
        links=[v for v in raw['entries'] if v['rid']==c['rid']]
        check(links and all(Decimal(v['values'][0])==amount for v in links),'误改原报风险')
        corrections.append(dict(c,decision='CONFIRMED_PRINTED_VALUE_ONLY',recheck=sha(f),raw_hits=x['hits'],vendor_change=False,
            uses=[v['key'] for v in links],availability='UNPROVEN',valid_in_research=False))
    for k,t in terms['tasks'].items():
        if t['cik']!='0001807887':continue
        f=TERMS/(k+'.json');d=read(f);s=raw_doc(k,t,d)
        check(d['source']==sha(BIND) and not d['flags'] and len(d['results'])==1 and d['results'][0]['status']=='MATCH','季度证据')
        item=d['results'][0];pos=item['rid'];evidence[k]=sha(f)
        if pos=='257_24':pattern='Income 976,025 177,925 Cost of Goods Sold 352,037 57,320 Gross Profit 623,988'
        elif pos in ('257_25','257_26'):pattern='Net Sales 1,212,084 976,025 Cost of Goods Sold 298,588 357,020 Gross Profit 913,496 619,005'
        else:
            check(pos=='257_29','半年度')
            pattern='Net Sales 1,353,642 914,492 2,565,726 1,890,517 Cost of Goods Sold 410,642 163,755 709,231 515,792 Gross Profit 943,000 750,737 1,856,496 1,374,725'
        lines[pos]=dict(accession=k,received=t['acceptanceDateTime'],offset=s.index(pattern),excerpt=pattern,cost=int(item['hits'][0][-1]))
    check(len(lines)==4 and lines['257_24']['cost']==976025-623988 and lines['257_25']['cost']==lines['257_26']['cost']==976025-619005
        and lines['257_29']['cost']==1890517-1374725,'收入成本毛利')
    values=[lines['257_29']['cost']-lines[i]['cost'] for i in ('257_24','257_25','257_26')]
    check(values==[163755,158772,158772] and lines['257_25']['received']<lines['257_29']['received']<lines['257_26']['received'],'前后口径')
    check(len(corrections)==7 and len({x['rid'] for x in corrections})==5,'范围')
    existing={tuple((z['filing'],z['index'])):z['source_value'] for z in corrections}
    trial=existing.copy()
    for c in corrections:trial[c['filing'],c['index']]=str(c['statement_value'])
    check(all(trial[k]!=v for k,v in existing.items()),'仅验证视图')
    for k in trial:trial[k]=cfg['events'][k[1]]['raw_value']
    check(trial==existing,'回退')
    obj=dict(program=sha(SCRIPT),policy=POLICY,plan=sha(PLAN),version=RULE,snapshot=V,source=sha(SCOPE),documents=sha(FINAL),supplier=sha(SUP),
        cases=sha(CASES),terms=sha(BIND),proofs=evidence,lase=lines,cost_combinations=values,interpretations=corrections,
        rollback='VERIFIED_IN_MEMORY_ONLY',vendor_method='UNPROVEN',eligible=False,applied=0)
    OUT.mkdir(exist_ok=True,parents=True);print(save_new(PROOF,obj),len(corrections),values);check(read(PROOF)==obj,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
