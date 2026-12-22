"""Recreate every observed and missing locator classification in Python from separate source streams."""
from pathlib import Path
from datetime import date
from decimal import Decimal
from collections import Counter,defaultdict
from center import M,V,guard,check,external_output_lock,read,sha
from governance import PLAN,WORK,RULE
from normalize import connect
from filing_flow_scan import FREEZE,REPORT,PROOF as CONTROL,POLICY as BASE
from filing_versions_facts import FIELDS,STATS
from evidence import save_new
SCRIPT=Path(__file__)
OUT=WORK/'季度年度原表三项复核'/sha(SCRIPT)[:16]
PROOF=OUT/'复验.json'
POLICY=dict(BASE,独立验收='原始季度与年度分开读取，逐年按自然主键、申报号、字段、原序号和十进制重建。核对空值和全部没有证据的记录。重新匹配 275 个已定位字段、5 组原件和两期 ADTX。')
def label(tag):
    if tag=='GrossProfit':return 'gp'
    if tag in {'Revenue','Revenues','SalesRevenueNet','RevenueFromContractWithCustomerIncludingAssessedTax',
       'RevenueFromContractWithCustomerExcludingAssessedTax'}:return 'revenue'
    if tag in {'CostOfGoodsSold','CostOfGoodsAndServicesSold','CostOfRevenue','CostOfSales'}:return 'cor'
def classify(dim,accession,pub,form,unit,ar,mr,values):
    same=[t for t in values if t[0]==pub and t[1]==form and t[1] is not None]
    begin,end=(75,105) if dim=='ARQ' else (350,380)
    period=[t for t in same if begin<=t[3]<=end]
    valid=[t for t in period if t[2]==unit]
    nums={Decimal(t[-1]) for t in valid}
    if accession is None:state='NO_ACCESSION'
    elif not values:state='NO_LOCATOR'
    elif not same:state='FORM_DATE'
    elif not period:state='DURATION'
    elif not valid:state='UNIT'
    elif len(nums)>1:state='MULTIPLE'
    elif len(valid)>1:state='DUPLICATE_VALUE'
    elif ar is None:state='EMPTY_INPUT'
    elif ar in nums:state='AR_MATCH'
    elif mr in nums:state='MR_ONLY'
    else:state='OTHER'
    locator=valid[0][4:] if len(valid)==1 else (None,)*5
    return (len(values),len(same),len(period),len(valid),len(nums),*locator,state)
def tests():
    def item(day=90,x='0',currency='USD',when='2021-01-01'):return (when,'10-Q',currency,day,None,None,None,None,x)
    rows=[
      (None,None,[], 'NO_LOCATOR'),(0,1,[item(75)],'AR_MATCH'),(1,0,[item(105)],'MR_ONLY'),
      (0,1,[item(106)],'DURATION'),(0,1,[item(74)],'DURATION'),(0,1,[item(currency='EUR')],'UNIT'),
      (0,1,[item(when='2021-01-02')],'FORM_DATE'),(None,0,[item()],'EMPTY_INPUT'),(0,1,[item(),item(x='0.00')],'DUPLICATE_VALUE'),
      (0,1,[item(),item(x='1')],'MULTIPLE'),(0,1,[item(x='0.1')],'OTHER'),(-734,734,[item(x='734')],'MR_ONLY')]
    for ar,mr,vals,expect in rows:
        check(classify('ARQ','acc','2021-01-01','10-Q','USD',ar,mr,vals)[-1]==expect,'反例')
    return len(rows)
def run():
    guard(OUT,5<<30)
    check(sha(REPORT)=='27f8d89a17e1cbfc6b1e64712f3218ffdcdc1a2a5070a4d1c267180cf41f5521' and
       read(REPORT)['source']==sha(FREEZE) and read(FREEZE)['control']==sha(CONTROL) and
       sha(FIELDS)==read(STATS)['fields'] and sha(STATS)=='b415eb36e5e2769109b149e65269feb507cb70a5b273bb18700ef220cf1547d5','分区依据')
    cfg=read(FREEZE);src=read(REPORT)
    for group in (cfg['raw'],cfg['mapped'],cfg['sec'],src['files']):
        check(all(sha(Path(f))==h for f,h in group.items()),'来源摘要')
    total=Counter();by_dim=Counter();controls={};parts={};stream=Counter()
    OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db:
        q=db.execute
        for name,files in (('r',cfg['raw']),('m',cfg['mapped']),('s',cfg['sec'])):
            db.read_parquet(list(files),hive_partitioning=False).create_view(name)
        prior=q("""select code,dimension,date,reportperiod,item,old_value,mr_value,acc,position_idx from read_parquet(?)
           where item<>'assets' and support='MR_ONLY'""",[str(FIELDS)]).fetchall()
        old={r[:5]:r[5:] for r in prior}
        check(len(old)==len(prior)==275,'历史输入')
        q("""create temp table latest as select ticker,dimension,reportperiod,fiscalperiod,revenue,cor,gp
          from r where dimension in ('MRQ','MRY')""")
        q("""create temp table facts as select cik,acc,end_day,filed_day,form_name,unit,start_day,tag,taxonomy_ns,position_idx,raw_value
          from s where start_day is not null""")
        for target in sorted(src['files']):
            year=Path(target).parent.name
            guard(OUT,4<<30)
            q("""create or replace temp table ar as select ticker,dimension,date,reportperiod,fiscalperiod,revenue,cor,gp
               from r where dimension in ('ARQ','ARY') and left(date,4)=?""",[year])
            def index(query,limit):
                rows=q(query).fetchall()
                out={r[:limit]:r[limit:] for r in rows}
                check(len(rows)==len(out),'主键重叠')
                return out
            srcrows=index('select * from ar',4)
            m=index("""select ticker,dimension,date,reportperiod,security_id,cik,possible_id,original_form,currency,link_state,amendments
                from m semi join ar using(ticker,dimension,date,reportperiod) where field='assets'""",4)
            check(m.keys()==srcrows.keys(),'映射')
            latest=index("""select * from latest semi join ar using(ticker,reportperiod)""",3)
            q("""create or replace temp table ids as select distinct possible_id acc from m semi join ar using(ticker,dimension,date,reportperiod)
               where field='assets' and possible_id is not null""")
            groups=defaultdict(list)
            for c,acc,end,pub,form,unit,start,tag,ns,pos,x in q('select * from facts semi join ids using(acc)').fetchall():
                kind=label(tag)
                if kind and end:
                    days=(date.fromisoformat(end)-date.fromisoformat(start)).days+1
                    groups[c,acc,end,kind].append((pub,form,unit,days,start,tag,ns,pos,x))
            data=q("select * from read_parquet(?)",[target]).fetchall()
            observed=set();stats=Counter()
            for row in data:
                code,dim,pub,end=row[:4];key=row[:4];field=row[13]
                pair=(*key,field)
                check(field in ('revenue','cor','gp') and pair not in observed,'字段重复')
                observed.add(pair)
                pos={'revenue':1,'cor':2,'gp':3}[field]
                ar=srcrows[key];mr=latest.get((code,'MR'+dim[-1],end),(None,)*4)
                av=int(ar[pos]) if ar[pos] else None;mv=int(mr[pos]) if mr[pos] else None
                sid,c,acc,form,curr,link,amend=m[key]
                check((ar[0],*m[key],mr[0],field,av,mv)==row[4:16],'输入漂移')
                result=classify(dim,acc,pub,form,curr,av,mv,groups.get((c,acc,end,field),()))
                check(result==row[16:],'不同 '+str((pair,result,row[16:])))
                if pair in old:
                    check(row[-1]=='MR_ONLY' and old.pop(pair)==(av,mv,acc,row[-3]),'旧版命中')
                if code in ('COHR','REGI','LAUR','AXAS','ADTX') and row[-1] in ('MR_ONLY','AR_MATCH'):
                    controls[pair]=(av,mv,row[-1],acc)
                stats[result[-1]]+=1;by_dim[dim]+=1
                if result[-1]=='MR_ONLY':stream[(code,acc)]+=1
            check(len(observed)==3*len(srcrows),'遗漏')
            total.update(stats)
            parts[year]=dict(rows=len(srcrows),counts=dict(stats),file=src['files'][target])
            if len(parts)%10==0:print(year,sum(total.values()),flush=True)
    check(not old and total==src['counts'] and by_dim==src['totals'] and len(parts)==37 and sum(total.values())==2626068,'核验')
    for r in read(CONTROL)['checks']:
        hits=[v for k,v in controls.items() if k[0]==r['code'] and k[4]==r['field'] and k[1]=='ARQ'
            and v[2]=='MR_ONLY' and v[1]==r['quarterly'][-1] and v[1]-v[0]==r['delta']]
        check(len(hits)==1,'原件对照')
    check(controls['ADTX','ARQ','2024-05-20','2024-03-31','cor'][:3]==(65799,-65799,'AR_MATCH') and
        controls['ADTX','ARQ','2025-05-15','2025-03-31','cor'][:3]==(-734,734,'MR_ONLY'),'反向控制')
    out=dict(snapshot=V,version=RULE,plan=sha(PLAN),program=sha(SCRIPT),policy=POLICY,source=sha(REPORT),
       tests=tests(),previous=sha(STATS),control=sha(CONTROL),matched_prior=len(prior),parts=parts,counts=dict(total),
       totals=dict(by_dim),accessions=len({a for t,a in stream}),tickers=len({t for t,a in stream}),eligible=False,corrected=0)
    print(save_new(PROOF,out),total,out['tickers'],out['accessions'])
    check(read(PROOF)==out,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
