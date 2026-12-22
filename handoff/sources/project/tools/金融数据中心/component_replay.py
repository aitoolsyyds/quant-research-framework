"""Component and conversion checks. Do not scale unrelated fields."""
from vintages import *
def run():
    guard(Q)
    ref=read(O/'05_检索与数据接口/候选目录.json')
    c=read(Q/'Q21_balance_overlay.json')
    facts=read(Q/'Q11_components.json')
    check(facts['overlay']==sha(Q/'Q21_balance_overlay.json') and facts['catalog']==ref['sha256']==sha(Path(ref['path'])),'source')
    p=Q/'balance_changed.parquet'
    check(c['files'][str(p)]==sha(p),'trial')
    results=[]
    with connect() as d:
        q=d.execute
        q(f"""attach '{ref['path']}' as src (read_only)""")
        rows=q("""select f.ticker,f.dimension,f.date,f.reportperiod,c.accession,f.assetsc,f.assetsnc,f.liabilitiesc,f.liabilitiesnc,
          f.workingcapital,f.equityusd,f.currentratio,f.fxusd from src.candidate.fundamentals f
          join (select distinct ticker,dimension,date,reportperiod,accession from read_parquet(?)) c using(ticker,dimension,date,reportperiod)
          order by 1,2,3,4""",[str(p)]).fetchall()
        check(len(rows)==26,'coverage')
        for row in rows:
            key=row[:4]
            doc=facts['documents'][row[4]]
            check(doc['ticker']==key[0] and doc['period']==key[3],'identity')
            v=doc['verified']
            proposals={}
            if 'AssetsCurrent' in v:
                proposals['assetsc']=v['AssetsCurrent']
                if 'Assets' in v:proposals['assetsnc']=v['Assets']-v['AssetsCurrent']
            if 'LiabilitiesCurrent' in v:
                proposals['liabilitiesc']=v['LiabilitiesCurrent']
                if 'Liabilities' in v:proposals['liabilitiesnc']=v['Liabilities']-v['LiabilitiesCurrent']
            if 'StockholdersEquity' in v and row[0]!='CNTM' and Decimal(row[-1])==1:
                proposals['equityusd']=v['StockholdersEquity']
            if 'assetsc' in proposals and 'liabilitiesc' in proposals:
                a,b=proposals['assetsc'],proposals['liabilitiesc']
                proposals['workingcapital']=a-b
                if b:proposals['currentratio']=str(Decimal(a)/Decimal(b))
            for col,value in zip(['assetsc','assetsnc','liabilitiesc','liabilitiesnc','workingcapital','equityusd','currentratio'],row[5:12]):
                new=proposals.get(col)
                if new is None:state='NO_EVIDENCE' if value else 'UNCLASSIFIED_EMPTY'
                elif not value:state='SOURCE_EMPTY'
                elif col=='currentratio':state='RATIO_ALIGNED' if abs(Decimal(value)-Decimal(new))<=Decimal('.0005') else 'RATIO_REVIEW'
                else:state='UNCHANGED' if Decimal(value)==Decimal(new) else 'TRIAL_DELTA'
                results.append(dict(key=list(key),accession=row[4],field=col,source=value,trial=new,state=state,eligibility='HOLD'))
    counts=dict(Counter(x['state'] for x in results))
    changes=dict(Counter(x['field'] for x in results if x['state']=='TRIAL_DELTA'))
    check(len(results)==len(set((*x['key'],x['field']) for x in results))==182,'keys')
    report=dict(at=now(),catalog=ref['sha256'],status='PARTIAL',source=sha(Q/'Q11_components.json'),counts=counts,changes=changes,rows=results,
        limits='Current fields from SEC USD tags. Noncurrent is difference from totals. Working capital and ratios recomputed only with both inputs. Unclassified blanks not imputed. CNTM equity disputed. No release.')
    write(Q/'Q12_component_replay.json',report)
    check(read(Q/'Q12_component_replay.json')==report,'readback')
    print(counts,changes)
if __name__=='__main__':
    guard()
    with external_output_lock(M/'金额复核.lock'):run()
