"""Field-scoped balance corrections with original and amendment vintages kept apart."""
from vintages import *
from filing_history import fetch
def run():
    guard(Q)
    ref=read(O/'05_检索与数据接口/候选目录.json')
    src=Q/'Q13_vintages.json'
    v=read(src)
    check(v['catalog']==sha(Path(ref['path']))==ref['sha256'],'catalog')
    acc='0001641172-25-023566'
    rec,s=fetch('1847345/000164117225023566/form10-qa.htm')
    check(all(t in s for t in ['TOTAL LIABILITIES 9,918,256','Total shareholders’ deficit ( 7,952,742 )','Total Liabilities ( 8,918,256 ) ( 1,000,000 ) ( 9,918,256 )','1,965,514']),'ASBP amendment')
    quarter=source.parent/'fsds/2025q3.zip'
    digest_q=digest(quarter)
    amendment=fsds(quarter,{acc.encode():'20250331'})[acc]
    check(amendment['form']=='10-Q/A' and int(amendment['cik'])==1847345,'amendment filing')
    proposals=[]
    with connect() as db:
        q=db.execute
        q(f"""attach '{ref['path']}' as src (read_only)""")
        q("set search_path='src.candidate,main'")
        for x in v['rows']:
            if x['scope']!='SUPPORTED_ORIGINAL':continue
            doc=v['documents'][x['accession']]
            proposals.append((x['key'],x['field'],x['old'],x['candidate'],x['accession'],doc['filing']['acceptanceDateTime'],'ORIGINAL'))
        original=v['documents']['0001641172-25-010316']
        for row in q("""select ticker,dimension,date,reportperiod,assets,liabilities,equity from fundamentals where ticker='ASBP' and dimension in ('MRQ','MRT') and reportperiod='2025-03-31'""").fetchall():
            for (col,tag),old_value in zip(tags.items(),row[4:]):
                fact,=[a for a in original['facts'][tag] if a['accession']==acc]
                new=fact['value']
                check(set(map(Decimal,amendment['values'][tag]))=={new} and Decimal(old_value)==new*1000,'amendment scale')
                proposals.append((list(row[:4]),col,old_value,new,acc,fact['accepted'],'AMENDED'))
        check(len(proposals)==72 and len({(*x[0],x[1]) for x in proposals})==72,'scope')
        q("""create temp table overlay(ticker varchar,dimension varchar,date varchar,reportperiod varchar,field varchar,
            original varchar,replacement bigint,accession varchar,sec_accepted_utc varchar,vintage varchar)""")
        q('set threads=2')
        db.executemany('insert into overlay values (?,?,?,?,?,?,?,?,?,?)',[[*k,*rest] for k,*rest in proposals])
        q("""create temp table changed as select o.*,f.equityusd,f.fxusd,f.assetsc,f.assetsnc,f.liabilitiesc,f.liabilitiesnc,
            case o.field when 'assets' then f.assets when 'equity' then f.equity when 'liabilities' then f.liabilities end observed,
            'USD' unit_code,'HOLD' eligibility from overlay o join fundamentals f using(ticker,dimension,date,reportperiod)""")
        check(q("select count(*),countif(original is distinct from observed),countif(sec_accepted_utc is null) from changed").fetchone()==(72,0,0),'source')
        q("""create temp table impact as with wide as (
          select ticker,dimension,date,reportperiod,accession,vintage,count(*) affected,
          max(replacement) filter(field='assets') assets,max(replacement) filter(field='liabilities') liabilities,
          max(replacement) filter(field='equity') equity,max(try_cast(equityusd as bigint)) usd_before,
          max(try_cast(assetsc as bigint)+try_cast(assetsnc as bigint)) assets_parts,
          max(try_cast(liabilitiesc as bigint)+try_cast(liabilitiesnc as bigint)) liability_parts
          from changed group by all)
          select *,assets-liabilities-equity balance_residual,equity<>usd_before usd_review,
          assets<>assets_parts asset_parts_review,liabilities<>liability_parts liability_parts_review from wide""")
        totals=q("""select count(*),countif(affected=3),countif(balance_residual<>0),countif(usd_review),countif(asset_parts_review),countif(liability_parts_review) from impact""").fetchone()
        check(totals[2]==0,'balance residual')
        files={}
        for table in ('changed','impact'):
            p=Q/('balance_'+table+'.parquet')
            guard(p)
            tmp=p.with_suffix('.part')
            q(f"copy (select * from {table} order by all) to '{tmp}' (format parquet)")
            for a,b in [(table,f"read_parquet('{tmp}')"),(f"read_parquet('{tmp}')",table)]:
                check(not q(f'select * from {a} except all select * from {b}').fetchone(),'round trip')
            tmp.replace(p)
            files[str(p)]=sha(p)
    report=dict(at=now(),catalog=ref['sha256'],status='PARTIAL',files=files,source=sha(src),amendment=rec,quarter_sha256=digest_q,
        columns=['rows','full_triplets','imbalance_full_triplets','equityusd_compare','assets_parts_compare','liabilities_parts_compare'],
        impact=list(totals),original_fields=66,additional_amended_fields=6,published=False,
        scope='Isolated trial. Historical supplier availability unknown. SEC acceptance is a lower bound only. Components and derived metrics need independent validation.')
    write(Q/'Q21_balance_overlay.json',report)
    check(read(Q/'Q21_balance_overlay.json')==report,'receipt')
    print(totals)
if __name__=='__main__':
    guard()
    with external_output_lock(M/'金额复核.lock'):run()
