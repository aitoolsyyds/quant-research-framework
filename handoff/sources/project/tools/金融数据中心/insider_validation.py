"""Test reverse links by SEC accession and source row IDs independently of the forward search."""
from collections import Counter
from pathlib import Path

from center import M, check, external_output_lock, guard, read, sha
from evidence import save_new
from insider_index import INDEX, LAYOUT
from insider_match import BASE, context
from insider_replay import PROGRAM as READER, REPLAY
from normalize import connect

SCRIPT = Path(__file__)
OUT = BASE/'反查'/sha(SCRIPT)[:16]
KEYS = 'ticker,date,formtype,ownername,rownum'

def indexed():
    manifest=read(INDEX/'索引对账.json')
    verification=read(REPLAY/'独立复读清单.json')
    check(verification['policy']==sha(INDEX/'规则与范围.json')==manifest['policy']
          and verification['program']==sha(READER) and set(verification['quarters'])==set(manifest['quarters']),'source replay')
    counts=Counter()
    quoted=Counter()
    dates=[]
    for q,h in verification['quarters'].items():
        p=REPLAY/(q+'.json')
        record=read(p)
        check(sha(p)==h and record['binding']['manifest']==sha(INDEX/q/'manifest.json')==manifest['quarters'][q]
              and record['binding']['program']==sha(READER) and record['binding']['quarter']==q,'replay '+q)
        check(set(record['tables'])==set(LAYOUT),'table list')
        for t,d in read(INDEX/q/'manifest.json')['tables'].items():
            check(d['rows']==record['tables'][t]['rows'] and record['tables'][t]['mismatches']==0,'SEC source comparison')
            check(not (d['duplicate_excess'] or d['missing_key'] or d.get('orphans')),'SEC key issue '+q)
            counts[t]+=d['rows']
            quoted[t]+=record['tables'][t]['embedded_quotes']
            if t=='SUBMISSION':
                dates.extend([d['first'],d['last']])
    check(counts==manifest['counts'],'source coverage')
    return dict(rows=dict(counts),escaped=dict(quoted),first=min(dates),last=max(dates),
                replay=sha(REPLAY/'独立复读清单.json'),index=sha(INDEX/'索引对账.json'),
                quarters=len(verification['quarters']))

def dates_and_owners(db,quarters,files):
    for name in LAYOUT:
        parts=[]
        for q in quarters:
            file=INDEX/q/(name+'.parquet')
            parts.append(f"""select '{q}' q,* from read_parquet('{str(file).replace("'","''")}')""")
        db.execute('create temp view '+name+' as '+' union all '.join(parts))
    db.read_parquet(files,hive_partitioning=False).create_view('master')
    db.execute("""create temp view issuer_candidates as
        select ticker,permaticker,split_part(secfilings,'CIK=',2) issuer from master where "table"='insiders'""")
    # Use the physical SEC ID rather than grouping transactions by the comparison attributes.
    parts=[]
    for name in LAYOUT:
        if name in ('SUBMISSION','REPORTINGOWNER'):
            continue
        detail=("TRANS_CODE,TRANS_ACQUIRED_DISP_CD,TRANS_SHARES,TRANS_DATE,TRANS_PRICEPERSHARE"
                if name.endswith('_TRANS') else "'','','0','',''")
        parts.append(f"""select q,accession_number,'{name}',{name}_SK,SECURITY_TITLE,
            DIRECT_INDIRECT_OWNERSHIP,SHRS_OWND_FOLWNG_TRANS,{detail} from {name}""")
    db.execute("""create temp view lines(q,accession_number,branch,sk,title,di,bal,code,ad,qty,dt,px)
        as """+' union all '.join(parts))

def reverse(db,yr,scope,audit):
    filename,=[p for p in scope['files']['insiders'] if Path(p).parent.name=='year='+yr]
    db.read_parquet(filename,hive_partitioning=False).create_view('original')
    db.read_parquet(str(BASE/yr/'links.parquet')).create_view('links')
    n=audit['rows']
    for table in ('links','original'):
        check(db.sql(f'select count(*),count(distinct ({KEYS})) from {table}').fetchall()==[(n,n)],'key count')
    check(db.sql(f'select count(*) from original join links using({KEYS})').fetchall()==[(n,)],'key coverage')
    dates_and_owners(db,audit['quarters'],list(scope['files']['tickers']))
    check(db.sql("""select count(*) from links l left join issuer_candidates m using(ticker)
          where l.issuer is distinct from m.issuer or l.permaticker is distinct from m.permaticker""").fetchall()==[(0,)],'issuer mismatch')
    db.execute(f"""create temp table chosen as
        select ticker,date,formtype,ownername,rownum,issuer,sec.q as q,sec.acc accession_number,
           sec.reporter rptownercik,sec.sk sk,sec.branch branch,sec.sec_title title,
           sec.sec_date dt,sec.sec_price px,sec.sec_owner nm,sec.symbol sym,
           date_check,price_check,securityadcode,transactioncode,transactiondate,
           transactionshares,sharesownedfollowingtransaction,directorindirect,transactionpricepershare
        from links join original using({KEYS}) where linkage='CANDIDATE'""")
    expected=audit['totals']['linkage']['CANDIDATE']
    check(db.sql("""select count(*),count(distinct(q,accession_number,rptownercik,branch,sk)) from chosen""").fetchall()
          ==[(expected,expected)],'SEC line assigned twice')
    observed,errors=db.sql("""select count(*),countif(
        c.issuer<>s.issuercik or strftime(strptime(s.filing_date,'%d-%b-%Y'),'%Y-%m-%d')<>c.date
        or replace(c.formtype,'RESTATED - ','')||if(contains(c.formtype,'RESTATED'),'/A','')<>s.document_type
        or c.nm<>o.rptownername or c.sym<>s.issuertradingsymbol
        or c.title<>t.title or c.dt<>t.dt or c.px<>t.px
        or c.securityadcode<>left(t.branch,1)||t.ad or c.transactioncode<>t.code
        or c.directorindirect<>t.di
        or (nullif(t.bal,'')::decimal(38,16) is distinct from nullif(c.sharesownedfollowingtransaction,'')::decimal(38,16))
        or abs(c.transactionshares::decimal(38,16))<>t.qty::decimal(38,16)
        or (c.date_check='EXACT' and c.transactiondate<>strftime(try_strptime(t.dt,'%d-%b-%Y'),'%Y-%m-%d'))
        or (c.price_check='EXACT' and (try_cast(c.transactionpricepershare as decimal(38,16))
                =try_cast(t.px as decimal(38,16))) is not true))
        from chosen c join submission s using(q,accession_number)
        join reportingowner o using(q,accession_number,rptownercik)
        join lines t using(q,accession_number,branch,sk)""").fetchall()[0]
    check(observed==expected and not errors, f'reverse comparison {yr}: {observed} / {expected}, conflicts {errors}')
    result={}
    for col in ('linkage','date_check','price_check'):
        observed=dict(db.sql(f'select {col},count(*) from links group by 1').fetchall())
        check(observed==audit['totals'][col] and sum(observed.values())==n,'classification coverage '+yr)
        result[col]=observed
    return result

def indicators(db,first,last):
    names=['rows','mapped','outside_interval','outside_with_link','both_raw_identity_strings_equal',
           'date_price_both_exact','after_filing','negative_price','negative_with_link',
           'negative_with_positive_sec_price','date_diff_with_source',
           'price_diff_both_numeric','price_diff_same_after_rounding_to_cents','blank_vs_numeric_zero',
           'quarter_price_missing_only','vendor_price_missing_only','price_both_blank',
           'security_label_has_quotes']
    row=db.execute(f"""with stats as (
        select *,try_cast(transactionpricepershare as decimal(38,16)) vendor_price,
          try_cast(sec.sec_price as decimal(38,16)) quarter_price,
          (date<? or date>?) outside_dates
        from links join original using({KEYS}))
        select count(*),countif(sec is not null),countif(outside_dates),countif(outside_dates and sec is not null),
        countif(raw_name_equal and raw_ticker_equal),countif(date_check='EXACT' and price_check='EXACT'),
        countif(transactiondate>date),countif(vendor_price<0),countif(vendor_price<0 and sec is not null),
        countif(vendor_price<0 and quarter_price>0),countif(date_check='DIFFERENT'),
        countif(price_check='DIFFERENT'),countif(price_check='DIFFERENT' and round(vendor_price,2)=round(quarter_price,2)),
        countif((transactionpricepershare='' and quarter_price=0) or (sec.sec_price='' and vendor_price=0)),
        countif(transactionpricepershare<>'' and sec.sec_price=''),countif(transactionpricepershare='' and sec.sec_price<>''),
        countif(price_check='BOTH_BLANK'),countif(contains(sec.sec_title,'"'))
        from stats""",[first,last]).fetchall()[0]
    return dict(zip(names,row,strict=True))

def run():
    guard(OUT,4<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    scope,prior,reports=context(False)
    inventory=indexed()
    agenda=read(BASE/'分年清单.json')
    check(scope==read(BASE/'规则与范围.json') and agenda['policy']==sha(BASE/'规则与范围.json')
          and set(agenda['years'])==set(prior['byyear']) and set(reports)==set(scope['quarters']),'frozen denominator')
    config=dict(program=sha(SCRIPT),scope=agenda['policy'],annual=sha(BASE/'分年清单.json'),
                inventory=inventory,control='从申报号、报告人编号和原表行键反查，不使用交易日或价格挑选候选。',
                limits='仅核对申报与索引映射。姓名规范化、证券及真实可用性仍待证。两侧同舍入不判正确。')
    policy=save_new(OUT/'反查范围.json',config)
    batches={}
    counts=Counter()
    states={v:Counter() for v in ('linkage','date_check','price_check')}
    for yr,digest in sorted(agenda['years'].items(),reverse=True):
        folder=BASE/yr
        audit=read(folder/'对账.json')
        check(digest==sha(folder/'对账.json') and audit['policy']==agenda['policy'] and
              audit['links']==sha(folder/'links.parquet') and audit['details']==sha(folder/'异常.json'),'year evidence')
        path=OUT/(yr+'.json')
        if not path.exists():
            guard(path,4<<30)
            with connect() as db:
                result=reverse(db,yr,scope,audit)
                measures=indicators(db,inventory['first'],inventory['last'])
            check(sha(SCRIPT)==config['program'] and measures['rows']==prior['byyear'][yr]['rows']
                  and measures['negative_price']==prior['byyear'][yr]['negative_price']
                  and measures['after_filing']==prior['byyear'][yr]['after_filing']
                  and measures['outside_with_link']==0,'independent counts '+yr)
            save_new(path,dict(policy=policy,year=yr,source=digest,metrics=measures,states=result))
            print(yr,measures['mapped'],flush=True)
        receipt=read(path)
        check(receipt['policy']==policy and receipt['year']==yr and receipt['source']==digest,'prior reverse binding')
        batches[yr]=sha(path)
        counts.update(receipt['metrics'])
        for name in states:
            states[name].update(receipt['states'][name])
    check(counts['rows']==prior['totals']['rows'] and all(t.total()==counts['rows'] for t in states.values()),'totals')
    saved=dict(policy=policy,totals=dict(counts),coverage={k:dict(v) for k,v in states.items()},years=batches)
    save_new(OUT/'全量反查.json',saved)
    print(saved['totals'])

if __name__=='__main__':
    with external_output_lock(M/'内部人反查.lock'):
        run()
