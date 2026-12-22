"""Cross-check archived assets with SEC issuer filings without inferring continuity."""
from vintages import (O,M,Q,guard,check,read,write,sha,now,external_output_lock,
                      source,archive,digest,submissions,connect)
from pathlib import Path
from gp_lineage import lib
import zipfile,json
from decimal import Decimal
from collections import Counter

def inspect(z,f,cik,items):
    key='CIK'+cik+'.json'
    lookup=submissions(z,cik) if key in z.NameToInfo else {}
    doc=json.loads(f.read(key),parse_float=Decimal) if key in f.NameToInfo else {}
    if doc:check(int(doc['cik'])==int(cik),'CIK mismatch')
    assets=doc.get('facts',{}).get('us-gaap',{}).get('Assets',{}).get('units',{}).get('USD',[])
    for row in items:
        period,day,old=row['period_end'],row['filing_date'],row['assets']
        matches=[]
        for a in assets:
            if a['end']!=period:continue
            acc=a['accn']
            info=lookup.get(acc,{})
            verified=bool(info.get('acceptanceDateTime') and info.get('filingDate')==a['filed'] and info.get('form')==a['form'])
            matches.append(dict(value=str(a['val']),acc=acc,day=a['filed'],form=a['form'],
                                received=info.get('acceptanceDateTime'),document=info.get('primaryDocument'),verified=verified))
        same=[a for a in matches if a['day']==day and a['verified']]
        values={Decimal(a['value']) for a in same}
        if not lookup or not doc:status='SEC_SOURCE_GAP'
        elif not matches:status='NO_PERIOD_USD_FACT'
        elif not same:status='NO_VERIFIED_FILING_ON_DATE'
        elif len(values)>1 or len({a['acc'] for a in same})>1:status='AMBIGUOUS'
        elif old in (None,''):status='MISSING_INPUT'
        elif Decimal(old) in values:status='VALUE_MATCH'
        else:status='VALUE_DIFFERENCE'
        row.update(state=status,issuer=doc.get('entityName'),evidence=matches,
                   later_change=bool(values and any(a['day']>day and a['verified'] and Decimal(a['value']) not in values for a in matches)))

def run():
    guard(Q)
    ref=read(O/'05_检索与数据接口/候选目录.json')
    prior=read(Q/'Q21_merger_review.json')
    check(sha(Path(ref['path']))==ref['sha256']==prior['catalog'] and sha(Path(prior['file']))==prior['sha256'],'binding')
    hashes=[digest(p) for p in (archive,source)]
    with connect() as db:
        q=db.execute
        q(f"attach '{ref['path']}' as src (read_only)")
        q("""create temp table target as select * from read_parquet(?) where route='ARQ' and has_value""",[prior['file']])
        cur=q("""with changes as (select ticker, date::date merger,
              list(distinct contraticker order by contraticker) filter(action='tickerchangefrom') from_codes,
              list(distinct contraticker order by contraticker) filter(action='tickerchangeto') to_codes
              from src.candidate.actions where action in ('tickerchangefrom','tickerchangeto') group by 1,2)
          select distinct w.security_id,w.ticker,w.merger::varchar merger_day,w.ord,w.period_end::varchar period_end,
          w.filing_date,w.assets,regexp_extract(t.secfilings,'CIK=([0-9]+)',1) cik,c.from_codes,c.to_codes
          from target w left join src.candidate.tickers t on w.security_id='SHARADAR:'||t.permaticker
          and t.ticker=w.ticker and t."table"='fundamentals'
          left join changes c on c.ticker=w.ticker and c.merger=w.merger order by all""")
        fields=[x[0] for x in cur.description]
        rows=[dict(zip(fields,r)) for r in cur.fetchall()]
        grouped={}
        for r in rows:grouped.setdefault(r['cik'],[]).append(r)
        with zipfile.ZipFile(archive) as z,zipfile.ZipFile(source) as f:
            for cik,items in grouped.items():inspect(z,f,cik or '',items)
        fact=lib/'公共输入/财报/毛利资产-v1/财报版本.parquet'
        check(sha(fact)==read(Q/'Q21_gp_lineage.json')['facts'],'old facts')
        currencies=q("""select f.security_id,f.ordinal,f.currency from read_parquet(?) f
            semi join target t on f.security_id=t.security_id and f.ordinal=t.ord""",[str(fact)]).fetchall()
        units={(a,b):c for a,b,c in currencies}
        check(len(units)==len(currencies),'currency keys')
        diff=Counter()
        for r in rows:
            r['currency']=units[r['security_id'],r['ord']]
            if r['state']!='VALUE_DIFFERENCE':continue
            day=r['filing_date']
            old=Decimal(r['assets'])
            ev=[a for a in r['evidence'] if a['verified']]
            current=next(a for a in ev if a['day']==day)
            value=Decimal(current['value'])
            r['first_matching_filing']=min((a['day'] for a in ev if Decimal(a['value'])==old),default=None)
            r['multiple_1000']=value==1000*old or old==1000*value
            when=r['first_matching_filing']
            label='OTHER_CURRENCY' if r['currency']!='USD' else 'ONLY_LATER' if when and when>day else 'EARLIER' if when else 'NO_MATCH'
            r['comparison']=label
            diff[label]+=1
        print(diff,Counter(r['currency'] for r in rows),sum(bool(r.get('multiple_1000')) for r in rows))
        counts=Counter(r['state'] for r in rows)
        print(counts,flush=True)
        q("create temp table results(security_id varchar,ticker varchar,merger_day date,ord bigint,state varchar,later_change boolean,paired boolean)")
        db.executemany('insert into results values (?,?,?,?,?,?,?)',[(r['security_id'],r['ticker'],r['merger_day'],r['ord'],r['state'],r['later_change'],
            len(r['from_codes'] or [])==len(r['to_codes'] or [])==1) for r in rows])
        q("""create temp table audit as select t.*,s.state,s.later_change,s.paired from target t left join results s
          on t.security_id=s.security_id and t.ticker=s.ticker and t.merger=s.merger_day and t.ord=s.ord""")
        check(q('select count(*),count(state) from audit').fetchone()==(4052,4052),'reference coverage')
        groups=q("""with x as (select security_id,observation_date,review_status,bool_and(paired) paired,
          bool_or(state='VALUE_DIFFERENCE') difference,bool_and(state='VALUE_MATCH') matched,bool_or(later_change) changed
          from audit group by 1,2,3) select review_status,count(*),countif(paired),countif(difference),countif(matched),countif(changed)
          from x group by 1 order by 1""").fetchall()
        print(groups)
        check(sum(g[1] for g in groups)==1013,'month coverage')
        p=Q/'merger_assets.parquet'
        temp=p.with_suffix('.part')
        guard(temp)
        q(f"copy (select * from audit order by all) to '{temp}' (format parquet)")
        for a,b in [('audit',f"read_parquet('{temp}')"),(f"read_parquet('{temp}')",'audit')]:
            check(not q(f'select * from {a} except all select * from {b} limit 1').fetchone(),'roundtrip')
        temp.replace(p)
    path=Q/'Q13_merger_facts.json'
    write(path,dict(catalog=ref['sha256'],at=now(),status='PARTIAL',inputs=hashes,prior=prior['sha256'],
        file=str(p),sha256=sha(p),counts=dict(counts),differences=dict(diff),groups=groups,columns=['review_status','months','paired_code_events','any_difference','all_match','later_change'],
        rows=rows,scope='USD US GAAP Assets only. Same filing day, issuer and amount do not establish accounting continuity, historical availability or currency basis. No automatic changes.'))
    check(read(path)['rows']==rows,'evidence')
if __name__=='__main__':
    guard()
    with external_output_lock(M/'金额复核.lock'):run()
