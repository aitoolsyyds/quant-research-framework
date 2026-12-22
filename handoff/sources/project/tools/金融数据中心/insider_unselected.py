"""Account for all 39 derivative keys outside the vendor sample without selecting a match by price."""
from collections import Counter,defaultdict
from pathlib import Path
from datetime import datetime
from decimal import Decimal,ROUND_HALF_UP
from center import M,V,check,sha,read,guard,external_output_lock
from governance import PLAN,RULE
from evidence import save_new
from normalize import connect
from insider_price_raw_audit import PROOF,inputs,extract,num,xml_day
from insider_price_filings import OUT,TASKS,RAW,REPORT,RECEIPT,PK
from insider_price_context import LEDGER,INDEX,TERMS
from insider_column_impact import scope,PRIOR
from insider_match import BASE,JOIN,setup
from insider_nature_original import parse,value
SCRIPT=Path(__file__)
RESULT=OUT/('未入样键复查-'+sha(SCRIPT)[:16]+'.json')
def trace(db,targets):
    cfg=scope()['files'];setup(db)
    refs=read(LEDGER)['quarters'];extended=read(REPORT)['files'];years=read(PRIOR)['years']
    db.execute('create temp table wanted(q varchar,acc varchar,sk varchar)')
    db.executemany('insert into wanted values (?,?,?)',targets)
    quarters=sorted({q for q,_,_ in targets})
    for table in ['DERIV_TRANS','SUBMISSION','REPORTINGOWNER','TERMS']:
        parts=[]
        for q in quarters:
            if table=='TERMS':
                meta=TERMS/q/'DERIV_TRANS/核对.json'
                check(sha(meta)==extended[q+'/DERIV_TRANS'],'补充索引')
                f=meta.parent/'补充列.parquet';digest=read(meta)['sha256']
            else:
                meta=INDEX/q/'manifest.json';check(sha(meta)==refs[q],'基础索引')
                f=meta.parent/(table+'.parquet');digest=read(meta)['tables'][table]['sha256']
            check(sha(f)==digest,'字段')
            parts.append(str(f))
        db.read_parquet(parts,filename=True).create_view('raw_'+table)
        db.execute(f"""create temp table {table} as select regexp_extract(filename,'/([0-9]{{4}}q[1-4])/',1) q,
            accession_number acc,* exclude(filename,accession_number) from raw_{table}
            where accession_number in (select acc from wanted)""")
    db.execute("""create temp table facts as select w.*,s.issuercik issuer,asof_day(s.filing_date) as day,
        form_name(s.document_type) as form,person_key(r.rptownername) person,r.rptownercik reporter,
        'D'||trans_acquired_disp_cd kind,trans_code code,num(trans_shares) qty,
        balance_key(shrs_ownd_folwng_trans) balance,direct_indirect_ownership directness
        from wanted w join submission s using(q,acc) join reportingowner r using(q,acc)
        join deriv_trans d using(q,acc) where w.sk=d.deriv_trans_sk""")
    check(db.sql('select count(distinct(q,acc,sk)) from facts').fetchall()[0]==(39,),'键数')
    links=[];vendors=[];screen=[]
    for yr, in db.sql('select distinct left(day,4) from facts').fetchall():
        m=BASE/yr/'对账.json';file=m.parent/'links.parquet'
        check(sha(m)==years[yr] and sha(file)==read(m)['links'],'原始匹配')
        links.append(str(file))
        f,=[k for k in cfg['insiders'] if 'year='+yr+'/' in k]
        check(sha(Path(f))==cfg['insiders'][f],'供应商')
        vendors.append(f)
        n=OUT/yr/'回执.json';p=n.parent/'情形.parquet'
        check(sha(n)==read(TASKS)['parts'][yr] and sha(p)==read(n)['sha256'],'分组')
        screen.append(str(p))
    for name,paths in [('v',vendors),('l',links),('s',screen)]:
        db.read_parquet(paths,hive_partitioning=False).create_view(name)
    db.execute(f"""create temp table subset as select {PK},securityadcode kind,transactioncode code,
      person_key(ownername) person,abs(num(transactionshares)) qty,balance_key(sharesownedfollowingtransaction) balance,
      directorindirect directness,date as day,formtype as form from v where date in (select day from facts)
      and securityadcode in ('DA','DD')""")
    db.execute(f"""create temp table source_view as select a.*,l.issuer,l.hits,l.vendor_hits,l.linkage,s.flags,
       s.q as original_q,s.acc as original_acc,s.sk as original_sk from subset a join l using({PK}) join s using({PK})""")
    check(db.sql(f'select count(*)=count(distinct({PK})) and count(*)=(select count(*) from subset) from source_view').fetchall()[0][0],'当日齐全')
    rows=db.execute(f"""select q,acc,sk,reporter,{PK},linkage,hits,vendor_hits,flags,original_q,original_acc,original_sk
             from facts left join source_view using({JOIN}) order by q,acc,sk,reporter,{PK}""").fetchall()
    stats=defaultdict(list)
    for q,acc,sk,reporter,*more in rows:
        pk=more[:5];link,h,v,flags,*ref=more[5:]
        if link is None:state='NO_EXACT_VENDOR_KEY'
        elif link=='AMBIGUOUS':state='AMBIGUOUS'
        elif link=='CANDIDATE' and ref==[q,acc,sk] and flags:state='VERSION_HOLD'
        else:state='INVESTIGATE'
        stats[q,acc,sk].append(dict(reporter=reporter,pk=pk,state=state,link=link,sec_hits=h,vendor_hits=v,flags=flags))
    check(set(stats)==set(targets),'交易键覆盖')
    cur=db.execute("""select d.*,t.* exclude(q,acc,deriv_trans_sk) from deriv_trans d join terms t using(q,acc,deriv_trans_sk)
        join wanted w using(q,acc) where d.deriv_trans_sk=w.sk""")
    names=[v[0].upper() for v in cur.description]
    records=cur.fetchall();check(len(records)==len(targets),'条款唯一')
    facts={(r[0],r[1],r[2]):dict(zip(names,r)) for r in records}
    check(set(facts)==set(targets),'条款键')
    adjacent=defaultdict(list)
    for q,acc,sk,reporter,*tail in db.sql("""select f.q,f.acc,f.sk,f.reporter,v.ticker,v.date,v.formtype,v.ownername,v.rownum,
        f.person=v.person,f.kind=v.kind,f.code=v.code,f.qty=v.qty,f.balance=v.balance,f.directness=v.directness,
        cast(f.qty as varchar),cast(v.qty as varchar),f.balance,v.balance,v.linkage
        from facts f join source_view v using(issuer,day,form)
        where (f.person=v.person)::int+(f.kind=v.kind)::int+(f.code=v.code)::int+(f.qty=v.qty)::int+
              (f.balance=v.balance)::int+(f.directness=v.directness)::int=5
        order by f.q,f.acc,f.sk,f.reporter,v.ticker,v.ownername,v.rownum""").fetchall():
        field,=[k for k,same in zip(('person','kind','code','qty','balance','directness'),tail[5:11]) if not same]
        adjacent[q,acc,sk,reporter].append(dict(pk=tail[:5],mismatch=field,qty=tail[11:13],balance=tail[13:15],linkage=tail[15]))
    for key,rows in stats.items():
        for row in rows:
            if row['state']=='NO_EXACT_VENDOR_KEY':row['near']=adjacent[key+(row['reporter'],)]
    return stats,facts

def detail(report,facts):
    files=read(TASKS)['files'];evidence=read(RECEIPT)['files']
    diagnostics={}
    for acc,doc in report['docs'].items():
        if not doc['unlinked']:continue
        path=RAW/files[acc]
        check(sha(path)==evidence[acc]['file'],'原件')
        tree,_=parse(path,acc);ns=tree.findall('.//derivativeTransaction')
        entries=extract(acc,path)[3]
        q=doc['quarter']
        def terms(sk):
            f=facts[q,acc,sk]
            return [datetime.strptime(f[k],'%d-%b-%Y').date().isoformat() if f[k] else None
                    for k in ('EXCERCISE_DATE','EXPIRATION_DATE')]
        def identity(sk):
            r=facts[q,acc,sk]
            return (r['SECURITY_TITLE'],r['TRANS_CODE'],r['TRANS_ACQUIRED_DISP_CD'],r['DIRECT_INDIRECT_OWNERSHIP'],
                    num(r['TRANS_SHARES']),num(r['SHRS_OWND_FOLWNG_TRANS']))
        pool=doc['unassigned_sec'];seen=Counter()
        stage=[]
        for u in doc['unlinked']:
            idx=u['index'];node=ns[idx-1];sig=entries[idx-1][0]
            dates=[xml_day(value(node,k+'/value')) for k in ('exerciseDate','expirationDate')]
            exact=[sk for sk in pool if identity(sk)==sig]
            check(sorted(exact)==sorted(u['candidates']),'还原候选')
            possible=[sk for sk in exact if any(dates) and terms(sk)==dates]
            rounded=[]
            if not exact and sig[-1] is not None:
                rounded=[sk for sk in pool if identity(sk)[:-1]==sig[:-1] and identity(sk)[-1]==
                         sig[-1].quantize(Decimal('0.01'),rounding=ROUND_HALF_UP)]
            stage.append(dict(xml_index=idx,dates=dates,ordinary=exact,term_matches=possible,
                  balance_raw=str(sig[-1]),balance_precision=rounded))
            seen.update(possible)
        for r in stage:
            possible=r['term_matches']
            r['state']=('TERM_HINT' if len(possible)==1 and seen[possible[0]]==1 else
                'BALANCE_PRECISION_HINT' if len(r['balance_precision'])==1 else 'STILL_UNRESOLVED')
        diagnostics[acc]=stage
    return diagnostics

def run():
    guard(OUT,4<<30)
    inputs()
    check(sha(PROOF)=='6c78034ad1512db6f2b8f45cfe46aeb03347afd221052d3bd39fbbda654da5e8','完整申报')
    report=read(PROOF)
    targets=[(v['quarter'],acc,sk) for acc,v in report['docs'].items() for sk in v['keys_not_selected']]
    with connect() as db:stats,facts=trace(db,targets)
    diagnostics=detail(report,facts)
    state=Counter('+'.join(sorted(set(r['state'] for r in rows))) for rows in stats.values())
    links=Counter(r['state'] for rows in diagnostics.values() for r in rows)
    patterns=Counter('+'.join(sorted({x['mismatch'] for x in r['near']})) or 'NO_SINGLE_DIFF'
                     for rows in stats.values() for r in rows if 'near' in r)
    check(sum(state.values())==39 and sum(links.values())==20 and 'INVESTIGATE' not in str(state),'分层')
    summary=dict(vendor=dict(state),terms=dict(links),reporter_near=dict(patterns))
    print(save_new(RESULT,dict(program=sha(SCRIPT),source=sha(PROOF),snapshot=V,version=RULE,plan=sha(PLAN),
          summary=summary,trace=[[list(k),stats[k]] for k in sorted(stats)],terms=diagnostics,
          limits=['按原匹配定义查差。无完全一致候选不能认定漏采。联报按交易和报告人分别计数。',
                  '行权起止日和余额精度仅限后续查证。未验证错位、条款和时点前不采纳宽松匹配。'],
          eligible=False,applied=0)),summary)
if __name__=='__main__':
    with external_output_lock(M/'申报未入样键复查.lock'):run()
