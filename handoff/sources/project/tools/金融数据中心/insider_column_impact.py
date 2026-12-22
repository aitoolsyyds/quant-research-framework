"""Trace the original SEC ambiguity groups to D009. No row promotion or assignment by order."""
import csv,tempfile
from collections import Counter
from pathlib import Path
from center import check,guard,sha,read,M,V,external_output_lock
from governance import RULE,PLAN
from evidence import save_new
from normalize import connect
from insider_column_replay import PROOF,DEST
from insider_all_columns import OUT,RESULT,INDEX,TYPES
from insider_match import BASE,JOIN,PK,setup
from insider_versions import OUT as VERSIONS
SCRIPT=Path(__file__)
ROOT=DEST/('供应商影响-'+sha(SCRIPT)[:16])
SUMMARY=ROOT/'逐键影响.json'
PRIOR=BASE/'分年清单.json'
VERS=VERSIONS/'版本影响.json'
def scope():
    check(sha(PROOF)=='837630948c4321e2f67a39118d289b7aa257e9717c01c90513d2015d9c598ec2'
        and read(PROOF)['source']==sha(RESULT) and read(PROOF)['plan']==sha(PLAN),'全列')
    check(sha(PRIOR)=='9aa72c1e91cdbc9044b92fd8952286a9ee56504719d1464a6c9429ea3fbd2b06'
        and sha(VERS)=='89ab555c1c64fadc906a23cb563e63621f090a5ee5d8bdb8322977bdae0450f2','版本')
    p=BASE/'规则与范围.json';cfg=read(p)
    check(sha(p)==read(PRIOR)['policy'] and cfg['plan']==sha(PLAN) and not cfg['trial'],'范围')
    return cfg
def population(db,cfg,tmp):
    with tmp.open('x',newline='') as f:
        w=csv.writer(f);w.writerow('q branch acc sk old_first old_n new_first new_n traits'.split())
        keys=read(RESULT)['partitions']
        for q,h in sorted(keys.items()):
            src=OUT/(q+'.json');extra=DEST/q/'核对.json';m=INDEX/q/'manifest.json'
            check(sha(src)==h and sha(extra)==read(PROOF)['parts'][q] and sha(m)==cfg['quarters'][q],'原始依据')
            for n in ('SUBMISSION','REPORTINGOWNER',*TYPES):
                check(sha(INDEX/q/(n+'.parquet'))==read(m)['tables'][n]['sha256'],'季度索引')
            for t,r in read(src)['results'].items():
                check(sha(DEST/q/(t+'.parquet'))==read(extra)['details'][t]['sha256'],'补列')
                w.writerows([q,t,*e] for e in r['events'])
    db.execute("""create temp table markers as select * from read_csv(?,header=true,all_varchar=true,strict_mode=true,
        nullstr='__FC_MISSING_NONE_52__')""",[str(tmp)])
    check(db.sql("""select count(*),count(distinct(q,branch,acc,sk)),count(distinct acc),
       countif(new_n<>'1'),count(distinct acc) filter(new_n<>'1') from markers""").fetchall()==[(64150,64150,15640,39208,9973)],'标记')
    def view(name,folder,t):
        db.read_parquet([str(folder/q/(t+'.parquet')) for q in sorted(keys)],filename=True).create_view('files_'+name)
        db.execute(f"""create temp view {name} as select regexp_extract(filename,'/([0-9]{{4}}q[1-4])/[^/]+$',1) q,
           * exclude(filename) from files_{name}""")
    branches=[]
    for t in TYPES:
        view('raw_'+t,INDEX,t);view('more_'+t,DEST,t)
        branches.append(f"""select m.*, '{t[0]}'||TRANS_ACQUIRED_DISP_CD kind,trans_code code,num(trans_shares) qty,
           balance_key(shrs_ownd_folwng_trans) balance,direct_indirect_ownership directness,
           nature_of_ownership nature,security_title title,asof_day(trans_date) trade_day,trans_pricepershare price
           from raw_{t} join more_{t} using(q,accession_number,{t}_sk)
           join markers m using(q) where m.branch='{t}' and m.acc=accession_number and m.sk={t}_sk""")
    db.execute('create temp table marked as '+' union all '.join(branches))
    check(db.sql('select count(*),count(distinct(q,branch,acc,sk)) from marked').fetchall()==[(64150,64150)],'逐键')
    for t in ['SUBMISSION','REPORTINGOWNER']:view(t,INDEX,t)
    db.execute("""create temp table located as select m.*,s.issuercik issuer,asof_day(s.filing_date) as day,
         form_name(s.document_type) form,person_key(o.rptownername) person,o.rptownercik reporter
         from marked m join submission s on m.q=s.q and m.acc=s.accession_number
         join reportingowner o on o.q=m.q and o.accession_number=m.acc""")
    check(db.sql('select count(distinct(q,branch,acc,sk)) from located').fetchall()==[(64150,)],'申报或报告人缺失')
    db.execute("""create temp table eligible_keys as select * from located where kind in ('NA','ND','DA','DD')
        and regexp_full_match(issuer,'[0-9]{10}') and issuer<>'0000000000' and person<>'' and qty>=0
        and form is not null and balance is not null and day is not null""")
    return db.sql("""select count(distinct(q,branch,acc,sk)),count(distinct(q,branch,acc,sk)) filter(where day>='2008-01-01')
        from eligible_keys""").fetchall()[0]
def annual(db,yr,ref,cfg):
    dest=ROOT/yr;meta=BASE/yr/'对账.json';links=BASE/yr/'links.parquet'
    p,h=next((p,h) for p,h in cfg['files']['insiders'].items() if 'year='+yr+'/' in p)
    flags=VERSIONS/(yr+'.parquet');f=VERSIONS/(yr+'.json')
    check(sha(Path(p))==h and sha(meta)==ref and sha(links)==read(meta)['links'] and
      sha(f)==read(VERS)['annual'][yr] and sha(flags)==read(f)['sha256'] and read(f)['source']==ref,'分区绑定 '+yr)
    binding=dict(program=sha(SCRIPT),prior=ref,flags=sha(f),vendor=h,proof=sha(PROOF))
    if not dest.exists():
        with tempfile.TemporaryDirectory(dir=ROOT) as d:
            stage=Path(d)
            for name,path in [('vendor',p),('old_links',links),('flags',flags)]:
                db.read_parquet(str(path),hive_partitioning=False).create_view(name,replace=True)
            totals=db.sql(f"""select count(*),count(distinct({PK})),countif(linkage='CANDIDATE'),countif(flags<>0),
              countif(prior_candidate<>(linkage='CANDIDATE')) from old_links join flags using({PK})""").fetchall()[0]
            check(totals[0]==totals[1]==read(meta)['rows'] and totals[-1]==0,'旧键')
            direct=db.sql("""select count(*) from old_links l join markers m on
                l.sec.q=m.q and l.sec.acc=m.acc and l.sec.branch=m.branch and l.sec.sk=m.sk""").fetchall()[0][0]
            check(not direct,'旧候选存在冲突行 '+yr)
            db.execute(f"""create or replace temp table vendor_rows as select {PK},issuer,date as day,formtype as form,
                person_key(ownername) person,securityadcode kind,transactioncode code,abs(num(transactionshares)) qty,
                balance_key(sharesownedfollowingtransaction) balance,directorindirect directness,
                natureofownership vendor_nature,transactiondate vendor_day,transactionpricepershare vendor_price,
                linkage,hits,vendor_hits,flags from vendor join old_links using({PK}) join flags using({PK})""")
            check(db.sql(f'select count(*),count(distinct ({PK})) from vendor_rows').fetchall()==[totals[:2]],'全分母')
            qr=','.join("'"+n+"'" for n in read(meta)['quarters'])
            db.execute(f"""create or replace temp table matches as select {PK},flags,hits,vendor_hits,linkage,
                count(*) marked_hits,countif(new_n<>'1') identical_hits,
                countif(vendor_nature<>'' and vendor_nature=nature) ownership_hits,
                countif(vendor_day=trade_day and vendor_day<>'' and num(price)=num(vendor_price)
                    and vendor_nature<>'' and vendor_nature=nature) strict_hits
                from vendor_rows join eligible_keys using({JOIN}) where q in ({qr})
                group by {PK},flags,hits,vendor_hits,linkage""")
            stats=db.sql("""select count(*),countif(identical_hits>0),countif(flags<>0),countif(ownership_hits=1),
                countif(ownership_hits=1 and hits=marked_hits and flags=0 and vendor_hits=1),
                countif(strict_hits=1 and hits=marked_hits and flags=0 and vendor_hits=1),
                countif(linkage<>'AMBIGUOUS' or marked_hits<2 or hits<marked_hits)
                from matches""").fetchall()[0]
            check(stats[-1]==0,'原匹配分歧 '+yr+str(stats))
            part=stage/'影响.parquet'
            db.execute(f"copy (select *,false as eligible from matches order by {PK}) to ? (format parquet,compression zstd)",[str(part)])
            check(db.execute('select count(*) from read_parquet(?) where not eligible',[str(part)]).fetchall()==[(stats[0],)],'回读')
            counts=dict(zip('affected identical flagged ownership_hit ownership_hint strict_hint unexpected'.split(),stats))
            counts.update(rows=totals[0],candidates=totals[2],version_flags=totals[3],direct=direct)
            save_new(stage/'核对.json',dict(binding=binding,counts=counts,sha256=sha(part),eligible=False))
            stage.rename(dest)
    receipt=dest/'核对.json';r=read(receipt)
    check(r['binding']==binding and not r['eligible'] and sha(dest/'影响.parquet')==r['sha256'],'影响文件')
    return sha(receipt),r['counts']
def run():
    guard(ROOT,4<<30);cfg=scope();ROOT.mkdir(exist_ok=True,parents=True)
    parts={};c=Counter()
    with connect() as db,tempfile.TemporaryDirectory(dir=ROOT) as tmp:
        setup(db);eligible,covered=population(db,cfg,Path(tmp)/'markers.csv')
        for yr,h in sorted(read(PRIOR)['years'].items()):
            guard(ROOT,4<<30);parts[yr],cnt=annual(db,yr,h,cfg);c.update(cnt)
            if len(parts)%5==0:print(yr,dict(c),flush=True)
    v=read(VERS)['counts']
    check(len(parts)==19 and c['rows']==v['rows'] and c['candidates']==v['prior_candidates'] and c['version_flags']==v['flagged'],'总计')
    print(save_new(SUMMARY,dict(plan=sha(PLAN),version=RULE,snapshot=V,source=sha(PROOF),versions=sha(VERS),
        program=sha(SCRIPT),parts=parts,counts=dict(c),joinable=eligible,from_2008=covered,
        note='仅定位此前歧义。持有方式非空且逐字一致只提供复核线索。排除版本风险仍不能推定身份、时点、精度及唯一交易。',eligible=False,applied=0)),dict(c))
if __name__=='__main__':
    with external_output_lock(M/'内部人全列复验.lock'):run()
