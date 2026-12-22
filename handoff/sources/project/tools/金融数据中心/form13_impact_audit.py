"""Independent reconstruction of the exclusion set from filing cardinalities and source keys."""
from collections import Counter
from pathlib import Path
from center import guard,read,check,sha,M,V,external_output_lock
from evidence import save_new
from governance import WORK,PLAN,RULE
from normalize import connect
from form13_availability import filings
from form13_match import OUT as MATCH
from form13_reindex import HEAD,CERT,OUT as EDITS,prior,bound
from form13_header_replay import OUT as RAW
from form13_impact import OUT as RESULTS,scope

SCRIPT=Path(__file__)
OUT=WORK/'机构持仓版本复核'/sha(SCRIPT)[:16]
POLICY={
'目标':'独立复核所有季度持仓的申报范围限制和下游影响。',
'范围':'全部机构、明细和证券，未提供季度包的报告日单列。',
'业务边界':'唯一主申报仅表示没有观察到版本异常，不能证明供应商可见或真实持仓。',
'输入':'EDGAR 实际索引、SEC 原始申报头、D010 主键、原始行独立复算、版本影响结果。',
'输出':'按期复查凭证、实际覆盖、异常、证券与机构交叉影响。',
'判断规则':'反向从 EDGAR 与季度表分别只取满足全部严格条件的一份原始申报，再查所有被排除键。',
'核验依据':'独立限定两个来源的唯一性、申报号一致、日期有效和无跨主体记录，不依赖已计算的时点分类。',
'容差':'键值、记录数、两侧汇总和限制集合完全一致。',
'异常分类':'汇总或单键差异、时间异常、唯一性失败、无窗口和独立证据缺失单列。',
'修复方法':'按机构与报告日查明原件和索引差异，重验受影响明细及汇总。',
'修复边界':'不以事后修订直接改写历史记录，不改变已冻结样本。',
'关联影响':'Q14、Q16、Q19、Q21、Q22 及两条汇总。',
'独立验收':'原始键重建受限集合，与逐行例外互查。对每个汇总重算受影响计数。',
'失败恢复':'每个季度单独存证。范围或依赖不一致时保留旧证据另建版本。',
'完成条件':'完整分母和双向核验通过才允许登记部分证据。其余申报和覆盖问题继续保留。',
'持续维护':'新公开版本或历史主档调整后重新核对。'}

def expected(db):
    facts=filings(db)
    check(facts==read(EDITS/'范围.json')['time'],'source drift')
    db.read_parquet(str(HEAD/'全部.parquet'),hive_partitioning=False).create_view('header')
    db.execute("""create temp table unique_pair as
       with sec_only as (select investorid,cik,day_report,min(accessionNumber) acc,min(day_filed) filed
            from sec group by 1,2,3 having count(*)=1 and min(form)='13F-HR' and max(identities)=1
            and min(day_filed)>=day_report and count(accepted_utc)=1),
       quarter_only as (select cik,report_day,min(accession_number) acc,min(filed) filed
            from header group by 1,2 having count(*)=1 and min(submissiontype)='13F-HR'
            and min(cover_day)=report_day and min(filed)>=report_day)
       select s.investorid,s.day_report::varchar as date,s.acc from sec_only s
       inner join quarter_only q on s.cik=q.cik and s.day_report=q.report_day and s.acc=q.acc and s.filed=q.filed""")

def check_period(db,day,item,files):
    folder=RESULTS/day
    for name in ('holdings_investor','holdings_ticker','例外'):
        db.read_parquet(str(folder/(name+'.parquet')),hive_partitioning=False).create_view(name,replace=True)
    db.read_parquet([p for p in files if '/year='+day[:4]+'/' in p],hive_partitioning=False).create_view('raw',replace=True)
    db.execute("""create or replace temp table keys as
        select investorid,ticker,securitytype,p.acc from raw left join unique_pair p using(investorid,date) where date=?""",[day])
    check(db.sql('select count(*) from keys').fetchall()==[(item['rows'],)],'raw count')
    if item.get('gap'):
        check(db.sql('select count(*) from 例外').fetchall()==[(0,)],'no window')
        for table in ('holdings_investor','holdings_ticker'):
            check(not db.sql('select 1 from '+table+' where n<>no_window or review_link<>0 or withheld<>0 limit 1').fetchall(),'gap not isolated')
        return dict(n=item['rows'],no_window=item['rows'])
    db.read_parquet(str(MATCH/day/'逐键.parquet'),hive_partitioning=False).create_view('v0',replace=True)
    columns='investorid,ticker,securitytype,accession_number,diagnostic'
    if day in read(CERT)['edits']:
        db.read_parquet(str(EDITS/day/'逐键.parquet'),hive_partitioning=False).create_view('v1',replace=True)
        db.execute('create or replace temp table original as select '+columns+""" from v0
              where securitytype is not null and not exists(select 1 from v1 where v1.investorid=v0.investorid)
              union all select """+columns+' from v1 where securitytype is not null')
    else:
        db.execute('create or replace temp table original as select '+columns+' from v0 where securitytype is not null')
    db.execute("""create or replace temp table review as
        select o.*,k.acc is null or (o.accession_number is not null and k.acc<>o.accession_number) flag,
             o.diagnostic in ('WITHIN_DISPLAY','ON_EDGE') apparent,
             ends_with(o.diagnostic,'_OUTSIDE') outside_tolerance
        from keys k join original o using(investorid,ticker,securitytype)""")
    n,restricted,apparent,withheld,gap=db.sql("""select count(*),countif(flag),countif(apparent),
        countif(flag and apparent),countif(outside_tolerance) from review""").fetchall()[0]
    check(n==item['rows'],'original join')
    a='select '+columns+',apparent from review where flag'
    b='select '+columns+',withheld from 例外'
    for left,right in [(a,b),(b,a)]:
        check(not db.sql(left+' except all '+right+' limit 1').fetchall(),'exclusions '+day)
    for table,key in [('holdings_investor','investorid'),('holdings_ticker','ticker')]:
        q=f"""select {key},count(*),countif(flag),countif(apparent),countif(apparent and flag),countif(outside_tolerance)
              from review group by 1"""
        r=f'select {key},n,review_link,agreement,withheld,numeric_gap from {table}'
        check(not db.sql(q+' except all '+r+' limit 1').fetchall() and not db.sql(r+' except all '+q+' limit 1').fetchall(),'axis '+table)
    return dict(n=n,review_link=restricted,agreement=apparent,withheld=withheld,numeric_gap=gap)

def run():
    guard(OUT,6<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    policy,cfg,jobs=scope()
    main=RESULTS/'申报版本影响.json'
    proof=read(main)
    check(policy==read(RESULTS/'规则与范围.json') and proof['binding']==sha(RESULTS/'规则与范围.json')
          and set(proof['quarters'])==set(cfg['days']) and proof['states']=={j['id']:'PARTIAL' for j in jobs},'Q21 binding')
    rule=save_new(OUT/'规则.json',dict(plan=sha(PLAN),snapshot=V,version=RULE,program=sha(SCRIPT),policy=POLICY,source=sha(main)))
    totals=Counter()
    refs={}
    with connect() as db:
        expected(db)
        for day,item in sorted(cfg['days'].items(),reverse=True):
            p=RESULTS/day/'回读.json'
            doc=read(p)
            check(sha(p)==proof['quarters'][day] and doc['binding']==proof['binding']
                and all(sha(p.parent/k)==h for k,h in doc['files'].items()),'window integrity')
            target=OUT/(day+'.json')
            if not target.exists():
                guard(OUT,4<<30)
                stats=check_period(db,day,item,policy['inputs']['holdings'])
                save_new(target,dict(policy=rule,source=sha(p),counts=stats))
            r=read(target)
            check(r['policy']==rule and r['source']==sha(p) and all(doc['rows'][k]==v for k,v in r['counts'].items()),'independent read')
            totals.update(r['counts'])
            refs[day]=sha(target)
            print(day,dict(totals),flush=True)
    raw=RAW/'原件核算.json'
    source=read(raw)
    check(source['policy']==sha(RAW/'规则.json') and read(RAW/'规则.json')['source']==bound(sha(prior().parent/'范围.json'))
        and set(source['periods'])==set(read(CERT)['edits']) and all(sha(RAW/(k+'.json'))==h for k,h in source['periods'].items()),'replay')
    check(all(proof['counts'][k]==v for k,v in totals.items()) and read(OUT/'规则.json')['program']==sha(SCRIPT),'reconciliation')
    print(save_new(OUT/'独立影响核验.json',dict(rule=rule,periods=refs,raw=sha(raw),impact=sha(main),
          counts=dict(totals),eligible=False,applied=0)),dict(totals))

if __name__=='__main__':
    with external_output_lock(M/'机构持仓版本独立核验.lock'):
        run()
