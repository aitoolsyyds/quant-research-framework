"""Join historical input references to re-read acceptance clocks without recalculating signals."""
from pathlib import Path
from collections import Counter
from center import check,read,guard,sha,M,V,external_output_lock
from governance import RULE,WORK,PLAN
from evidence import save_new
from normalize import connect
from fiscal_link import OUT as LINKS
from clock_impact import OUT as CLOCK,POLICY as BASE
from asof_evidence import instant,original_receipt

SCRIPT=Path(__file__)
OUT=WORK/'双时间历史依赖'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='按已存的真实观察截止核接收差异，验证原试算对年度和季度报告的引用。只读历史引用，不计算因子。',
 范围='已归档的全部月末与全部争议引用。日期部分匹配、别的分支或无值的历史引用单列。',
 输入='全部原月度引用、历史关联回执与原件接收秒复查。',输出='逐类引用、观察、日期和证券数，跨截止、缺时间及未证明身份。',
 判断规则='只有登记日及期间相符且在已用分支的引用才计入直接影响。其余保留待查，不能按证券代码归属。',
 独立验收='逐条查原月末证券对应的截止和序号，Python 按 UTC 比对与 DuckDB 分组观测、跨界数一致。',
 完成条件='已存引用、实际时间及原件逐一对账，报告日、登记日与分支不足不得删除。不能由未跨截止推断因子正确。')

def run():
    guard(OUT)
    OUT.mkdir(exist_ok=True,parents=True)
    links=LINKS/'回查/回读.json'
    spec=read(LINKS/'依据.json')
    src=links.parent/'原试算引用.parquet'
    scope=CLOCK/'时点影响.json'
    meta=CLOCK/'位置/回读.json'
    file=meta.parent/'接收复读.parquet'
    check(read(links)['binding']==sha(LINKS/'依据.json') and read(links)['files'][src.name]==sha(src)
        and spec['plan']==sha(PLAN) and all(sha(Path(k))==v for k,v in spec['months'].items()),'references')
    check(sha(meta)==read(scope)['table'] and read(meta)['file']==sha(file) and
          read(meta)['binding']==sha(CLOCK/'范围.json') and read(CLOCK/'范围.json')['program']==sha(SCRIPT.with_name('clock_impact.py')),'clocks')
    binding=save_new(OUT/'范围.json',dict(version=RULE,snapshot=V,plan=sha(PLAN),policy=POLICY,
             program=sha(SCRIPT),sources={str(p):sha(p) for p in (links,scope,meta,src,file,LINKS/'依据.json')}))
    with connect() as db:
        db.execute("set timezone='UTC'")
        db.read_parquet(str(file)).create_view('times')
        db.read_parquet(str(src)).create_view('refs')
        db.read_parquet(list(spec['months']),hive_partitioning=False).create_view('months')
        a=db.sql("""select count(distinct observation_date),count(*),count(distinct(security_id,observation_date)),
               sum(coalesce(len(annual_ordinals),0)+coalesce(len(quarter_ordinals),0)) from months""").fetchall()[0]
        check(a==(len(spec['months']),spec['rows'],spec['rows'],read(links)['stats']['references']),'month inputs')
        db.execute("""create temp table mapped as select r.*,t.receipt,t.received_from,t.changed_diagnostic,
               m.cutoff_utc saved_at,case when r.branch='ARY' then list_contains(m.annual_ordinals,r.ord)
                   when r.branch='ARQ' then list_contains(m.quarter_ordinals,r.ord) end ordinal_match,
               r.exact_dates and r.dependency in ('SAME_PERIOD','WINDOW') used,
               case when m.modeled_ratio is null then 'NO_VALUE' when m.route<>r.branch then 'OTHER_BRANCH'
                 when m.reportperiod=r.reportperiod then 'SAME_PERIOD' else 'WINDOW' end actual_use
               from refs r left join months m using(security_id,observation_date)
               left join times t on r.cik=t.cik and r.accession=t.accession and t.family='FISCAL' and t.clock_conflict""")
        check(db.sql('select count(*) from refs').fetchall()==db.sql('select count(*) from mapped').fetchall()
          and not db.sql("""select 1 from mapped where ordinal_match is not true or saved_at is null or
           saved_at is distinct from cutoff_utc or current_at is distinct from received_from or actual_use<>dependency
           or exact_dates is distinct from (reportperiod=reportDate and date=filed_old and not period_changed) limit 1""").fetchall(),'unmapped reference')
        result={}
        for used in (True,False):
            vals=db.execute("""select count(*),count(distinct (security_id,observation_date)),count(distinct accession),
                 count(distinct security_id),count(distinct observation_date),countif(receipt is null),
                 countif(receipt>saved_at::timestamptz),countif((receipt<=saved_at::timestamptz)<>(current_at<=saved_at::timestamptz)),
                 countif(changed_diagnostic),countif(link_state='E' or cik_size>1)
                 from mapped where used=?""",[used]).fetchall()[0]
            entries=db.execute("""select security_id,observation_date,accession,receipt,received_from,saved_at
                from mapped where used=?""",[used]).fetchall()
            matched=set()
            counts=Counter()
            for sid,day,acc,stamp,other,end in entries:
                matched.add((sid,day))
                if not stamp:
                    counts['unknown']+=1
                    continue
                stop=instant(end)
                counts['crossed']+=int((stamp<=stop)!=(other<=stop))
                counts['later']+=int(stamp>stop)
            check((len(entries),len(matched),counts['unknown'],counts['later'],counts['crossed'])==
                  (vals[0],vals[1],*vals[5:8]),'cutoff cross-check')
            result['direct' if used else 'other']=dict(zip(
             'links observations reports securities days unknown later crossed diagnostic_changes identity_warnings'.split(),vals,strict=True))
        alternatives=db.sql("""select late.cik,late.ticker,late.accession,late.form_old,late.reportperiod,late.receipt,
               orig.accession,orig.form_old,orig.receipt,late.saved_at,late.branch,late.observation_date
               from mapped late left join mapped orig on late.cik=orig.cik and late.security_id=orig.security_id
                 and late.observation_date=orig.observation_date and late.ord=orig.ord and late.branch=orig.branch
                 and orig.exact_dates and orig.receipt<=late.saved_at::timestamptz
               where late.receipt>late.saved_at::timestamptz
               order by late.cik,late.accession,late.observation_date,late.branch,orig.accession""").fetchall()
        details=[]
        for cik,ticker,acc,form,period,late,old,old_form,stamp,stop,branch,obs in alternatives:
            check(not original_receipt(cik,acc,period,stop)['evidence'],'late header visible')
            if old:
                check(original_receipt(cik,old,period,stop)['evidence'][0][1]==stamp,'prior header missing')
            details.append(dict(cik=cik,ticker=ticker,branch=branch,day=str(obs),period=str(period),cutoff=stop,
                later=acc,form=form,late_sec=late.isoformat(),candidate=old,original=old_form,
                candidate_sec=stamp.isoformat() if stamp else None,eligible=False))
        warnings=db.sql("""select count(distinct(security_id,observation_date)) from mapped
            where used and (link_state='E' or cik_size>1)""").fetchall()[0][0]
        contrasts=db.sql("""select count(*),countif(changed_diagnostic),countif(changed_diagnostic and
              filed between '2015-01-01' and '2025-12-31') from times where finding='HEADER_DIFF'""").fetchall()[0]
        report=dict(binding=binding,months=a[0],rows=a[1],references=a[3],outcomes=result,
              late_pair_candidates=details,direct_identity_warning_observations=warnings,
              diagnostic=dict(differences=contrasts[0],crossed=contrasts[1],filed_2015_2025=contrasts[2]),eligible=False)
        check(all(sha(Path(k))==v for k,v in read(OUT/'范围.json')['sources'].items()),'changed source')
        print(save_new(OUT/'截止回查.json',report),report)

if __name__=='__main__':
    with external_output_lock(M/'双时间历史依赖.lock'):
        run()
