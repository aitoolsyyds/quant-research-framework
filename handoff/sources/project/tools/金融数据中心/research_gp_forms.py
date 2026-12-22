"""Role-aware form audit. Preserve the initial alerts alongside all other restrictions."""
from tempfile import TemporaryDirectory
from collections import Counter
from center import M,V,guard,check,read,sha,external_output_lock,Path
from governance import WORK,RULE,PLAN
from evidence import save_new
from normalize import connect
from research_gp_windows import inputs,VERSION,POLICY as BASE
from research_gp_windows_check import REPORT as QA,DEST as D
from research_gp_links import REPORT as LINKS,DATA
from research_gp_packages import persist
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'用途与表单'
REPORT=DEST/'表单按季验收.json'
POLICY=dict(BASE,目标='识别明确由10-K年报支撑的第四季，排除单纯要求10-Q造成的误报。各项风险相互独立。',
 范围='346942个旧观察和100617个备选分别核查。保持原有风险和有效性记录，另存新规则判断。',
 输入='旧观察、原行、时钟、SEC申报定位、跨期窗口验收。',
 判断规则='仅ARQ财年第四季的唯一10-K，SEC主档与季包同申报同一主体同年同报告日同申报日，未修订且接收在观察截止前，才豁免表单类型。其他规则、金额差异隔离和供应商时钟要求保留。',
 输出='逐观察新旧表单风险、独立计数、原件依据和金额补证或冲突。用证券、日期和分支关联。无正式发布。',
 独立验收='分离各期原始和备选观察，再以独立Python从原始引用、申报、季包和截止时点逐键复核；构造季度不符、临界接收、修订、主体和多候选反例仅用于测试。',
 完成条件='表单旧计数全对账，豁免可回查，反例不豁免，原始记录未改。')
def setup(db):
    refs=inputs(db)
    check(sha(LINKS)=='7def3fa3328677c25d0b41f1ee4d4c4c6d5c3c4e06feda4e4b86eee2cc086552'
        and sha(QA)=='90e75865504a35bb99a024a5eac09c3feb526cd666013fd9cfd0070772eca42e','上游')
    for n,f,receipt in [('obs',DATA/'观察与限制.parquet',LINKS),('z',D/'版本影响.parquet',QA)]:
        refs[str(receipt)]=sha(receipt);refs[str(f)]=read(receipt)['files'][f.name]
        check(sha(f)==refs[str(f)],'观察绑定')
        db.read_parquet(str(f)).create_view(n)
    return refs
def build(db):
    q=db.execute
    q("""create temp table rule_source as with sub as (
        select idx,count(*) cnt,min(adsh) acc,min(package) pkg,min(issuer) issuer,min(fy) fy,min(fp) fp,
          min(period) period,min(sub_day) sub_day,min(form) form,min(nciks) parties
        from l where via='SEC_ID' group by idx)
      select b.idx,b.dimension,b.fiscalperiod,b.cik,b.security_id,b.reportperiod,b.filed,b.candidates,b.multiple_versions,
        e.accession,e.form,e.amended,e.clock_conflict,e.subjects,e.received_from,
        x.cnt,x.acc,x.pkg,x.issuer,x.fy,x.fp,x.period,x.sub_day,x.form package_form,x.parties,
        count(*) over(partition by b.idx) variants
      from b join ev e using(idx) left join sub x using(idx)""")
    q("""create temp table decision as select *,coalesce(
        dimension='ARQ' and fiscalperiod=fy||'-Q4' and fp='FY' and form='10-K' and package_form='10-K'
        and variants=1 and candidates=1 and cnt=1 and accession=acc and pkg is not null and issuer=cik and cik!=''
        and parties='1' and subjects=1 and not amended and not clock_conflict and not multiple_versions
        and sub_day=replace(filed,'-','') and period=replace(reportperiod,'-','') and received_from is not null,false) supported_form,
        if(dimension='ARY',form not in ('10-K','20-F','40-F','10-KT'),form not in ('10-Q','10-QT')) old_warning
        from rule_source""")
    q("""create temp table rolls as with used as (select security_id,d,phase,cutoff,unnest(ids) idx from obs),
       flags as (select idx,bool_or(old_warning) old_warning,max(received_from) filter(supported_form) receipt
         from decision group by 1)
       select security_id,d,phase,countif(old_warning) warnings,countif(coalesce(receipt<cutoff,false)) excused,
          countif(old_warning and (receipt is null or receipt>=cutoff)) remaining
       from used join flags using(idx) group by 1,2,3""")
    q("""create temp table effective as select o.* exclude(eligible),r.excused,r.remaining,
       z.amount_state,z.outcome,z.reason version_test,z.last_asset,
       case when o.phase!='FINITE' then 'NOT_SCORED'
          when z.outcome in ('BASIS_CONFLICT','DIFFERENCE') or z.reason in ('OFFSET','EARLIER_BASIS_CONFLICT')
             then 'WINDOW_ALERT'
          when z.amount_state in ('BRIDGE_CONFLICT','DIRECT_GP_DIFFERENCE','FLOW_DIFFERENCE') then 'SOURCE_ALERT'
          when z.reason in ('NO_SHIFT','YEAR_ONLY') and z.last_asset then 'WINDOW_AMOUNT_CHECKED'
          else 'PARTIAL' end amount_review,false eligible
       from obs o left join rolls r using(security_id,d,phase)
       left join z on o.phase='FINITE' and z.security_id=o.security_id and z.d=o.d""")
    check(q("""select count(*),count(distinct(security_id,d,phase)),countif(phase='FINITE' and outcome is null),
       countif(form_review is distinct from (remaining+excused)),countif(eligible),countif(supported>0)
       from effective""").fetchone()==(447559,447559,0,0,0,0),'旧版回放或支持范围改变')
def exception(r,cut):
    (dim,fp,cik,end,day,n,ver,acc,form,amend,conflict,subjects,ts,cnt,key,pkg,issuer,year,period,dt,sub,doc,parties,variants)=r
    return bool(dim=='ARQ' and fp.endswith('-Q4') and year==fp[:4] and period=='FY'
           and n==cnt==variants==subjects==1 and form==doc=='10-K' and key==acc and acc and pkg
           and cik and issuer==cik and parties=='1' and end.replace('-','')==dt and day.replace('-','')==sub
           and (ver,amend,conflict)==(False,False,False) and ts is not None and ts<cut)
def verify(db):
    from datetime import timedelta
    warnings=set();passage={};tests=0
    for idx,*r in db.execute('select idx,* exclude(idx,security_id) from rule_source order by idx,accession').fetchall():
        permitted={'10-K','20-F','40-F','10-KT'} if r[0]=='ARY' else {'10-Q','10-QT'}
        if r[8] and r[8] not in permitted:warnings.add(idx)
        if r[12] and exception(r,r[12]+timedelta(seconds=1)):
            passage[idx]=r[12]
            if not tests:
                cut=r[12]+timedelta(seconds=1)
                for col,val in [(0,'ARY'),(1,r[1][:4]+'-Q3'),(4,'0000-01-01'),(5,2),(6,True),(7,'missing'),
                     (8,'10-Q'),(9,True),(10,True),(11,2),(12,cut),(12,cut+timedelta(seconds=1)),(13,2),(15,None),
                     (16,'different'),(17,'0000'),(18,'Q3'),(19,'00000000'),(21,'10-Q'),(22,'2'),(23,2)]:
                    trial=r.copy();trial[col]=val;check(not exception(trial,cut),'反例');tests+=1
    totals=Counter();rec=db.execute('select phase,ids,cutoff,form_review,excused,remaining from effective')
    while True:
        rows=rec.fetchmany(5000)
        if not rows:break
        for phase,ids,cut,prev,exc,left in rows:
            fired=warnings.intersection(ids or [])
            waived={i for i in fired if i in passage and passage[i]<cut}
            check((prev or 0,exc or 0,left or 0)==(len(fired),len(waived),len(fired-waived)),'独立表单验证')
            totals[phase]+=1
    check(sum(totals.values())==447559 and tests==21,'核对范围')
    return tests
def run():
    guard(OUT,5<<30);OUT.mkdir(parents=True,exist_ok=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        refs=setup(db);build(db);tests=verify(db)
        stats=[list(row) for row in db.execute("""select phase,count(*),countif(form_review>0),countif(excused>0),countif(remaining>0),
           countif(form_review>0 and remaining=0),countif(supported>0) from effective group by 1 order by 1""").fetchall()]
        amounts=[list(row) for row in db.execute("""select amount_state,amount_review,count(*),countif(remaining>0) from effective
              where phase='FINITE' group by 1,2 order by 1,2""").fetchall()]
        files=persist(db,Path(tmp),[('新旧风险','effective','security_id,d,phase'),('表单证据','decision','idx,accession')])
        doc=dict(snapshot=V,manual=VERSION,program=sha(SCRIPT),plan=sha(PLAN),version=RULE,source=refs,policy=POLICY,files=files,
           columns=['phase','observations','original_alert','excused_some','remaining_alert','fully_resolved_form_only','availability'],
           stats=stats,amounts=amounts,tests=tests,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'读回')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'财报可见时钟.lock'):run()
