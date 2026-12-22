"""Operational review input for GP_AT, scoped to the actual dependency, never a source for training."""
from research_notice_reverse import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,
    connect,VERSION,TemporaryDirectory,DATES,D,persist,POLICY as BASE,REPORT as REVERSE,DEST as REV)
from research_reliability_check import RISK,R,REPORT as AUDIT,DEST as TRACE
from catalog import check_eligibility
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'通知复验队列'
REPORT=DEST/'月末复验索引.json'
POLICY=dict(BASE,目标='将可靠性通知的双向差异转为可直接查询的逐月复核队列。按必要来源与报告归并任务。',
 输入='正向报告依赖、反向SEC原件及旧试点差异回执，原始资料绑定保持不变。',
 判断规则='按实际证券、月末和报告原行核对。正文期间相交优先隔离，多重身份或档案关系单列，其余按报告与通知范围查证。未用到通知前版本只保留原标记。其他时点和身份限制不变。',
 输出='原观察状态、通知状态、逐项影响与反查依据。缺失或收件无证绝不自动签发资格。',
 业务边界='仅GP_AT原试算快照。没有跳过股票或替换报告。本表只做事后质量管理，不进入任何特征，不能用未来通知过滤历史股票。',
 独立验收='从实际引用提取涉及证券月，以两路集合核对队列及候选键。验证跨用途、未知证券、日期与版本不允许返回其他记录。',
 完成条件='原键全量守恒、查无回退、可核至具体版本和通知。缺证未解保持部分。')
SOURCES=[(RISK,'959506f0922ebb32719884f87e42a6b553f3461e6e9a1d87909964168a05dd9c'),
    (AUDIT,'db42cc7ddcd165a69d7cb4c52ee414048f6c80b9628edff911331a12337a0444'),
    (DATES,'d11531ba6a09db4d9fc462546a49d2c280a930236ea87d1f47d15d9402d1c360'),
    (REVERSE,'c6f21b58fc5d3f186a99ca0498b0f235acb730d5e6cc712bfa8349aff099509a')]
def prepare(db):
    refs={}
    for p,h in SOURCES:
        check(sha(p)==h,'回执版本')
        doc=read(p)
        check((doc['plan'],doc['snapshot'],doc['manual'],doc['version'],doc['applied'],doc['eligible'])==
              (sha(PLAN),V,VERSION,RULE,0,False),'版本')
        refs[str(p)]=h
        for name,value in doc['files'].items():
            f=p.parent/name
            check(sha(f)==value,'分区变动');refs[str(f)]=value
    for k,p in [('base',R/'逐月排查.parquet'),('h',R/'实际依赖.parquet'),('n',D/'状态.parquet'),
      ('x',REV/'未标记引用.parquet'),('missing',REV/'缺主体.parquet'),('b',TRACE/'差异追溯.parquet')]:
        db.read_parquet(str(p)).create_view(k)
    return refs
def compile_queue(db):
    q=db.execute
    q("""create temp table tasks as with f as (
         select h.security_id,h.d,h.idx,h.dim,h.reportperiod,h.filed,h.notice_line,null::varchar accession,
          case when n.hits!=1 or n.reused or n.identity_state='E' or n.shared or h.symbol_change or n.after_model
           then 'LINK_REVIEW' when h.route=h.dim then 'PRIMARY_REVIEW' else 'FALLBACK_REVIEW' end reason
          from h join n using(security_id,notice_line))
       select * from f union all select security_id,d,idx,dim,reportperiod,filed,null,accessionNumber,
          if(in_scope,'PERIOD_HOLD','OTHER_PERIOD') from x""")
    q("""create temp table ledger as with w as (
       select security_id,d,count(*) dependencies,bool_or(reason='PERIOD_HOLD') period_hold,
         bool_or(reason='LINK_REVIEW') link_review,bool_or(reason='OTHER_PERIOD') other_period
         from tasks group by 1,2)
       select a.security_id,a.d,a.numerical_state,a.notice_review,a.scope,
         case when w.period_hold then 'PERIOD_HOLD'
          when m.security_id is not null then 'CIK_MISSING'
          when w.link_review then 'LINK_REVIEW'
          when w.other_period then 'OTHER_PERIOD'
          else a.scope end review_state,
         coalesce(w.dependencies,0) dependencies,b.tag pilot_exception,false eligible
       from base a left join w using(security_id,d) left join missing m using(security_id)
       left join b on b.security_id=a.security_id and b.d=a.d""")
    check(q("""select count(*),count(distinct(security_id,d)),countif(numerical_state='FINITE'),
       countif(dependencies>0),countif(period_hold),count(pilot_exception),countif(eligible) from
       (select *,review_state='PERIOD_HOLD' period_hold from ledger)""").fetchall()==[(346942,346942,210700,4334,14,128,0)],'范围或冲突')
    keys=lambda s:set(q(s).fetchall())
    check(keys("select security_id,d from ledger where dependencies>0")==
          keys('select security_id,d from x')|keys('select security_id,d from h'),'复核范围')
    check(keys("select security_id,d from ledger where review_state='PERIOD_HOLD'")==
          keys("select security_id,d from x where in_scope"),'期间风险')
    return [list(r) for r in q("""select review_state,count(*),countif(numerical_state='FINITE'),count(distinct security_id),
        sum(dependencies) from ledger group by 1 order by 1""").fetchall()]
def lookup(purpose,snapshot,security_id,day):
    check(purpose=='GP_AT' and snapshot==V,'不支持用途或版本')
    guard(DEST);doc=read(REPORT)
    check(doc['program']==sha(SCRIPT) and doc['plan']==sha(PLAN) and doc['snapshot']==V and
      doc['version']==RULE and doc['manual']==VERSION and all(sha(DEST/k)==h for k,h in doc['files'].items()),'版本或文件')
    with connect() as db:
        result={'purpose':purpose,'snapshot':snapshot,'eligible':False,'state':'UNREVIEWED','evidence':str(REPORT)}
        for name,k in [('status','逐月索引'),('tasks','报告影响')]:
            rows=db.execute("""select * from read_parquet(?) where security_id=? and d=?
               order by all""",[str(DEST/(k+'.parquet')),security_id,day]).fetchall()
            result[name]=[dict(zip([x[0] for x in db.description],r)) for r in rows]
        if result['status']:result['state']=result['status'][0]['review_state']
        return result
def run():
    guard(OUT,4<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        refs=prepare(db);stats=compile_queue(db)
        files=persist(db,Path(tmp),[('逐月索引','ledger','security_id,d'),('报告影响','tasks','security_id,d,idx,notice_line,accession')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=refs,
          policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'回读')
    probe=lookup('GP_AT',V,'SHARADAR:197945','2020-02-28')
    check(probe['state']=='PERIOD_HOLD' and len(probe['tasks'])==4 and not probe['eligible'],'未标记输入')
    for key,day in [('SHARADAR:197945','2020-02-29'),('SHARADAR:0','2020-02-28')]:
        check(lookup('GP_AT',V,key,day)['state']=='UNREVIEWED','不能替代')
    for purpose,version in [('ROC10',V),('GP_AT','unknown')]:
        try:lookup(purpose,version,'SHARADAR:197945','2020-02-28')
        except ValueError:continue
        raise AssertionError('用途或版本')
    print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    import sys
    if len(sys.argv)==5:
        import json
        print(json.dumps(lookup(*sys.argv[1:]),ensure_ascii=False))
    else:
        check(len(sys.argv)==1,'参数应为用途、快照、永久证券编号和观察日')
        with external_output_lock(M/'试点原行回查.lock'):run()
