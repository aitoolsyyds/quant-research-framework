"""Classify all actual GP dependencies and earlier-candidate dates. Keep old and projected keys separate."""
from collections import Counter,defaultdict
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M,V,guard,check,read,sha,external_output_lock
from evidence import save_new
from governance import WORK,RULE,PLAN
from normalize import connect
from incremental_fiscal import QUEUE_GP,RESULT as DELTA,GP
from asof_evidence import load_events
from research_gp_clock import inputs,VERSION,REPORT as CLOCK,DIR,MASTER
from research_gp_replay import PROOF,POLICY as BASE
from research_route import REPORT as ROUTE,FOLDER
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DATA=OUT/'分支证据'
REPORT=DATA/'逐键风险映射.json'
POLICY=dict(BASE,目标='从原报分支的所有引用追查财报时点。核查已存数值、原扣留和较早旧候选受到哪些风险影响。',
 范围='346942个原始月末键，100617个同维度较早候选。备用分支与原分支分开；未入选分支的冲突仍查既有回执。',
 输入='完整试算键、旧源文件行、修订与更名差异、SEC时序、核实的资格疑点、旧版增量队列。',
 输出='按原序号保留全部申报候选，另按观察键输出缺证、冲突与晚到计数及标记。独立保留资格、金额冲突、合并和符号差异。',
 判断规则='仅按候选主体、日期、期间定位，保留一对多关系。有晚到时点的观察从该时点前冻结使用，之后仍需公开时间和交付证据。按分支核查所有引用，不把单一最后一期推为整个窗口均可用。',
 业务边界='模型截止时刻不证明实际到达。接收晚于截止表示现有原件不足以支持当时可见，不断言实际泄漏。无精确匹配、时点冲突和申报日期修订分别计数。',
 独立验收='对全量键按输入序号和反向依赖两种方法核对实际引用。逐日复验迟到例外，摘要按观察键计数，重叠风险不可相加。')
def evidence(db):
    paths,source,files=inputs()
    refs={PROOF:'474ee586b223904f597beeb5e5c11c0737736e51f4a4130861afad30f1d063c7',
        CLOCK:'5c7aad2955e83c9ee8c942747a547e25bd7748853c0ff40f624f08ded3156ef9',
        QUEUE_GP:'47daa3f06cc066f7f9b3a3e1ca90a88ac499a19833752ff0f2a639779f2708d4',
        ROUTE:'7036b93e3970bad9172314253782919aae35c6b25c75b0d1623e512622ca24f5',
        GP/'差异逐键.json':'9c0b03e186cfc2a970fe2be2ceab4dbc60ade6f1c022c843329674eacde2e315',
        GP/'冲突引用.json':'1894ee9650f497e240b929caa1017dbff498257a867b3e7c24735e9f9b9745e0'}
    for doc,folder in [(CLOCK,DIR),(ROUTE,FOLDER)]:
        for f,h in read(doc)['files'].items():refs[folder/f]=h
    check(all(sha(p)==h for p,h in refs.items()) and read(CLOCK)['source']==files,'来源')
    load_events(db)
    db.read_parquet(paths,hive_partitioning=False).create_view('trial')
    db.read_parquet(source).create_view('facts')
    db.read_parquet(str(MASTER)).create_view('master')
    db.read_parquet(str(DIR/'截止日与备选.parquet')).create_view('alt')
    db.read_parquet(str(FOLDER/'旧键待核.parquet')).create_view('queue')
    return {str(k):v for k,v in refs.items()}
def reconcile():
    old={(s,d):m for s,d,cut,prior,extra,m in read(QUEUE_GP)['rows']}
    conflicts=defaultdict(list)
    for r in read(GP/'冲突引用.json'):
        if r['observation_date'] is None:
            check(r['use_type']=='NO_REFERENCE','缺观察日期')
            continue
        check(r['ordinal'] is not None,'缺原行')
        conflicts[r['security_id'],r['observation_date']].append([r['ordinal'],r['use_type'],r['flags']])
    change={r['ordinal']:r for r in read(GP/'差异逐键.json')}
    rerun={(r[0],r[1]):r for r in read(PROOF)['changed']}
    check(set(rerun)<=set(old) and {k for k,m in old.items() if m&32}==set(conflicts),'影响集')
    detail=[];counts=Counter()
    for k,m in sorted(old.items()):
        x=rerun.get(k);r=conflicts.get(k,[])
        if x and x[-1]==['ADD']:
            check(m&64 and x[3]=='SOURCE_NULL','前身补项')
            state='PREDECESSOR_HOLD'
        elif x:
            diff=[change[n] for n in x[6] if n in change]
            check(x[-1]==['CHANGE'] and diff and all(e['category']=='SYMBOL' and
              all(e[f]==e[f+'_new'] for f in ['assets','gp','revenue','cor']) for e in diff),'金额差异')
            state='REFERENCED_RENAME'
        elif r:state='INDEPENDENT_CONFLICT'
        elif m==8:state='MASTER_ONLY'
        else:
            check(m==152,'待分解')
            state='OTHER_DEPENDENCY'
        counts[state]+=1;detail.append([*k,m,state,r])
    check(sum(counts.values())==623,'初始队列')
    return dict(counts),detail
def collect(db):
    q=db.execute
    q("""create temp table scope as
       select security_id,observation_date d,cutoff_utc::timestamptz cutoff,route,reason,
       if(reason='MODEL_ANCHOR_AFTER_CUTOFF','ANCHOR',numerical_state) phase,
       if(route='ARY',annual_ordinals,quarter_ordinals) ids from trial
       union all select security_id,d,cutoff,route,earlier_state,'ALTERNATIVE',earlier_ids from alt
       where earlier_state='EARLIER_CANDIDATE'""")
    q("""create temp table used as select security_id,d,phase,cutoff,route,unnest(ids) idx from scope""")
    expected=q('select sum(len(ids)),count(*) from scope').fetchone()
    check(expected[1]==447559 and q('select count(*),count(distinct (security_id,d,phase,idx)) from used').fetchone()==(expected[0],)*2,'引用数量')
    q("""create temp table seen as select f.ordinal idx,f.security_id,f.dimension,f.ticker,m.cik,f.reportperiod,
       f.date filed,f.modeled_utc,f.lastupdated,f.multiple_versions from facts f join master m on m.security_id=f.security_id
       and m.issuers=1 semi join used u on u.idx=f.ordinal""")
    check(q("""select count(*) from used u join seen s on u.idx=s.idx and u.security_id=s.security_id
        and u.route=s.dimension and s.modeled_utc::timestamptz<=u.cutoff""").fetchone()[0]==expected[0],'时间或主体错配')
    q("""create temp table evidence as select s.idx,s.security_id,s.dimension,s.ticker,s.cik,s.reportperiod,s.filed,s.modeled_utc,
       s.lastupdated,s.multiple_versions,e.member,e.ordinal sec_row,e.accession,e.form,e.amended,e.clock_conflict,e.subjects,
       e.received_from,e.public_at,e.vendor_at,e.availability_quality,e.eligible
       from seen s left join filing_events e on e.family='FISCAL' and e.cik=s.cik and e.filed=s.filed and e.valid_from=s.reportperiod::date""")
    q("""create temp table level as select idx,count(accession) n,min(received_from) earliest,max(received_from) latest,
       bool_or(clock_conflict) disputed,bool_or(amended) revised,bool_or(subjects>1) multiple, bool_or(multiple_versions) versions,
       countif(public_at is not null and vendor_at is not null and eligible) complete,
       bool_or(if(dimension='ARY',form not in ('10-K','20-F','40-F','10-KT'),form not in ('10-Q','10-QT'))) form_issue
       from evidence group by idx""")
    q("""create temp table perkey as with peruse as (
       select u.security_id,u.d,u.phase,count(*) n,countif(l.n=0) missing_count,countif(l.n>1) ambiguous,
       countif(disputed) disputed,countif(revised) revisions,countif(multiple) joint,countif(versions) versions,
       countif(form_issue) form_review,countif(l.latest>u.cutoff) has_late,countif(l.earliest>u.cutoff) all_late,
       countif(l.n=1 and l.complete=1) supported
       from used u join level l using(idx) group by all)
       select s.*,coalesce(p.n,0) n,p.missing_count,p.ambiguous,p.disputed,p.revisions,p.joint,p.versions,p.form_review,
              p.has_late,p.all_late,p.supported,q.input_mask,q.venue_hold,false eligible
       from scope s left join peruse p using(security_id,d,phase)
       left join queue q on q.purpose='GP_AT' and s.security_id='SHARADAR:'||q.id and s.d=q.d""")
    check(q("""select count(*),count(distinct (security_id,d,phase)),sum(n),countif(n!=len(ids)),countif(eligible),
       countif(input_mask is not null and phase!='ALTERNATIVE') from perkey""").fetchone()==(447559,447559,expected[0],0,0,755),'复核分母')
    late=[list(x) for x in q("""select u.security_id,u.d,u.phase,u.idx,e.accession,u.cutoff::varchar,e.received_from::varchar,
          u.reason from (select * from used join (select security_id,d,phase,reason from scope) using(security_id,d,phase)) u
          join evidence e using(idx) where e.received_from>u.cutoff order by 1,2,3,4,5""").fetchall()]
    stats=[list(r) for r in q("""select phase,count(*),sum(n),countif(n=0),countif(missing_count>0),countif(ambiguous>0),
       countif(disputed>0),countif(has_late>0),countif(all_late>0),countif(revisions>0),countif(n>0 and supported=n),
       countif(input_mask is not null),count(venue_hold) from perkey group by phase order by phase""").fetchall()]
    return stats,late,list(q("select count(distinct idx),count(accession),count(public_at),count(vendor_at) from evidence").fetchone())
def run():
    guard(OUT,5<<30);OUT.mkdir(parents=True,exist_ok=True)
    counts,detail=reconcile()
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=evidence(db)
        stats,late,lookup=collect(db)
        files={}
        for name,table,order in [('原报时间引用','evidence','idx,accession,member,sec_row'),('观察与限制','perkey','security_id,d,phase')]:
            p=Path(tmp)/(name+'.parquet')
            db.execute(f'copy (select * from {table} order by {order}) to ? (format parquet,compression zstd)',[str(p)])
            db.read_parquet(str(p)).create_view('saved',replace=True)
            for a,b in [(table,'saved'),('saved',table)]:
                check(not db.execute(f'select * from {a} except all select * from {b} limit 1').fetchall(),'逐项核对')
            files[p.name]=sha(p)
        doc=dict(program=sha(SCRIPT),version=RULE,snapshot=V,manual=VERSION,plan=sha(PLAN),source=pins,policy=POLICY,
          previous=counts,detail=detail,files=files,columns=['phase','obs','links','no_ref','not_matched','ambiguous','disputes',
          'any_late','all_late_per_row','amended','delivery_evidence_complete','recheck','roster_review'],stats=stats,late=late,
          evidence_counts=lookup,eligible=False,applied=0)
        if not DATA.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DATA)
        check(read(REPORT)==doc and all(sha(DATA/k)==h for k,h in files.items()),'断点')
        print(REPORT,sha(REPORT),counts,stats,lookup,len(late),late[:2])
if __name__=='__main__':
    with external_output_lock(M/'财报可见时钟.lock'):run()
