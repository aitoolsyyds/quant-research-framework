"""Link source lines to actual trial bindings and keep the new flags separate from release decisions."""
from research_class_reverse import REPORT as REVERSE
from research_class_audit import REPORT as AUDIT
from research_class_evidence import REPORT as REVIEW
from research_unit_windows import SRC
from research_class_prices import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,
    VERSION,TemporaryDirectory,persist,REPORT as PRICES,WINDOW,STOCKS,MASTER,O,POLICY as BASE)
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
DEST=OUT/'观察风险索引'
REPORT=DEST/'两用途增补索引.json'
POLICY=dict(BASE,目标='核实反查实际旧输入，合并分离前、分离后及资格时点线索，不覆盖旧观察。',
 输入='双代码复验、独立复核、封面证据、旧试算回执与源位置。',
 判断规则='按永久标识和交易日核对旧分桶、原始行号及旧试算。普通股端与独立普通股报价矛盾才提冲突。同日另一端不继承。已确认披露候选日不外推。',
 输出='保留分离后实际输入证据与并集索引，可按id、日期和用途反查，E为候选冲突，P为继续核查。',
 业务边界='证券范围疑点不等于股价错误；证据不自动使输入可用。正式查询不读取该表。',
 独立验收='检查两版价格、原始行和交易日。全量反查加新增观察，无重复和漏失，独立复查行号与候选结论。',
 完成条件='所有旧试算确有数值的关联记录有可查依据，无正式更新。')
UP={REVERSE:'3217ce9a25517feb31f705601c08155a6a8fe0f9eba77f3beba51dcef2e8c792',
 AUDIT:'13f31cd64ffb551d808db60c7d74066db226bd84b14a7d2cf3af838c4e544868',
 PRICES:'987930e6c110863fa0762708c7934544478912fadf66dce731b6b37975e9780f',
 REVIEW:'e71664aebdf56fa904c96b33ef545df52583a3e3d4c1c117aab00149519af1a1'}
def prepare(db):
    pins={str(p):h for p,h in UP.items()}
    check(all(sha(p)==h for p,h in UP.items()),'上游')
    for doc,name,t in [(REVERSE,'影响反查','rev'),(REVERSE,'同日双侧复验','checks'),
        (AUDIT,'双侧冲突','dual0'),(REVIEW,'用途股类风险','base')]:
        path=doc.parent/(name+'.parquet');pins[str(path)]=read(doc)['files'][path.name]
        db.read_parquet(str(path)).create_view(t)
    src=read(PRICES)['source']
    f=O.parent/'因子历史库/规划与交接/2015-2025/公共输入候选索引.json'
    m=Path(read(f)['price']['path']);v=read(m)
    old=v['source']['path'];parts=[r['path'] for r in v['partitions']]
    trial=[r['output']['path'] for r in read(SRC/'范围.json')['files'].values() if r['lane']=='price188']
    for p in [str(f),str(m),str(SRC/'范围.json'),old,*parts,*trial]:pins[p]=src[p]
    check(all(sha(Path(k))==h for k,h in pins.items()),'原件')
    db.read_parquet(parts,hive_partitioning=False).create_view('bars')
    db.read_parquet(trial,hive_partitioning=False).create_view('trial')
    db.execute("""create temp table origin as select file_row_number pos,ticker,date,closeunadj,close,volume
         from read_parquet(?,file_row_number=true) where file_row_number in (select pos from rev where old_state='VALID')""",[old])
    return pins
def assess(db):
    q=db.execute
    q("""create temp table actual as select r.*,b.ticker,o.closeunadj raw_close,o.volume raw_volume,
       c.hist,c.prior_sym,c.sl,c.kl,c.main_line,c.unit_line,c.sx,c.kx,c.sv,c.kv,
       o.closeunadj::decimal(26,10)=if(r.side0='MAIN',c.px,c.ux) same_raw,
       o.closeunadj::decimal(26,10)=c.kx unit_price,o.volume::decimal(26,6)=c.kv unit_volume,
       o.closeunadj::decimal(26,10)=c.sx share_price,
       b.ticker=o.ticker and r.dt=o.date and b.source_row_id=o.pos and b.close=o.close::double
        and r.pos=if(r.dt=r.d,t.current_source_row_id,t.lag_source_row_id)
        and b.close=if(r.dt=r.d,t.current_close,t.lag_close)
        and (r.dt=r.d or r.dt=t.lag_day) and r.cutoff_utc=t.cutoff_utc and t.numerical_status='VALID' raw_ok
       from rev r join checks c using(source_line,dt) join origin o using(pos)
       join bars b on b.permaticker=r.id and b.date=r.dt::date
       join trial t on t.security_id='SHARADAR:'||r.id and t.observation_date=r.d
       where r.old_state='VALID' and r.purpose='ROC10'""")
    check(q("""select count(*),count(distinct(id,d)),count(distinct pos),
       countif(raw_ok is distinct from true or same_raw is distinct from true or share_price is distinct from false)
       from actual""").fetchall()==[(213,213,110,0)],'旧行情证据')
    q("""create temp table consolidated as select id,d,purpose,coalesce(b.cutoff_utc,a.cutoff_utc) cutoff_utc,
        b.finding base_finding,b.class_hint,b.document,b.accepted,b.reason price_event,
        a.side0,a.reason post_finding,a.unit_price,a.unit_volume,coalesce(a.dt,z.dt) affected_day,
        coalesce(a.pos,z.pos) source_index,z.finding prior_boundary,
        case when z.finding is not null or a.side0='MAIN' then 'E' else 'P' end candidate,
        false eligible from base b full join actual a using(id,d,purpose)
        left join dual0 z using(id,d,purpose)""")
    check(q("""select count(*),count(distinct(id,d,purpose)),countif(base_finding is null),countif(eligible),
       countif(prior_boundary is not null) from consolidated""").fetchall()==[(45365,45365,106,0,2)],'并集')
    return [list(r) for r in q("""select purpose,candidate,count(*),count(distinct id),countif(base_finding is null),
        countif(post_finding is not null),countif(prior_boundary is not null)
        from consolidated group by 1,2 order by 1,2""").fetchall()]
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=prepare(db);stats=assess(db)
        files=persist(db,Path(tmp),[('分离后旧行','actual','id,d,purpose'),('观察风险并集','consolidated','id,d,purpose')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
