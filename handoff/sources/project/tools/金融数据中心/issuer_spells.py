"""B03. Compare filed issuer/symbol observations with every historical interval, without extending validity."""
from research_delivery import (M,O,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,
    save_new,connect,VERSION,TemporaryDirectory,persist,prepare,POLICY as BASE)
from insider_index import INDEX
from security_timeline import FILES
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
DEST=OUT/'申报日与证券关系'
REPORT=DEST/'发行人代码核对.json'
POLICY=dict(BASE,目标='用已存 Form 3、4、5 的发行人编号和申报代码核查全部历史区间，列出五项用途共同身份风险。',
 范围='83 个 SEC 季包、全部主档和业务区间、全体日月观察的信号日及实际截止对应日。保留未命中和多解。',
 业务边界='申报日只作单日观察，申报代码未必是该类股份。主档 CIK 是当前线索，不证明前身或历史法律、会计主体。无时刻不推定当时已知。',
 输入='按季度索引的 SEC 申报号、历史区间、主档与冻结信号观察。原件通过季度、申报号反查。',
 输出='申报单日聚合、区间匹配、历史区间覆盖、缺区间主档、共同用途观察按日归类。仅作复核。',
 判断规则='代码只去边空格及统一大写，保留标点。占位、修订和多解单列。按有效区间左闭右开关联，不前推后延。比较不同 CIK 及同日混合申报。',
 核验依据='SEC 季度 SUBMISSION 与 D002 和 D007 历史区间。不同证据体系，仅至发行人代码线索。',
 容差='CIK 仅对一至十位非零正整数字符串补左零，禁止模糊匹配。',
 异常分类='主档缺号、代码重用、同日多主体、仅修订、无匹配、无对应历史区间、已知日不足。',
 修复方法='先追查历史发行人、公司行动和股类，再核原报封面与接收时间。不直接改记录。',
 修复边界='无申报不推断未交易。不同 CIK 不推断供应商错误。不得以事后数据消除历史疑点。',
 关联影响='B03、B04、Q03、Q04、Q14、Q17，同日观察只用于定位，未覆盖整个输入窗口。',
 独立验收='按原始季包复读，分别按代码和证券两向重建匹配。逐日对照两个观察时点，验证区间末端、多解和修订隔离。',
 失败恢复='散列绑定原始索引及证据，临时目录原子替换。证据或规则变化时另立版本。',
 完成条件='申报、映射、未匹配、主档、区间与观察完整对账，风险不丢失。未放行资格。',
 持续维护='新增或更正申报、主档修订和区间变化须重查对应证券、代码和日期。')
def init(db):
    pins=prepare(db)
    def bind(p,h):
        check(sha(p)==h,'输入 '+str(p));pins[str(p)]=h
        return read(p) if p.suffix=='.json' else str(p)
    z=bind(INDEX/'索引对账.json','818a8e3300a8b525cb7293e337cb35045f4342a54e465f169840784b6d371a27')
    cfg=bind(INDEX/'规则与范围.json',z['policy'])
    check(cfg['snapshot']==V and cfg['version']==RULE and cfg['plan']==sha(PLAN) and set(cfg['quarters'])==set(z['quarters']) and len(z['quarters'])==83,'SEC 快照')
    paths=[]
    for k,h in sorted(z['quarters'].items()):
        meta=bind(INDEX/k/'manifest.json',h)
        check(meta['quarter']==k and meta['policy']==z['policy'],'季度')
        paths.append(bind(INDEX/k/'SUBMISSION.parquet',meta['tables']['SUBMISSION']['sha256']))
    src=bind(FILES/'区间.json','7dce17909be5b07293b6ab1766b9ba027c1f7146ddb389e99cc800a9665f7bde')
    db.read_parquet(bind(FILES/'periods.parquet',src['files']['periods.parquet'])).create_view('periods')
    db.read_parquet(paths,filename=True).create_view('subs')
    return pins

def assess(db):
    q=db.execute
    db.execute("""create temp table filings as select accession_number acc,
       strptime(filing_date,'%d-%b-%Y')::date::varchar dt,document_type form,issuertradingsymbol raw_symbol,
       upper(trim(issuertradingsymbol)) sym,lpad(issuercik,10,'0') issuer,
       document_type in ('3','4','5') original,regexp_extract(filename,'/([0-9]{4}q[1-4])/SUBMISSION',1) quarterly
       from subs""")
    check(q("""select count(*),count(distinct acc),count(distinct quarterly),countif(quarterly='' or dt is null),
       countif(not regexp_full_match(issuer,'[0-9]{10}') or issuer='0000000000') from filings""").fetchall()
       ==[(4496561,4496561,83,0,0)],'申报分母')
    check(q("select count(*) from subs where not regexp_full_match(issuercik,'[0-9]{1,10}')").fetchall()==[(0,)],'CIK')
    q("""create temp table observations as select sym,dt,issuer,count(*) filings,countif(original) originals,
        countif(sym<>raw_symbol) cleaned,min(acc) filter(original) example,min(acc) filter(not original) amendment,
        sym not in ('','NA','NONE','NULL','N/A','N.A.','NOT APPLICABLE','UNKNOWN','NIL','NOT LISTED') usable
        from filings group by sym,dt,issuer""")
    q("""create temp table spans as select m.permaticker::int id,m.cik master_cik,m.price_role,m.issuers,
         p.security_id,p.symbol_hint sym,p.valid_from lo,p.valid_to hi,p.transition,p.segment,p.issue,p.symbol_gap,
         count(*) over(partition by p.symbol_hint) same_code_spans
         from periods p join master m using(security_id)""")
    q("""create temp table matched as select a.sym,a.dt,s.id,s.lo,s.master_cik,a.issuer,a.originals,a.filings,
        count(*) over(partition by a.sym,a.dt,a.issuer) nspans
        from observations a join spans s on a.sym=s.sym and a.dt>=s.lo and a.dt<s.hi where a.usable""")
    q("""create temp table days as with tally as (
        select id,lo,dt,master_cik,max(nspans) alternatives,sum(filings)::int filings,sum(originals)::int originals,
           countif(originals>0) issuers,countif(originals>0 and issuer=master_cik) agrees,
           countif(originals>0 and issuer<>master_cik) differs
        from matched group by id,lo,dt,master_cik)
        select *,case when alternatives>1 then 'OVERLAP' when originals=0 then 'AMENDMENT_ONLY'
          when master_cik is null then 'NO_MASTER_CIK' when agrees>0 and differs>0 then 'MIXED'
          when differs>0 then 'DIFFERENT' else 'SAME_HINT' end finding from tally""")
    q("""create temp table coverage as select s.*,count(dt) filing_days,countif(finding='SAME_HINT') same_days,
       countif(finding='DIFFERENT') other_days,countif(finding='MIXED') mixed_days,
       countif(finding='OVERLAP') overlap_days,countif(finding='NO_MASTER_CIK') missing_cik_days,
       countif(finding='AMENDMENT_ONLY') revision_only_days,
       min(dt) filter(finding in ('DIFFERENT','MIXED')) first_risk,max(dt) filter(finding in ('DIFFERENT','MIXED')) last_risk,
       false eligible from spans s left join days d on s.id=d.id and s.lo=d.lo group by all""")
    q("""create temp table outside as select security_id,ticker,price_role,cik,lo,hi,'NO_PRICE_INTERVAL' reason
         from master anti join periods using(security_id)""")
    q("""create temp table points as select id,d,monthly,'SIGNAL' phase,d dt from panel
          union all select id,d,monthly,'CUTOFF' phase,asof_day dt from panel""")
    q("""create temp table links as select b.id,b.d,b.monthly,b.phase,b.dt,s.lo,
          case when s.id is null then 'NO_INTERVAL' else coalesce(a.finding,'NO_OBSERVATION') end finding
          from points b left join spans s on b.id=s.id and b.dt>=s.lo and b.dt<s.hi
          left join days a on s.id=a.id and s.lo=a.lo and b.dt=a.dt""")
    q("""create temp table scopes as select phase,monthly,left(d,4) yr,finding,count(*) n,count(distinct id) securities
        from links group by all""")
    q("""create temp table alerts as select * from links where finding not in ('SAME_HINT','NO_OBSERVATION','AMENDMENT_ONLY')""")
    def rows(sql):return [list(a) for a in q(sql).fetchall()]
    check(rows('select count(*),count(distinct (id,lo)),count(distinct id),sum(filing_days) from coverage')[0][:3]==[53898,53898,31278]
        and rows('select count(*) from outside')==[[22]],'证券分母')
    check(rows('select count(*),count(distinct (id,d,monthly,phase)) from links')==[[15225378,15225378]],'观察键')
    check(rows('select sum(filings),sum(originals) from observations')==[[4496561,4378160]],'申报口径')
    return dict(filings=4496561,intervals=53898,no_interval_securities=22,
      matches=rows('select finding,count(*),count(distinct id),sum(filings) from days group by 1 order by 1'),
      uncovered=rows("""select usable,count(*),sum(filings) from observations anti join matched using(sym,dt,issuer) group by 1 order by 1"""),
      evidence=rows("""select count(*),countif(filing_days>0),countif(other_days+mixed_days>0),countif(other_days>0 and same_days>0) from coverage""")[0],
      points=rows('select phase,finding,count(*),count(distinct id) from links group by 1,2 order by 1,2'))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('申报代码日','observations','sym,dt,issuer'),('证券申报日','days','id,dt'),('历史区间','coverage','id,lo'),('无区间','outside','security_id'),('观察范围','scopes','phase,monthly,yr,finding'),('异常观察','alerts','id,d,monthly,phase')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
