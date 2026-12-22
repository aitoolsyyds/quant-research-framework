from issuer_spells import (M,O,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,VERSION,
    TemporaryDirectory,persist,prepare,INDEX,FILES,REPORT as FIRST,POLICY as BASE)
from insider_index import ROOT
from zipfile import ZipFile
import csv,io,json
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
DEST=OUT/'原件反向复核'
REPORT=DEST/'申报原件与观察.json'
POLICY=dict(BASE,目标='直接读 SEC 83 个原始 ZIP。按原件复核发行人代码和证券区间，并定位信号与截止日疑点。',
 输入='冻结的 SEC 原始 SUBMISSION.tsv、主档、证券区间、旧全体观察和首次反查。',
 判断规则='CSV 独立解码全部 4496561 笔。原行和投影双向查对，按实际日期匹配永久号，分别计算两类观察。',
 输出='全部争议观察的原申报主键、原申报名称、物理行、季度和时间，及缺少有效区间的位置。',
 独立验收='按当日 CIK 集合独立判定，不复用首轮匹配结果。按范围重扫对照批次与全部分母，同一申报修订隔离。')
def init(db):
    pins=prepare(db)
    check(sha(FIRST)=='89d60f2ebff6a0df3f71e7bebf6996c5472f4fcf623e8eedc374a2b74ecf01b5','初次核对')
    pins[str(FIRST)]=sha(FIRST);a=read(FIRST)
    check(all(sha(Path(k))==v for k,v in a['source'].items()),'来源')
    for name,v in zip(['daily','alerts','scopes','cover','outside','summary'],['证券申报日','异常观察','观察范围','历史区间','无区间','申报代码日']):
        path=FIRST.parent/(v+'.parquet')
        check(sha(path)==a['files'][path.name],'上次结果')
        pins[str(path)]=sha(path);db.read_parquet(str(path)).create_view(name)
    db.read_parquet(str(FILES/'periods.parquet')).create_view('periods')
    db.execute('create temp table raw(qtr varchar,seq int,acc varchar,filed varchar,period0 varchar,amended varchar,kind varchar,cik varchar,company varchar,tkr varchar)')
    csv.field_size_limit(8<<20)
    columns='ACCESSION_NUMBER FILING_DATE PERIOD_OF_REPORT DATE_OF_ORIG_SUB DOCUMENT_TYPE ISSUERCIK ISSUERNAME ISSUERTRADINGSYMBOL'.split()
    with TemporaryDirectory(dir=OUT) as tmp:
        p=Path(tmp)/'quarter.csv'
        for n,k in enumerate(sorted(read(INDEX/'索引对账.json')['quarters'])):
            f=ROOT/(k+'.zip');doc=read(INDEX/k/'manifest.json');entry=doc['tables']['SUBMISSION']
            guard(OUT,5<<30);check(sha(f)==doc['archive'],'ZIP '+k)
            pins[str(f)]=doc['archive']
            with ZipFile(f) as z,io.TextIOWrapper(z.open(entry['member']),encoding='utf-8-sig',newline='') as stream,p.open('w',newline='') as dst:
                it=csv.reader(stream,delimiter='\t',strict=True)
                head=next(it);cols=[head.index(c) for c in columns];write=csv.writer(dst).writerow
                for seq,r in enumerate(it,1):
                    check(len(r)==len(head) and it.line_num==seq+1,'物理行 '+k)
                    write([k,seq+1,*[r[i] for i in cols]])
                check(seq==entry['rows'],'季度数量')
            db.execute("""insert into raw select * from read_csv(?,header=false,auto_detect=false,delim=',',quote='"',escape='"',
                nullstr='!AZ_RESERVED!',columns={'qtr':'varchar','seq':'integer','acc':'varchar','filed':'varchar','period0':'varchar',
                'amended':'varchar','kind':'varchar','cik':'varchar','company':'varchar','tkr':'varchar'})""",[str(p)])
            if n%20==0:print(k,seq,flush=True)
    db.read_parquet([str(INDEX/k/'SUBMISSION.parquet') for k in sorted(read(INDEX/'索引对账.json')['quarters'])],filename=True).create_view('source0')
    return pins
def assess(db):
    q=db.execute
    def both(first,second):
        for a,b in ((first,second),(second,first)):
            check(not q(f"({a}) except all ({b}) limit 1").fetchall(),'双向差异 '+first[:45])
    both('select qtr,acc,filed,period0,amended,kind,cik,tkr from raw',
         "select split_part(filename,'/',-2),* exclude(filename) from source0")
    q("""create temp table r as select *,strftime(strptime(filed,'%d-%b-%Y'),'%Y-%m-%d') dt,
        printf('%010d',cast(cik as bigint)) issuer,upper(trim(tkr)) sym,not ends_with(kind,'/A') orig from raw""")
    both("""select sym,dt,issuer,count(*),sum(orig::int),sum((sym<>tkr)::int),min(if(orig,acc,null)),min(if(orig,null,acc))
         from r group by 1,2,3""","select * exclude(usable) from summary")
    q("""create temp table p as select split_part(security_id,':',2)::integer id,valid_from lo,valid_to hi,
         symbol_hint sym,cik master_cik from periods join master using(security_id)""")
    both("select id,lo,hi,sym,master_cik from p","select id,lo,hi,sym,master_cik from cover")
    both("select security_id from master where security_id not in (select security_id from periods)","select security_id from outside")
    q("""create temp table joined as
        select id,lo,dt,acc,issuer,master_cik,orig,count(*) over(partition by acc) hits from r join p using(sym)
        where dt between lo and (hi::date-1)::varchar and
        sym not in ('','NA','NONE','NULL','N/A','N.A.','NOT APPLICABLE','UNKNOWN','NIL','NOT LISTED')""")
    q("""create temp table judged as select id,lo,dt,count(*) n,countif(orig) originals,
        case when max(hits)>1 then 'OVERLAP' when not bool_or(orig) then 'AMENDMENT_ONLY'
          when master_cik is null then 'NO_MASTER_CIK' when bool_and(issuer=master_cik) filter(orig) then 'SAME_HINT'
          when bool_or(issuer=master_cik) filter(orig) then 'MIXED' else 'DIFFERENT' end finding
        from joined group by id,lo,dt,master_cik""")
    both('select * from judged','select id,lo,dt,filings,originals,finding from daily')
    q("""create temp table hot as select r.*,j.id,j.lo,j.master_cik,v.finding,false eligible from joined j join r using(acc)
        join judged v on v.id=j.id and v.lo=j.lo and v.dt=j.dt where v.finding in ('MIXED','DIFFERENT')""")
    for phase,column in [('SIGNAL','d'),('CUTOFF','asof_day')]:
        q(f"""create or replace temp table points as select b.id,b.d,b.monthly,b.{column} dt,p.lo,
            case when p.lo is null then 'NO_INTERVAL' else coalesce(j.finding,'NO_OBSERVATION') end finding
            from panel b left join p on b.id=p.id and p.lo<=b.{column} and b.{column}<p.hi
            left join judged j on b.id=j.id and b.{column}=j.dt""")
        both("select monthly,left(d,4),finding,count(*),count(distinct id) from points group by 1,2,3",
            f"select monthly,yr,finding,n,securities from scopes where phase='{phase}'")
        both("select * from points where finding in ('NO_INTERVAL','DIFFERENT','MIXED','NO_MASTER_CIK','OVERLAP')",
             f"select id,d,monthly,dt,lo,finding from alerts where phase='{phase}'")
    q("""create temp table issues as select a.id,a.d,a.monthly,a.phase,a.dt,a.lo,a.finding,m.ticker,m.lo first_price,m.hi last_price,
        m.start_at,m.end_at,case when a.finding<>'NO_INTERVAL' then a.finding when m.security_id is null then 'NO_MASTER' when a.dt<m.start_at then 'BEFORE_START'
        when a.dt>coalesce(m.end_at,m.hi) then 'AFTER_END' else 'NO_PERIOD' end reason,false eligible
        from alerts a left join master m on a.id=m.permaticker::int""")
    both("select * from alerts","select id,d,monthly,phase,dt,lo,finding from issues")
    check(q("""select count(*),count(distinct(id,d,monthly)),count(distinct id),min(id),max(id)
        from issues where reason='NO_MASTER'""").fetchall()==[(16,8,1,636144,636144)],'缺失主档的双时点')
    check(q("""select count(*) from issues i join panel b using(id,d,monthly)
        where i.reason='NO_MASTER' and b.a_state='NO_MASTER' and b.b_state='NO_MASTER'""").fetchall()==[(16,)],'两版主档')
    def rows(sql):return [list(r) for r in q(sql).fetchall()]
    return dict(rows=rows('select count(*),count(distinct acc),count(distinct qtr) from raw')[0],
        keys=rows("select count(*),count(distinct acc),count(distinct id),count(distinct (id,dt)) from hot")[0],
        observations=rows("select monthly,count(distinct (id,d)),count(distinct id) from issues where finding in ('DIFFERENT','MIXED') group by 1 order by 1"),
        gaps=rows("select phase,reason,count(*),count(distinct id) from issues where finding='NO_INTERVAL' group by 1,2 order by 1,2"))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('历史主体原行','hot','id,dt,acc'),('观察位置','issues','id,d,monthly,phase')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
