from issuer_spells_audit import (REPORT as AUD,M,O,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,VERSION,
    TemporaryDirectory,persist,POLICY as BASE)
from issuer_spells_clock import PACKAGE,RECEIPT
from research_gp_exposure import F,ROLES
from zipfile import ZipFile
from decimal import Decimal
from review_amounts import clean,rows
from datetime import datetime
import json,re
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
from sec_unit_batch import receipt,result,NAMES
from research_separation_axis import sources,CAL,csv,gzip
from research_panel import FILES,RESULT
from research_exchange_reverse import REPORT as EXT
from research_usage_coverage import REPORT as COV
from research_quality import COVERAGE
from sec_label_union import FIX
from collections import defaultdict
from form13_times import verify_package
REV=receipt(NAMES)
RH='808dc1819b3131fa22aef6718f8a4034e0ca158957e68b7f650ab7cfbc617910'
from venue_acceptance import REPORT as VTIME
VH='994e0513702d4081e93555cdc6e0a4c0dd253d52f4cf5e72933634bbaba3109c'
from zoneinfo import ZoneInfo
from datetime import timezone,timedelta
DEST=OUT/'逐行受理复验'
REPORT=DEST/'受理原件与决策边界.json'
POLICY=dict(BASE,目标='不依赖主体主件列出的文件顺序，验证原申报的两版完整性、时间及冲突。',
 范围='三十包全部申报，含主体不符与缺件，单独关注切换前后跨越决策截止的申报。',
 输入='原始受理ZIP两份、三十包申报原行、原时钟、市场反查原件。',
 判断规则='逐个扫描ZIP目录中所有目标主体的成员，按原始表头及原始时区重新判定并核对逐个位置。',
 容差='逐字段对照。附注时间按纽约分钟，SEC原时刻按原偏移，不改变日期或跨界状态。截止严格小于。',
 输出='逐件独立重读的类别合计、时钟冲突原因及截止前后变化。无双版证据保持未核。压缩包中未列在主清单内的子件与命中位置另存，禁止补入当前版本或据此推断可见。',
 业务边界='同源复算只确认原包内容，不可当作独立市场证据。冲突不可静默择一。',
 核验依据='ZIP全目录与原申报号，主件和子件内的原始索引，时区转换，两个版本的原文。',
 独立验收='独立Python逐行重组证据与DuckDB全外连接互核，交叉检查多重集及纽约本地时间。')
def init(db):
    pins={}
    sources(db,pins,[(VTIME,VH,[('两版受理原行','saved'),('全部申报时钟','paired'),('缺件','gaps')]),
                     (REV,RH,[('反向全表','inv')])])
    db.execute("set timezone='UTC'")
    raw=read(VTIME)['source']
    paths=[]
    for n in NAMES:
        p=result(n).parent/'时钟.parquet'
        check(sha(p)==raw[str(p)],'时钟')
        pins[str(p)]=sha(p);paths.append(str(p))
    db.read_parquet(paths).create_view('clk')
    wanted=defaultdict(set)
    for co,acc in db.execute('select company,adsh from clk').fetchall():wanted[co].add(acc)
    db.execute('create temp table back as select * from saved where false')
    with TemporaryDirectory(dir=OUT) as tmp:
        for label,src in [('latest',PACKAGE),('prior',Path(verify_package()['path']))]:
            pins[str(src)]=sha(src);check(pins[str(src)]==raw[str(src)],'原包')
            f=Path(tmp)/'index.csv';n=0;seen=set();declared=set()
            with ZipFile(src) as archive,f.open('w',newline='') as out:
                w=csv.writer(out)
                for info in archive.infolist():
                    name=info.filename
                    if not name.startswith('CIK') or name[3:13] not in wanted:continue
                    co=name[3:13]
                    check(name not in seen and name.endswith('.json'),'成员');seen.add(name)
                    with archive.open(info) as doc:rec=json.load(doc)
                    data=rec['filings']['recent'] if 'filings' in rec else rec
                    if 'cik' in rec:
                        check(int(rec['cik'])==int(co),'主体')
                        declared.add(name);declared.update(item['name'] for item in rec['filings']['files'])
                    ix={s:j for j,s in enumerate(data['accessionNumber']) if s in wanted[co]}
                    for acc in wanted[co].intersection(ix):
                        j=ix[acc]
                        w.writerow([label,co,acc,name,j,data['form'][j],data['filingDate'][j],data['acceptanceDateTime'][j],data['reportDate'][j],data['primaryDocument'][j]])
                        n+=1
            check(not declared-seen,'未找到子件')
            print(label,len(seen),n,len(seen-declared),flush=True)
            if label=='latest':db.execute('create temp table extra(batch varchar,member0 varchar)')
            if seen-declared:db.executemany('insert into extra values (?,?)',[(label,k) for k in sorted(seen-declared)])
            db.execute("insert into back select * from read_csv(?,delim=',',all_varchar=true,header=false)",[str(f)])
    return pins
def assess(db):
    q=db.execute
    check(not q('select * from gaps limit 1').fetchall(),'缺成员')
    q("create temp table linked as from back anti join extra using(batch,member0)")
    q("""create temp table unlisted as select b.*,l.member0 current_member,l.stamp current_time,
       l.form0 live_form,l.filed0 live_day, (b.form0,b.filed0,b.stamp,b.primary0,b.period0)=(l.form0,l.filed0,l.stamp,l.primary0,l.period0) same_fields,false allowed from back b join extra using(batch,member0)
       left join linked l using(batch,company,adsh)""")
    print('额外位置',q("select batch,company,adsh,member0,idx,stamp,current_member,current_time from unlisted limit 5").fetchall(),flush=True)
    for a,b in [('saved','linked'),('linked','saved')]:
        check(not q(f'from {a} except all from {b} limit 1').fetchall(),'原行位置')
    ny=ZoneInfo('America/New_York')
    def dt(stamp):return datetime.fromisoformat(stamp).astimezone(timezone.utc) if stamp else None
    q("""create temp table raw0 as select c.adsh,c.company,c.cik_status,c.form,c.filed,c.accepted,c.first0,
        o.form0,o.filed0,o.stamp,n.form0 nf,n.filed0 nfd,n.stamp ns,p.timing,p.before_cut,p.cross_cut,p.prior_at,p.public_at,p.minute0
        from clk c left join linked o on c.company=o.company and c.adsh=o.adsh and o.batch='prior'
        left join linked n on c.company=n.company and c.adsh=n.adsh and n.batch='latest'
        join paired p on p.adsh=c.adsh and p.company=c.company""")
    tally=defaultdict(int)
    for y in range(2018,2027):
        for adsh,co,status,form,filed,local,cut,of,od,os,nf,nd,ns,state,before,cross,prev,latest,minute in q(
          'select * from raw0 where left(accepted,4)=?',[str(y)]).fetchall():
            x,z=dt(os),dt(ns)
            utc=datetime.fromisoformat(local).replace(tzinfo=ny).astimezone(timezone.utc)
            check((x,z,utc)==(prev,latest,minute),adsh)
            if status!='AGREE':why='SUBJECT'
            elif not of or not nf:why='MISSING'
            elif of!=form or nf!=form or od!=nd or nd.replace('-','')!=filed:why='HEADER'
            elif x!=z:why='CHANGED'
            elif (z+timedelta(seconds=30)).replace(second=0,microsecond=0)==utc:why='MATCH'
            else:why='TIME_REVIEW'
            check(why==state and before==(z<cut if z and cut else None)
                  and cross==((z<cut)!=(x<cut) if x and z and cut else None),adsh)
            tally[why]+=1
    check(sum(tally.values())==580057,'数量')
    q("""create temp table exceptions as select *,epoch(public_at-prior_at) diff_seconds,false allowed
          from paired where timing<>'MATCH'""")
    return dict(unlisted=[list(r) for r in q('select batch,count(*),count(current_member),countif(current_time=stamp),countif(same_fields) from unlisted group by 1 order by 1').fetchall()],tally=dict(tally),aligned=[list(r) for r in q("""select e.timing,diff_seconds,count(*),countif(cross_cut)
       from exceptions e join inv using(adsh) where finding='ALIGNED_DAY' group by 1,2 order by 1,2""").fetchall()])
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[("时钟差异","exceptions","company,adsh"),("未列子件","extra","batch,member0"),("未列位置","unlisted","batch,member0,idx")])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
