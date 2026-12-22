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
def reg(db,pins):
    sources(db,pins,[(REV,RH,[('反向全表','inv')])])
    v=read(REV)
    check(v['partitions']==NAMES and len(NAMES)==30,'原分区')
    paths=[]
    for n in NAMES:
        f=result(n);p=f.parent/'时钟.parquet'
        check(sha(f)==v['source'][str(f)] and sha(p)==read(f)['files'][p.name],'时钟文件')
        pins[str(f)]=sha(f);pins[str(p)]=sha(p);paths.append(str(p))
    db.read_parquet(paths).create_view('clk')
    db.execute("set timezone='UTC'")
    check(db.execute('select count(*),count(distinct adsh),countif(eligible) from clk').fetchall()==[(580057,580057,0)],'全包时钟')
DEST=OUT/'交易场所受理原件'
REPORT=DEST/'三十包双版本受理.json'
POLICY=dict(BASE,目标='按申报号补核历史交易所登记的原始受理时刻，避免仅用财报目录漏掉临时公告。',
 范围='冻结的30包全部580057个申报号，含8-K系列、未进入旧池以及无登记标签者，按版独立取证。',
 输入='SEC全部披露反查、30份时钟、两版原始受理清单、申报主体的全部历史子包。',
 业务边界='只核对SEC受理事实，无权推定传播、供应商到达、历史连续挂牌、股类或可交易。',
 判断规则='主体和申报号一致、每版唯一，分别核表单、申报日和秒数。错位、变更、重复、无记录与主体不一致单列。',
 容差='原时间保留时区。附注纽约时间按就近分钟核对，前30秒含、后30秒不含。临界比较用精确秒数。',
 输出='双版SEC受理原行、成员缺件、逐件时钟分级，原行从0开始。保留未配对分母。',
 核验依据='原始压缩包、成员名及序号、两次目录原时刻、原日期与表单、SEC附注申报号。',
 独立验收='独立按ZIP成员顺序复读与历史子件核对，再由纽约本地时间核算秒差及决策边界。')
def init(db):
    pins={};reg(db,pins)
    old=verify_package()
    check(old['digest']=='ea44648ff0614a20e4cafb9d82b1db265a1e609f1c3b06f590e230d3e44db0cd'
      and sha(RECEIPT)=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0'
      and sha(PACKAGE)==read(RECEIPT)['digest']=='6afb3649c235d1d68e58e407c8221dd935b0c01888b09cb743f3281409195f31','双版')
    pins[old['path']]=old['digest'];pins[str(PACKAGE)]=sha(PACKAGE);pins[str(RECEIPT)]=sha(RECEIPT)
    ids=defaultdict(set)
    for co,adsh in db.execute('select company,adsh from clk').fetchall():ids[co].add(adsh)
    db.execute('create temp table lines(batch varchar,company varchar,adsh varchar,member0 varchar,idx int,form0 varchar,filed0 varchar,stamp varchar,period0 varchar,primary0 varchar)')
    db.execute('create temp table absent(batch varchar,company varchar,member0 varchar)')
    with TemporaryDirectory(dir=OUT) as tmp:
        for batch,path in [('prior',Path(old['path'])),('latest',PACKAGE)]:
            out=Path(tmp)/'positions.csv';gaps=[];n=0
            with ZipFile(path) as z,out.open('w',newline='') as f:
                w=csv.writer(f)
                for co,need in sorted(ids.items()):
                    root='CIK'+co+'.json'
                    if root not in z.NameToInfo:gaps.append((batch,co,root));continue
                    obj=json.loads(z.read(root))
                    check(int(obj['cik'])==int(co),'原主体')
                    for mem in [root]+[s['name'] for s in obj['filings']['files']]:
                        check(mem.startswith(root[:-5]),'子件主体')
                        if mem not in z.NameToInfo:gaps.append((batch,co,mem));continue
                        rows=obj['filings']['recent'] if mem==root else json.loads(z.read(mem))
                        for j,acc in enumerate(rows['accessionNumber']):
                            if acc in need:
                                w.writerow((batch,co,acc,mem,j,*[rows[k][j] for k in ('form','filingDate','acceptanceDateTime','reportDate','primaryDocument')]))
                                n+=1
            if gaps:db.executemany('insert into absent values (?,?,?)',gaps)
            db.execute("insert into lines select * from read_csv(?,header=false,delim=',',all_varchar=true)",[str(out)])
            print(batch,len(ids),n,len(gaps),flush=True)
    return pins
def assess(db):
    q=db.execute
    def facts(s):return [list(x) for x in q(s).fetchall()]
    q("""create temp table grouped as select batch,company,adsh,count(*) n,min(form0) f,min(filed0) fd,
        min(stamp) raw0,case when n=1 and regexp_matches(raw0,'(Z|[+-][0-9]{2}:[0-9]{2})$')
        then try_cast(raw0 as timestamptz) end ts from lines group by 1,2,3""")
    q("""create temp table paired as with joined as (select c.adsh,c.company,c.form,c.filed,c.day0,c.minute0,c.cik_status,
      c.state0 prior_state,c.first0 cutoff,a.n old_n,b.n new_n,a.ts prior_at,b.ts public_at,
      a.f=c.form and b.f=c.form and a.fd=day0file and b.fd=day0file headers,
      epoch(a.ts-c.minute0) sa,epoch(b.ts-c.minute0) sb
      from (select *,strptime(filed,'%Y%m%d')::date::varchar day0file from clk) c
      left join grouped a on c.company=a.company and c.adsh=a.adsh and a.batch='prior'
      left join grouped b on c.company=b.company and c.adsh=b.adsh and b.batch='latest')
      select *,case when cik_status is distinct from 'AGREE' then 'SUBJECT'
        when old_n is null or new_n is null then 'MISSING'
        when old_n<>1 or new_n<>1 then 'DUPLICATE'
        when not coalesce(headers,false) then 'HEADER'
        when prior_at is null or public_at is null then 'NO_TIME'
        when prior_at<>public_at then 'CHANGED'
        when sb>=-30 and sb<30 then 'MATCH' else 'TIME_REVIEW' end timing,
        public_at<cutoff before_cut, (public_at<cutoff)<>(prior_at<cutoff) cross_cut,false eligible from joined""")
    check(facts("select count(*),count(distinct adsh),countif(eligible) from paired")==[[580057,580057,0]],'逐件')
    check(not q("""select * from paired p join clk c using(adsh) where (c.old0 is not null and c.old0 is distinct from p.prior_at)
        or (c.new0 is not null and c.new0 is distinct from p.public_at) limit 1""").fetchall(),'先前交叉')
    return dict(coverage=facts("""select timing,count(*),countif(prior_state='NOT_PAIRED'),countif(before_cut),countif(cross_cut)
         from paired group by 1 order by 1"""),aligned=facts("""select timing,count(*),count(distinct p.adsh),countif(prior_state='NOT_PAIRED'),
         countif(before_cut),countif(cross_cut) from paired p join inv using(adsh) where finding='ALIGNED_DAY' group by 1 order by 1"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[("两版受理原行","lines","batch,company,adsh,member0,idx"),("缺件","absent","batch,company,member0"),("全部申报时钟","paired","adsh")])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
