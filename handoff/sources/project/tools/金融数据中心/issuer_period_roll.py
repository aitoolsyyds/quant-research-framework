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
from issuer_quarter_replay import REPORT as TRIAL,COVER
from issuer_spells_clock import REPORT as TIME
from research_gp_packages import REPORT as PACK
from collections import defaultdict
import csv
DEST=OUT/'两版定期申报索引'
REPORT=DEST/'原报修订及期末.json'
POLICY=dict(BASE,目标='用两次归档的完整 SEC 申报索引复核财报真实期末、受理时刻、原报和修订序列，弥补仅使用季包期末的偏差。',
 范围='毛利资产全部 155999 条原行依赖对应的原主体、申报候选主体及第四季对应的累计报表。包括旧观察未引用的备选。',
 输入='已校验的两版 submissions.zip、历史申报候选、季包定位和三季报候选。',
 判断规则='以申报号与候选主体联合读取。保留两个批次每一条位置以及同一主体的定期申报史。更正和过渡期单列。禁止以申报日代替实际报告期。',
 输出='两版原行及缺失成员，按原行、申报候选和累计报表分别追踪时点。',
 独立验收='从 ZIP 主件和子件重新穷举候选，复核时区和申报行。逐行对照研究期和观察前可见性。',
 业务边界='同源版本核对不能证明历史到达、会计连续或供应商数据质量。修订需按实际受理时刻与内容决定影响。')
def init(db):
    pins={}
    for doc,h,views in [(PACK,'0511fc47d2fb33314992583ce0da64831b0928583d8996fb5ea6c986fcb91d6b',{'b':'输入与季包','l':'申报定位'}),
        (COVER,'5e44d6d6250960981c0e1de0ba7b71c5e8f652c1c2680d18a7abc06b6a8370e6',{'q3':'累计申报'}),
        (TIME,'cde5a1ed9bf97cc2de1d7519987c1ab33cb97706d9731ebe34ddc99c66341f71',{})]:
        check(sha(doc)==h,'前序');pins[str(doc)]=h
        for v,f in views.items():
            p=doc.parent/(f+'.parquet')
            check(sha(p)==read(doc)['files'][p.name],'内容');pins[str(p)]=sha(p)
            db.read_parquet(str(p)).create_view(v)
    db.execute("set timezone='UTC'")
    db.execute("""create temp table requested as
       select l.idx,l.adsh,coalesce(l.issuer,b.cik) company,l.adsh acc,'INPUT' role0,l.form,l.sub_day,l.period
       from l join b using(idx)
       union all select q.idx,q.adsh,l.issuer,q.qdoc,'NINE',q.form,q.filed,q.ending
       from q3 q join l using(idx,adsh)""")
    needs=defaultdict(set)
    for company,acc in db.sql('select distinct company,acc from requested').fetchall():needs[company].add(acc)
    for company, in db.sql('select distinct cik from b').fetchall():needs[company]
    check(all(re.fullmatch('[0-9]{10}',key) for key in needs),'主体格式')
    db.execute('create temp table records(batch varchar,company varchar,member0 varchar,line0 int,acc varchar,kind varchar,received0 varchar,filed0 varchar,rp varchar,primary0 varchar)')
    db.execute('create temp table gaps(batch varchar,company varchar,member0 varchar)')
    packages={k:v for k,v in read(TIME)['source'].items() if k.endswith('/submissions.zip')}
    check(len(packages)==2 and str(PACKAGE) in packages,'归档')
    with TemporaryDirectory(dir=OUT) as tmp:
        for path,digest in sorted(packages.items()):
            check(sha(Path(path))==digest,'原件');pins[path]=digest
            batch='new' if path==str(PACKAGE) else 'old'
            absent=[];out=Path(tmp)/'refs.csv'
            with ZipFile(path) as z,out.open('w',newline='') as stream:
                w=csv.writer(stream)
                for company,ids in sorted(needs.items()):
                    name='CIK'+company+'.json'
                    if name not in z.NameToInfo:
                        absent.append((batch,company,name));continue
                    root=json.loads(z.read(name))
                    check(int(root['cik'])==int(company),'CIK')
                    for member in [name]+[x['name'] for x in root['filings']['files']]:
                        check(member.startswith('CIK'+company),'主体')
                        if member not in z.NameToInfo:
                            absent.append((batch,company,member));continue
                        doc=root['filings']['recent'] if member==name else json.loads(z.read(member))
                        for j,key in enumerate(doc['accessionNumber']):
                            form=doc['form'][j]
                            if key in ids or form.startswith(('10-K','10-Q','20-F','40-F','10K','10Q')):
                                w.writerow((batch,company,member,j,key,form,*[doc[k][j] for k in
                                    ('acceptanceDateTime','filingDate','reportDate','primaryDocument')]))
            db.execute("insert into records select * from read_csv(?,header=false,all_varchar=true,delim=',',quote='\"')",[str(out)])
            if absent:db.executemany('insert into gaps values (?,?,?)',absent)
            print(batch,len(needs),len(absent),flush=True)
    return pins
def assess(db):
    q=db.execute
    q("""create temp table per as select batch,company,acc,count(*) copies,min(kind) kind,min(filed0) filing,
        min(rp) ending,min(primary0) primary_doc,min(received0) raw0,
        if(regexp_matches(min(received0),'(Z|[+-][0-9]{2}:[0-9]{2})$'),try_cast(min(received0) as timestamptz),null) at0
        from records group by 1,2,3""")
    q("""create temp table roll as select company,acc,a.copies old_n,b.copies new_n,a.at0 earlier,b.at0 later,
        a.ending prior_end,b.ending actual,a.kind prior_kind,b.kind kind,a.filing prior_day,b.filing filing,
        case when a.copies is null or b.copies is null then 'MISSING' when a.copies<>1 or b.copies<>1 then 'DUPLICATE'
        when (a.kind,a.ending,a.filing,a.primary_doc) is distinct from (b.kind,b.ending,b.filing,b.primary_doc) then 'HEADER'
        when a.at0 is null or b.at0 is null then 'NO_TIME' when a.at0<>b.at0 then 'SHIFT' else 'SAME' end clock0
        from (from per where batch='old') a full join (from per where batch='new') b using(company,acc)""")
    q("""create temp table mapped as select r.*,s.* exclude(company,acc,clock0),coalesce(s.clock0,'ABSENT') clock0,
        case when s.actual is null then 'MISSING_END' when r.role0='NINE' then 'COMPARE_Q3'
        when s.actual<>b.reportperiod then 'OTHER_PERIOD' when r.period is null then 'NO_PACKAGE'
        when replace(s.actual,'-','')<>r.period then 'PACKAGE_DIFF' else 'MATCH' end end_check,
        b.cik,b.security_id,b.reportperiod,b.filed,b.dimension,b.fiscalperiod,b.used_count,false eligible
       from requested r join b using(idx) left join roll s using(company,acc)""")
    check(q("""select count(*),count(distinct (idx,adsh,role0,acc)),countif(role0='INPUT'),
           countif(role0='NINE'),countif(eligible) from mapped""").fetchall()==[(177659,177659,149778,27881,0)],'位置')
    def rows(s):return [list(r) for r in q(s).fetchall()]
    return dict(records=rows('select batch,count(*),count(distinct company),count(distinct (company,acc)) from records group by 1 order by 1'),
        gaps=rows('select batch,count(*) from gaps group by 1 order by 1'),
        periods=rows('select end_check,count(*) from mapped group by 1 order by 1'),
        clocks=rows('select role0,clock0,count(*) from mapped group by 1,2 order by 1,2'))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('申报原行','records','batch,company,member0,line0'),('缺件','gaps','batch,company,member0'),('两版时间','roll','company,acc'),('申报键','mapped','idx,adsh,role0,acc')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
