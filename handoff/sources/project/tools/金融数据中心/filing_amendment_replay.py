"""Independent raw SEC array and vendor CSV replay of the linked amendment population."""
from pathlib import Path
from collections import defaultdict,Counter
from itertools import groupby
import csv,io,json,zipfile,tempfile
from decimal import Decimal
from center import M,V,guard,check,external_output_lock,read,sha
from governance import PLAN,RULE,WORK
from normalize import connect
from evidence import save_new
from fiscal_disclosures import SELECT
from filing_statement_siblings import PACKAGE,SCOPE
from filing_statement_unit_review import PACKS
from filing_amendment_panel import OUT as PANEL,REPORT,FREEZE,USES,CLOCK,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'原始财报版本逐键复验'/sha(SCRIPT)[:16]
PROOF=OUT/'原件复验.json'
POLICY=dict(BASE,独立验收='按公司分组，从 SEC 28,307 个原始成员重新取出每个报送号、分卷位置及时间。按原始接收字符串和完整复合键枚举先后版本。另从供应商 ZIP 提取全部原始季度与年度记录。按双向多重集和引用重算，禁止缺行或并列覆盖。',
 业务边界='原件核实接收顺序。时钟风险沿用已有两版冲突表，若有冲突须复核时区。重复位置保留。旧引用数指金额差异队列覆盖的历史输入，不代表全部历史引用。')
def vendor(db,tmp):
    check(sha(PACKS)=='c98f78f7145a8f13a84ae4f5fd9dac4508496978148c8cd01b4264043bf57cc8','供应商清单')
    ref=read(PACKS)['files']['snapshot'];p=Path(ref['path'])
    check(sha(p)==ref['digest'],'供应商原件')
    dst=tmp/'vendor.csv'
    with zipfile.ZipFile(p) as z,z.open('fundamentals.csv') as f,dst.open('w',newline='') as w:
        r=csv.reader(io.TextIOWrapper(f,encoding='utf-8-sig'),strict=True);names=next(r)
        keys='ticker dimension date reportperiod'.split();ix=[names.index(k) for k in keys]
        out=csv.writer(w);out.writerow(keys)
        for i,row in enumerate(r,1):
            if row[ix[1]] in ('ARY','ARQ'):out.writerow([row[j] for j in ix])
    check(i==3245355,'原件行数')
    db.execute('create temp table vendor as select * from read_csv(?,header=true,all_varchar=true)',[str(dst)])
    for a,b in [('vendor','panel'),('panel','vendor')]:
        check(not db.execute(f'select ticker,dimension,date,reportperiod from {a} except all select ticker,dimension,date,reportperiod from {b} limit 1').fetchall(),'双向键')
    return ref['digest']
def records(src):
    with src.open(newline='') as f:
        for cik,it in groupby(csv.reader(f),lambda a:a[0]):
            yield cik,list(it)
def replay(tmp,db):
    check(sha(PACKAGE)==read(SCOPE)['archive'],'SEC原始索引')
    raw=tmp/'positions.csv';checkfile=tmp/'panel.csv'
    db.execute("""copy (select cik,member,ordinal,accession,form,report_raw,filed,raw_time,clock_conflict::int from s
      order by cik,member,ordinal::int) to ? (header false)""",[str(raw)]).fetchall()
    db.execute("""copy (select cik,acc,original_form,reportperiod,date,raw_time,base_form,amended::int,locations,versions,revisions,
            bases,later,earlier_base,same_day,simultaneous,clock_risk::int,read_count,ticker,dimension from panel
            where acc is not null order by cik,acc,date,ticker,dimension) to ? (header false)""",[str(checkfile)]).fetchall()
    g=records(checkfile);current=next(g,None);stats=Counter();targets=defaultdict(set)
    siblings={k:sorted(i[2] for i in v) for k,v in read(SCOPE)['groups'].items()};matched=set();read_scope={k:v['cik'] for k,v in read(SCOPE)['tasks'].items()}
    with zipfile.ZipFile(PACKAGE) as z:
        for cik,entries in records(raw):
            found={};versions=defaultdict(set);risks=set();multiplicity=Counter()
            for member,part in groupby(entries,lambda x:x[1]):
                obj=json.loads(z.read(member));stats['members']+=1
                if 'filings' in obj:
                    check(str(int(obj['cik'])).zfill(10)==cik,'主体')
                    obj=obj['filings']['recent']
                indices={i for i,f in enumerate(obj['form']) if f in SELECT}
                for _,_,pos,k,form,end,filed,stamp,risk in part:
                    j=int(pos);indices.remove(j)
                    check([obj[n][j] for n in ('accessionNumber','form','reportDate','filingDate','acceptanceDateTime')]==[k,form,end,filed,stamp],'成员原文')
                    signature=(form,end,filed,stamp)
                    check(found.setdefault(k,signature)==signature and len(stamp)==24 and stamp.endswith('Z'),'同号歧义')
                    versions[(end,form.removesuffix('/A'))].add(k);multiplicity[k]+=1
                    if risk=='1':risks.add(k)
                    stats['raw']+=1
                check(not indices,'分卷遗漏')
            stats['unique']+=len(found)
            for k in siblings.keys() & found.keys():
                form,end,_,_=found[k]
                if read_scope[k]==cik:
                    check(sorted(versions[end,form.removesuffix('/A')])==siblings[k],'样本核对')
                    matched.add(k)
            if current is None or current[0]!=cik:continue
            for _,k,form,end,filed,stamp,base,*a in current[1]:
                check(end and found[k]==(form,end,filed,stamp) and base==form.removesuffix('/A'),'申报头')
                group=versions[end,base];later=[];prior=[];revised=day=tied=0
                for key in group:
                    typ,_,d,t=found[key];amend=typ.endswith('/A');revised+=amend
                    if t>stamp and amend:later.append(key)
                    if t<stamp and not amend:prior.append(key)
                    day+=d==filed;tied+=t==stamp
                expected=[int(form.endswith('/A')),multiplicity[k],len(group),revised,len(group)-revised,len(later),len(prior),day,tied,int(bool(risks & group))]
                check(list(map(Decimal,a[:10]))==expected,'版本计数 '+k)
                stats['linked']+=1
                if later and int(a[10]):
                    stats['impacted']+=1;stats['uses']+=int(a[10])
                    targets[cik+'|'+k].update(later)
            current=next(g,None)
    check(current is None and len(matched)==29,'核对覆盖')
    return dict(stats),{k:sorted(a) for k,a in targets.items()}
def run():
    guard(OUT,5<<30);OUT.mkdir(exist_ok=True,parents=True)
    check(sha(REPORT)=='6faa282753377bd662bbbf6faa32020bb807495300c52aec6a2301c5ab062bc9','结果')
    cfg=read(FREEZE);src=read(REPORT)
    check(sha(FREEZE)==src['binding'] and sha(CLOCK)==cfg['clock'] and sha(SCOPE)==cfg['scope'] and sha(USES)==cfg['usage'],'范围')
    files={str(PANEL/(y+'.parquet')):r['file'] for y,r in src['parts'].items()}
    check(all(sha(Path(p))==h for p,h in files.items()),'输入')
    with connect() as db,tempfile.TemporaryDirectory(dir=OUT) as tmp:
        db.read_parquet(list(files)).create_view('panel')
        db.read_parquet(str(CLOCK)).create_view('s')
        db.read_parquet(str(USES)).create_view('u')
        q=db.execute
        check(q("""select count(*),count(distinct(ticker,dimension,date,reportperiod)),countif(eligible),
          countif(acc is null),countif(acc is null and (versions is not null or raw_time is not null)) from panel""").fetchall()
            ==[(875356,875356,0,90103,0)],'唯一')
        check(q("""select count(*),countif(u.acc is distinct from p.acc or u.cik is distinct from p.cik or u.security_id is distinct from p.security_id)
           from u left join panel p using(ticker,dimension,date,reportperiod)""").fetchall()==[(30200,0)],'旧用量')
        check(not q("""select 1 from panel p left join (select ticker,dimension,date,reportperiod,count(*) n,
        min(observation_date) a,max(observation_date) b from u group by all) x using(ticker,dimension,date,reportperiod)
        where p.read_count<>coalesce(x.n,0) or p.first_use is distinct from x.a or p.last_use is distinct from x.b limit 1""").fetchall(),'引用')
        old=PANEL.parent/'c746480de9bfb118'
        check(sha(old/'汇总.json')=='99261f802902b8cac8710d6a26151fad6c480ffa0733041ebd3b45e0206b0a3a','旧版')
        prior=read(old/'汇总.json')['parts']
        check(prior.keys()==src['parts'].keys() and all(sha(old/(y+'.parquet'))==r['file'] for y,r in prior.items()),'旧版分区')
        db.read_parquet([str(old/(y+'.parquet')) for y in prior]).create_view('prior')
        check(q("select countif(acc is not null and later is null),countif(earlier_base is null and amended) from prior").fetchall()==[(711754,531)],'受影响')
        check(not q("""select * replace(if(acc is null,null,coalesce(later,0)) as later,
        if(acc is null,null,coalesce(earlier_base,0)) as earlier_base) from prior except all from panel limit 1""").fetchall(),'影响限定')
        check(q('select count(*) from prior').fetchall()==[(875356,)],'前后覆盖')
        digest=vendor(db,Path(tmp));print('vendor checked',flush=True)
        stats,targets=replay(Path(tmp),db)
    check(stats==dict(raw=1036471,unique=1036468,members=28307,linked=785253,impacted=254,uses=1265),'全量')
    doc=dict(policy=POLICY,version=RULE,plan=sha(PLAN),snapshot=V,program=sha(SCRIPT),source=sha(REPORT),scope=sha(SCOPE),
       stats=stats,baseline=sha(old/"汇总.json"),delta_amended_without_earlier_base=531,targets=targets,vendor=digest,sec=read(SCOPE)['archive'],eligible=False,applied=0)
    print(save_new(PROOF,doc),stats,len(targets),len({k for ks in targets.values() for k in ks}));check(read(PROOF)==doc,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
