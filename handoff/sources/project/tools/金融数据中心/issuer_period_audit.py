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
from issuer_period_windows import ROLL,PACK,REPORT as WINDOW
from research_gp_guard import REPORT as GUARD
from collections import defaultdict,Counter
from hashlib import sha256
DEST=OUT/'原报修订独立复核'
REPORT=DEST/'原始位置与时间复验.json'
POLICY=dict(BASE,目标='复查两版原始时间与申报范围。从历史观察反查可见版本，识别金额可用的原报线索。',
 范围='完整读取5061个主体在两版中的主件及历史子件，逐一覆盖660964个旧输入引用及全部可恢复的原报候选。',
 输入='两版SEC申报归档、历史输入列表、实际期末核对、两版季度原报定位和金额、早期8-K依据。',
 判断规则='重新枚举主件与历史条目，用独立代码对照完整行内容和时区，分开已关联时间和替代版本顺序。原报证据限原CIK、单主体、同期间、非修订、双版本时刻一致、同单位与两项精确金额。',
 输出='主件与子件核对、两版原报金额线索和各月状态、重点季度逐项风险与历史引用。另存跨截止或晚到位置。',
 业务边界='上市主体、会计连续性或到达未证明时只补证。不得用后来重报向前覆盖。仅复核有旧引用的范围，备选与已用分开统计。',
 独立验收='按完整归档行同序摘要、两版受理时间的独立解析、按历史输入数组展开的观察键与各键引用次数及备选两项金额的十进制重算复验。')
def init(db):
    db.execute("set timezone='UTC'")
    pins={}
    for doc,h,views in [(ROLL,'117bfd52cac22461c86826c7d21599b828aa66a286e069b9b25aa91b65651593',{'raw0':'申报原行','req':'申报键','r':'两版时间'}),
        (PACK,'0511fc47d2fb33314992583ce0da64831b0928583d8996fb5ea6c986fcb91d6b',{'b':'输入与季包','l':'申报定位'}),
        (WINDOW,'2be632257072d1a82d2e03f78269bbdb46cb805d4e2af0ebd20305c71055d670',{'links':'已关联','keys0':'原行范围','v':'原报及修订','a':'逐月版本','num0':'季度金额'}),
        (ROLES,'3b2056f2582991da063750c63a77ddcabe45b45ef7094ddf6fe931ee4b84ce0a',{'t':'逐月字段'}),
        (GUARD,'601ab6bdb61aa572d790d4a7758a84d69d2b2af07202d7be76b1201722879338',{})]:
        check(sha(doc)==h,'前序凭据');pins[str(doc)]=h
        for view,n in views.items():
            p=doc.parent/(n+'.parquet');h=read(doc)['files'][p.name]
            check(sha(p)==h,'文件');pins[str(p)]=h;db.read_parquet(str(p)).create_view(view)
    for manifest in (ROLL,GUARD):
        for p,h in read(manifest)['source'].items():
            if p.endswith('/submissions.zip') or '/1075531/' in p:
                check(sha(Path(p))==h,'原始来源');pins[p]=h
    return pins

def audit_zip(db):
    need=defaultdict(set)
    for company,acc in db.sql("""select cik,null from b union select coalesce(l.issuer,b.cik),l.adsh from l join b using(idx)
        union select company,acc from req where role0='NINE'""").fetchall():need[company].add(acc)
    check(len(need)==5061,'主体分母')
    def add(h,line):
        h.update(json.dumps(line,ensure_ascii=False,separators=(',',':')).encode()+b'\n')
    data=[]
    for path in [p for p in read(ROLL)['source'] if p.endswith('/submissions.zip')]:
        tag='new' if Path(path)==PACKAGE else 'old'
        found=defaultdict(sha256);total=Counter()
        for co,m,j,key,f,stamp,day,end,name in db.execute("""select company,member0,line0,acc,kind,received0,filed0,rp,primary0
              from raw0 where batch=? order by company,member0,line0""",[tag]).fetchall():
            total[co]+=1;add(found[co],[m,j,key,f,stamp,day,end,name])
        with ZipFile(path) as z:
            for co,ids in sorted(need.items()):
                primary=f'CIK{co}.json';item=json.loads(z.read(primary))
                check(str(item['cik']).zfill(10)==co,'身份')
                members=[primary]+[r['name'] for r in item['filings']['files']]
                check(len(members)==len(set(members)),'子件重计')
                h=sha256();count=0
                for member in sorted(members):
                    t=item['filings']['recent'] if member==primary else json.loads(z.read(member))
                    for j,f in enumerate(t['form']):
                        key=t['accessionNumber'][j]
                        if key not in ids and not re.match(r'^(10-?[KQ]|20-F|40-F)',f):continue
                        add(h,[member,j,key,f]+[t[col][j] or None for col in ('acceptanceDateTime','filingDate','reportDate','primaryDocument')])
                        count+=1
                check(total[co]==count and found[co].digest()==h.digest(),'申报反向复验 '+co)
                data.append((tag,co,len(members),count,h.hexdigest()))
        check(sum(total.values())==sum(x[3] for x in data if x[0]==tag),'数量')
        print('ZIP',tag,sum(total.values()),flush=True)
    check(len(data)==10122,'批次')
    db.execute('create temp table digests(batch varchar,company varchar,members int,matched int,digest varchar)')
    with TemporaryDirectory(dir=OUT) as tmp:
        import csv
        p=Path(tmp)/'checks.csv'
        with p.open('w',newline='') as f:csv.writer(f).writerows(data)
        db.execute("insert into digests select * from read_csv(?,header=false,all_varchar=true)",[str(p)])

def recheck(db):
    for stamp,at0 in db.sql("""select distinct received0,if(batch='old',earlier,later) from raw0 join r using(company,acc)
            where old_n=1 and new_n=1 and (company,acc) in (select company,acc from req union select company,acc from v)""").fetchall():
        check(datetime.fromisoformat(stamp)==at0,'受理时区')
    original=defaultdict(list);related=defaultdict(list)
    for i,old,new,am,shift in db.sql("select idx,earlier,later,ends_with(kind,'/A'),earlier<>later from links").fetchall():
        related[i].append((old,new,am,shift))
    for i,old,new,am in db.sql("select idx,earlier,later,ends_with(kind,'/A') from v").fetchall():original[i].append((old,new,am))
    count=0
    cur=db.execute("""select idx,cutoff,linked_n,visible,late,crossed,moved,linked_amended,original_before,revised_before,revised_after,boundary0 from a""")
    while batch:=cur.fetchmany(20000):
        for i,t,*stored in batch:
            nums=[0]*10
            for x,y,am,shift in related[i]:
                nums[0]+=1;nums[1]+=max(x,y)<t;nums[2]+=min(x,y)>=t;nums[3]+=min(x,y)<t<=max(x,y)
                nums[4]+=shift;nums[5]+=am and max(x,y)<t
            for x,y,am in original[i]:
                if max(x,y)<t:nums[6+int(am)]+=1
                elif min(x,y)<t:nums[9]+=1
                elif am:nums[8]+=1
            check(nums==[v or 0 for v in stored],'窗口复算')
            count+=1
    check(count==660964,'引用分母')
    values=defaultdict(list)
    for i,co,acc,tag,value,ccy,cur0 in db.sql('select idx,company,acc,tag,value,uom,currency from num0').fetchall():
        if ccy==cur0:values[i,co,acc,tag].append(Decimal(value) if value else None)
    for i,co,acc,gp,assets in db.sql('select idx,company,acc,stated_gp,stated_assets from v').fetchall():
        for name,num in [('GrossProfit',gp),('Assets',assets)]:
            arr=values[i,co,acc,name]
            check((arr[0] if len(arr)==1 else None)==num,'金额唯一')

def assess(db):
    q=db.execute
    def rows(sql):return [list(x) for x in q(sql).fetchall()]
    q("""create temp table expected as select security_id,d,cutoff,unnest(ids) idx from t""")
    for l,r in [('expected','a'),('a','expected')]:
        check(not q(f'select idx,security_id,d,cutoff from {l} except all select idx,security_id,d,cutoff from {r}').fetchall(),'应有引用键')
    q("""create temp table support as select v.*,k.candidates0,k.edits,k.used_count,
       case when not current_cik then 'OTHER_CIK' when not domestic then 'FOREIGN_FORM'
        when not (same_filing or prior_filing) then 'LATER_FILING'
        when clock0<>'SAME' then 'TIME_REVIEW' else 'ORIGINAL_MATCH' end source_state
       from v join keys0 k using(idx) where not amended and not linked and lines=1 and single_issuer and asset_equal and gp_equal""")
    q("""create temp table positions as select a.*,s.company,s.acc,s.source_state,s.earlier,s.later,
        coalesce(s.earlier<a.cutoff and s.later<a.cutoff,false) timely from a join support s using(idx)""")
    q("""create temp table important as select k.*,m.company,m.acc,m.kind,m.period,m.actual,m.filing,m.clock0,
        m.earlier,m.later,m.end_check,m.periodic,m.period_aligned,m.master_aligned,m.day_aligned
        from keys0 k join links m using(idx) where grouping0 is not null""")
    q("""create temp table delayed as select a.idx,a.security_id,a.d,a.cutoff,a.last_period,l.acc,l.earlier,l.later,
        false eligible from a join links l using(idx) where a.cutoff<=greatest(l.earlier,l.later)""")
    proof=read(GUARD)['proof']
    check(proof['accession']=='0001075531-15-000033' and
        {r[1] for r in proof['late'] if r[2]=='FINITE'}=={r[0] for r in q("select d from delayed where idx=3166491 and acc='0001075531-15-000074'").fetchall()}
        and rows('select count(*) from delayed')==[[3]],'晚到引用')
    check(rows("select count(*),count(distinct idx),countif(eligible) from support")==[[786,786,0]],'替代分母')
    check(rows("""select count(*),countif(timely),countif(eligible) from positions
           where source_state='ORIGINAL_MATCH'""")==[[2847,2847,0]],'受理与截止')
    check(rows("""select count(*),countif(end_check='PACKAGE_DIFF'),countif(day_aligned),countif(clock0='SAME')
           from important where grouping0 in ('HTML_COST','SINGLE_RESIDUAL') and not (same_day and same_end)""")==[[96,96,96,96]],'原96条')
    check(rows("select count(*),count(distinct idx),countif(eligible) from important")==[[697,696,0]],'差异分母')
    recheck(db)
    audit_zip(db)
    return dict(digests=rows("select batch,count(*),sum(members),sum(matched) from digests group by 1 order by 1"),
        positions=rows("""select source_state,count(*),countif(used_count>0),sum(used_count),countif(candidates0 is null),
            countif(edits>0) from support group by 1 order by 1"""),
        references=rows("""select count(*),count(distinct (security_id,d)),countif(linked_n is null),countif(linked_amended>0),
            countif(not timely) from positions where source_state='ORIGINAL_MATCH'""")[0],
        scope=rows("""select count(*),countif(actual_same>0),countif(package_shift>0),countif(no_period>0),
             countif(other_period>0),sum(used_count) from keys0 where grouping0 is not null""")[0],
        delayed=dict(rows=3,alternative=proof['accession'],received=proof['accepted'],supplier_arrival=None))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('原件逐主体','digests','batch,company'),('候选支持','support','idx'),('引用核实','positions','idx,d'),('重点差异','important','idx,acc'),('晚于截止','delayed','idx,d')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
