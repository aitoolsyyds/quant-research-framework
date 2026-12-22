"""Isolated opening-price evidence for historical label checks only. This is NOT an input to any prediction."""
import csv,hashlib
from decimal import Decimal
from tempfile import TemporaryDirectory
from research_price_reference import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,RULE,PLAN,connect,
 save_new,MASTER,STOCKS,K,C,RAW,VERSION,YEARS,REPORT as PRICE,OUT as QUOTES,persist)
from label_inputs import OUT as LABEL,REPORT as COVER,POLICY as BASE
from label_inputs_check import PROOF
from research_quote_precision import REPORT as VERIFIED
SCRIPT=Path(__file__)
OUT=WORK/'V2.2收益观察输入'/sha(SCRIPT)[:16]
DEST=OUT/'事后开盘对照'
REPORT=DEST/'独立开盘状态.json'
POLICY=dict(BASE,目标='独立检查事后观察端点开盘价。隔离于时点特征，禁止作为历史筛选条件。',
 输入='已核日线四价及年度原行、上一轮独立核对的实际日期和全量观察键、跨入2026年的股票及拆股请求原件。',
 范围='7265747个日频进入日，346942个月末进入和退出日。未来观察延伸至2026年2月3日；未设日频退出规则。',
 判断规则='仅核开盘与零量、行情行、参照异常和历史身份。公司行动及其对价仍独立限制。按观察日对应的实际开盘日期连接，不借用邻近日期或相邻证券。大于1%仅筛查。',
 输出='两个端点分列原有状态、参照差异位、身份警报和可追溯键，不保存收益率或训练数据。',
 独立验收='核查SEC以外的交易日历及原有观察时钟，按原交易日轴直接回算跨年日期，按原始CSV序号重读2026年拆股请求。读回全部键并核对原始日期和状态。',
 完成条件='逐键回读、无未来标签写入特征侧，无空白被当通过。正式放行另核。')
def load(db):
    refs={COVER:'51a4f1d7165c3afbda11461b8db6591d35c542b21fa1502e15e96105b0de7156',
       PROOF:'10c7f8390a60ad091d38b5c022bc3a78f14b6d2570ad410638df4bb53c4ed441',
       PRICE:'3007469656676d1cb265cf2cea49d37665d84bd469e1266e0fc5d84fe480bd36',
       VERIFIED:'6ab688944e149d335d2ec2eecb6cdabf6c561869031202490756291e35c11307',
       MASTER:'2690def0a70b0affd344cb4b38f5f5eba40f577b3bfee41253ffc0ae95fb63db',
       K/'核对索引.json':'7e402f1fe03de2d477cbd451b3e9c8c147964997a64a9256c83fb5c38368d1b7',
       C/'行情交叉范围.json':'c4e60d36623940a5ab0f266552c1254fdc6163a02f5824497bf1ecba072cd190'}
    refs[K/'规则与范围.json']=read(K/'核对索引.json')['binding']
    refs[K/'split.json']=read(K/'核对索引.json')['receipts']['split']
    refs[K/'split.parquet']=read(K/'split.json')['sha256']
    cross=C/'stocks-2026.json';refs[cross]=read(C/'行情交叉范围.json')['partitions'][cross.name]
    s,=[Path(p) for p in read(STOCKS)['files'] if 'year=2026' in p]
    refs[s]=read(cross)['input'];z=Path(read(cross)['file']);refs[z]=read(cross)['sha256']
    refs[LABEL/'输入.json']=read(COVER)['binding']
    bs=[];ks=[]
    for y in YEARS[1:]:
        a=QUOTES/y/'摘要.json';p=a.parent/'四价证据.parquet';bs.append(str(p))
        refs[a]=read(PRICE)['parts'][y];refs[p]=read(a)['files'][p.name]
        b=LABEL/y/'回执.json';p=b.parent/'输入状态.parquet';ks.append(str(p))
        refs[b]=read(COVER)['parts'][y];refs[p]=read(b)['digest']
    check(all(sha(k)==v for k,v in refs.items()),'来源变化')
    for name,path in [('hist',bs),('frozen',ks),('primary26',str(s)),('kb',str(K/'split.parquet')),('cross26',str(z))]:
        db.read_parquet(path,hive_partitioning=False).create_view(name)
    return {str(k):v for k,v in refs.items()}
def extension(db):
    q=db.execute
    q("""create temp table overlap as select c.permaticker::int id,c.ticker,c.date d,s.open op,k.ordinal,k.flags,
           c.identity_hint,c.primary_zero,c.split_state
           from cross26 c join primary26 s using(ticker,date) left join kb k using(ticker,date)
           where c.date<='2026-02-03'""")
    files=read(K/'规则与范围.json')['sources']['split']
    lines=[];prev=None
    for t,n,day,p,flags,category in q("""select ticker,ordinal,d,op,flags,split_state from overlap
         where ordinal is not null order by ticker,ordinal""").fetchall():
        if t!=prev:
            data=(RAW/(t+'.csv')).read_bytes()
            check(hashlib.sha256(data).hexdigest()==files[t]['sha256'],'跨年原件')
            prev=t;data=data.splitlines()
        row=next(csv.reader([data[n-1].decode('utf8')]))
        mm,dd,year=row[0].split('/')
        check(year+'-'+mm.zfill(2)+'-'+dd.zfill(2)==day and bool(flags&15)==(category=='BAD_REFERENCE'),'跨年日期')
        op=Decimal(row[1]);diff=abs(op-Decimal(p))
        if not flags&15:check(op>0,'开盘值')
        lines.append((t,day,0 if flags&15 else 1 if not diff else 3 if diff*100>op else 2))
    q('create temp table ext as select unnest(?) ticker,unnest(?) d,unnest(?) state',[list(x) for x in zip(*lines)])
    q("""create temp table supplement as select o.id,o.d,o.ordinal,o.identity_hint,o.primary_zero,
          case when o.ordinal is null then 4 else e.state end::utinyint cmp from overlap o left join ext e using(ticker,d)""")
    check(q("""select count(*),count(distinct (id,d)),countif(cmp is null),countif(ordinal is not null)
         from supplement""").fetchall()==[(q('select count(*) from overlap').fetchall()[0][0],)*2+(0,len(lines))],'跨年范围')
def compare(db):
    q=db.execute
    dates=[(d,begin[:10],end[:10] if end else None) for d,cut,begin,end in read(COVER)['dates']]
    check(len(dates)==2766 and sum(bool(v[2]) for v in dates)==132 and dates[-1]==('2025-12-31','2026-01-05','2026-02-03'),'日历')
    q('create temp table times as select unnest(?) d,unnest(?) entry,unnest(?) finish',[list(x) for x in zip(*dates)])
    q("""create temp table openings as select id,d,ordinal,identity_hint,primary_zero,case when ordinal is null then 4
        when same_bits is null then 0 when same_bits&1>0 then 1 when large_bits&1>0 then 3 else 2 end::utinyint cmp from hist
        union all select * from supplement""")
    check(not q("""with ordered as (select d,lead(d,2) over(order by d) en,lead(d,22) over(order by d) ex
        from (select distinct d from openings)) select 1 from times t left join ordered using(d)
        where entry is distinct from en or (finish is not null and finish is distinct from ex) limit 1""").fetchall(),'开盘交易日错位')
    q("""create temp table later as with schedule as (
       select split_part(security_id,':',2)::int id,d,monthly,entry,if(monthly,finish,null) exit_day,
         enter_state,exit_state,absent,bad,pre,flags from frozen join times using(d))
       select s.*,a.cmp start_check,b.cmp end_check,a.identity_hint start_identity,b.identity_hint end_identity,
         a.ordinal first_line,b.ordinal last_line,false eligible
       from schedule s left join openings a on s.id=a.id and s.entry=a.d
          left join openings b on s.id=b.id and s.exit_day=b.d""")
    check(q("""select count(*),count(distinct (id,d,monthly)),countif(monthly),
        countif((enter_state in (1,5))!=(start_check is null)),countif(monthly and ((exit_state in (1,5))!=(end_check is null))),
        countif(monthly!=(exit_day is not null)),countif(not monthly and end_check is not null),
        countif(eligible),countif(enter_state=0 and monthly),countif(exit_state=0),countif(enter_state=0 and not monthly)
        from later""").fetchall()==[(7612689,7612689,346942,0,0,0,0,0,341820,339903,7163238)],'端点遗漏')
    return [list(r) for r in q("""select monthly,count(*),countif(enter_state=0),countif(enter_state=0 and start_check between 1 and 3),
      countif(enter_state=0 and start_check=1),countif(enter_state=0 and start_check=3),
      countif(monthly and enter_state=0 and exit_state=0 and start_check between 1 and 3 and end_check between 1 and 3),
      countif(monthly and enter_state=0 and exit_state=0 and start_check=1 and end_check=1)
      from later group by 1 order by 1""").fetchall()]
def run():
    guard(OUT,9<<30);OUT.mkdir(parents=True,exist_ok=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        refs=load(db);extension(db);stats=compare(db)
        files=persist(db,Path(tmp),[('端点核查','later','monthly,id,d'),('跨年补充','supplement','id,d')])
        doc=dict(program=sha(SCRIPT),manual=VERSION,snapshot=V,version=RULE,plan=sha(PLAN),policy=POLICY,
         source=refs,files=files,stats=stats,columns=['monthly','all','entry_bar','entry_ref','entry_exact','entry_large','both_ref','both_exact'],
         codes=['invalid_reference','exact','other_difference','large_difference','no_reference'],eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'读回')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'事后开盘对照.lock'):run()
