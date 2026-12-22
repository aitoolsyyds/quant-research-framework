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
from research_unit_reports import REPORT as FOUND,available,inputs,CNMS,CAL,sources
from research_unit_quotes import REPORT as Q,LEDGER
from research_unit_zip import REPORT as RAW
from research_product_classes import FROM
from sec_class_ledger import ROOT,table,lookup
from sec_class_prices import gzip,csv
from collections import defaultdict
from bisect import bisect_left
from zoneinfo import ZoneInfo
DEST=OUT/'普通股提前报送独立核对'
REPORT=DEST/'日期分母和股类申报复核.json'
POLICY=dict(BASE,目标='独立排除组合单位与普通股混用，识别交易日以前已有单独登记且出现同名成交报送的股票。',
 范围='850个标的全部交易日，切换日对照，297个提前报送及旧缺行与转换边界，另列不在研究市场的主档提示。',
 输入='冻结原始CNMS文本、原行情行位、代码区间、原件封面、SEC受理时间、日历、Kibot原行和历史时钟。',
 判断规则='从两侧交易日和代码重建全键。另用独立字节行识别原件代码和成交正量，核对未出现日期。申报封面标题和证券代码同一行、交易所和CIK相符，申报日期及当地受理日都先于报送日才列较强佐证。未满足保留待查。',
 核验依据='实物公告和受理时间、两种表格解析、报送原件和异源价格。报告成交非交易所首笔凭证，正式使用需要更强身份连续性和供应商到达证据。',
 业务边界='研究市场只作筛查，主档交易所不替代当日资格。无交叉核实不改历史筛选或自动给缺行定性。风险范围另存，不用于训练。',
 输出='提前报送线索、封面及行位置、无原观察的补核范围、逐日及月末键、时钟待查。资格维持原状。',
 独立验收='日历分母、原报送、旧观察、直接报价、切换日和股类标题分开独立对账，逐键保留反例。')
def init(db):
    pins=inputs(db);q=db.execute
    sources(db,pins,[(FOUND,'7c81623a7234d12c1c812ab12d43a3d8913a0a9ef1ccb23a723452710d5b1d43',[('全部边界','b'),('核查键','k'),('专项','sp'),('逐日报送','tape'),('原件定位','ledger')]),
      (Q,'d2a2b9cfd65c78350fdfc65d9edbe64d282cc7a431d3e0b6d5f46876e774b9a4',[('参照原行','kb'),('股类标签复验','union0'),('缺口分类','missing')]),
      (RAW,'4b35b353b2e95b3d04c7840c89d3b9149ba19d291d0a9d8a2ee0f0008fafa35e',[('回放核对','px')]),
      (FROM,'808dc1819b3131fa22aef6718f8a4034e0ca158957e68b7f650ab7cfbc617910',[('反向全表','inv')])])
    original=read(FOUND)['source']|read(Q)['source']
    def pin(p):
        check(sha(p)==original[str(p)],'输入 '+p.name)
        pins[str(p)]=original[str(p)];return p
    with gzip.open(pin(CAL),'rt') as f:ds=[a['session_date'] for a in csv.DictReader(f)]
    di={d:i for i,d in enumerate(ds)}
    month_ends=set({dt[:7]:dt for dt in ds}.values())
    cross={};required=defaultdict(set)
    ranges=defaultdict(list)
    for i,s,l,h in q("select id,sym,lo,hi from intervals").fetchall():ranges[i,l].append((s,h))
    for i,unit,lo,h in q("select id,sym,lo,hi from intervals where right(sym,1)='U' and hi between '2015-01-01' and '2025-12-31'").fetchall():
        for s,end in ranges[i,h]:
            if s!=unit[:-1]:continue
            j=bisect_left(ds,h)
            check(ds[j]<end,'对照日期')
            for dt in ds[bisect_left(ds,lo):j+1]:
                cross[i,dt]=(s,unit,dt==ds[j],dt>h,dt in month_ends);required[dt].update([s,unit])
    for dt,a,u in q('select dt,share0,unit0 from sp').fetchall():
        required[dt].add(a)
        if u:required[dt].add(u)
    observed={(i,d):(a,u,ctrl,shift,m) for i,d,a,u,ctrl,shift,m in q("select id,dt,share0,unit0,control0,shifted,month_end from b").fetchall()}
    check(observed==cross,'日历重建')
    selected={};available_days=set(available())&set(required)
    check(available_days=={r[0] for r in q('select dt from ledger').fetchall()},'日报分母')
    for dt in sorted(available_days):
        p=pin(CNMS/('CNMSshvol'+dt.replace('-','')+'.txt'));data=p.read_bytes()
        pattern=rb'(?m)^'+dt.replace('-','').encode()+rb'\|('+b'|'.join(re.escape(t.encode()) for t in sorted(required[dt]))+rb')\|[^|\n]+\|[^|\n]+\|([\d.]+)\|([^\r\n]+)'
        for m in re.finditer(pattern,data):
            key=dt,m[1].decode()
            check(key not in selected,'报送重复')
            selected[key]=(data.count(b'\n',0,m.start())+1,m[2].decode(),m[3].decode())
    check(selected=={(d,s):(n,v,m) for d,s,n,v,m in q('select * from tape').fetchall()},'报送原件差异')
    flag=lambda d,s:Decimal(selected.get((d,s),(0,'0',None))[1])>0
    keys=set()
    for i,dt,a,u,ctrl,got,pos,upos in q("""select id,dt,share0,unit0,control0,captured,has_share,has_unit from b
       union all select id,dt,share0,unit0,true,captured,has_share,has_unit from sp""").fetchall():
        check((got,pos,upos)==(dt in available_days,flag(dt,a),flag(dt,u)),'报送核对')
        if pos and not ctrl:
            keys.add((i,ds[di[dt]-1],False,dt))
            if dt in month_ends:keys.add((i,dt,True,dt))
    check(keys==set(q("select id,d,monthly,asof_day from k").fetchall()),'补核分母')
    by_path=defaultdict(dict)
    for path,n,d,c,v in q('select path0,line0,dt,c,v from kb where path0 is not null').fetchall():
        by_path[path][d]=(n,c,v)
    for path,target in by_path.items():
        rows0={}
        with pin(Path(path)).open() as f:
            for n,row in enumerate(csv.reader(f),1):
                day=datetime.strptime(row[0],'%m/%d/%Y').date().isoformat()
                if day in target:rows0[day]=(n,row[4],row[5])
        check(all(rows0.get(d,(None,None,None))==val for d,val in target.items()),'对照日线')
    q("""create temp table shortlist as with candidates as (
 select z.id,z.share0,z.cik,z.lo,z.start0,z.dt,x.day0::varchar as filed0,x.adsh,x.title0,x.form,
 row_number() over(partition by z.id,z.dt order by x.day0 desc,x.adsh) pos0
 from b z join inv x on x.company=z.cik and x.sym0=z.share0 and x.day0::varchar between z.lo and z.dt
 where z.has_share and not z.control0 and z.venue='NASDAQ' and x.kind0='COMMON_HINT' and not x.inconsistent and x.venue0='NASDAQ')
 select * from candidates where pos0=1""")
    pin(RECEIPT);pin(PACKAGE)
    filings=[]
    with ZipFile(PACKAGE) as z:
        for i,s,c,a,k,dt in q("select distinct id,share0,cik,adsh,form,filed0 from shortlist order by 1,2,4").fetchall():
            f,=[x for x in lookup(z,int(c)) if x[1]==k and x[3].split('/')[1]==a.replace('-','')]
            day,_,_,r,accepted=f
            local=datetime.fromisoformat(accepted.replace('Z','+00:00')).astimezone(ZoneInfo('America/New_York')).date().isoformat()
            p=ROOT/r;receipt=p.with_suffix(p.suffix+'.json')
            pins[str(p)]=sha(p);pins[str(receipt)]=sha(receipt)
            check(read(receipt)['sha256']==sha(p) and read(receipt)['url']=='https://www.sec.gov/Archives/edgar/data/'+r,'封面原件')
            fields=table(p,s)
            exact=[x for x in fields if len(x['raw_lines'])==1 and 'nasdaq' in x['market'].lower() and
                re.search(r'\b(common stock|ordinary shares?)\b',x['title'],re.I) and
                not re.search(r'\b(unit|units|warrants?|rights?|preferred|depositary)\b',x['title'],re.I)]
            ok=len(exact)==len(fields)==1
            cell=fields[0] if fields else {}
            filings.append((i,s,c,a,dt,day,accepted,local,r,cell.get('index'),cell.get('title'),cell.get('market'),str(cell.get('raw_lines')),ok))
    check(len(filings)==20,'原件定位')
    q("""create temp table covers as select unnest(?) id,unnest(?) sym,unnest(?) cik,unnest(?) adsh,unnest(?) note_date,unnest(?) filed_date,
       unnest(?) accepted,unnest(?) local_day,unnest(?) rel,unnest(?) row0,unnest(?) title,unnest(?) mkt,unnest(?) line_ref,unnest(?) exact_row""",
       [list(x) for x in zip(*filings)])
    return pins
def assess(db):
    q=db.execute
    facts=lambda s:[list(r) for r in q(s).fetchall()]
    q("""create temp table review as with source0 as (
       select k.*,p.id is not null historical_row,c.amt,c.unit_amt,c.changed,c.kb_line,c.kb_vol,c.old_line,c.new_line,
       f.adsh,f.exact_row,f.local_day,f.filed_date,m.file0 direct_notice,
       coalesce(f.exact_row and f.filed_date<k.asof_day and f.local_day<k.asof_day and f.note_date<k.asof_day,false) earlier_cover
       from k left join panel p using(id,d,monthly,asof_day) join px c on k.id=c.id and k.asof_day=c.dt
       left join shortlist s on s.id=k.id and s.dt=k.asof_day left join covers f on f.id=s.id and f.adsh=s.adsh
       left join missing m on k.id=m.id and k.d=m.d and k.monthly=m.monthly)
       select *,case when venue<>'NASDAQ' then 'OTHER_MARKET' when historical_row then 'IN_PANEL'
          when direct_notice is not null then 'NOTICE_AND_REPORT' when earlier_cover then 'COVER_AND_REPORT'
          else 'REPORT_ONLY_OR_TIMING' end priority0 from source0""")
    check(facts("select count(*),count(distinct(id,d,monthly)),countif(historical_row<>in_panel),countif(eligible) from review")==[[309,309,0,0]],'分组')
    q("""create temp table missing0 as select id,d,monthly,asof_day,share0,unit0,priority0 from review where not historical_row and venue='NASDAQ'
       union all select id,d,monthly,asof_day,sym0,historical_symbol,'NOTICE_ONLY' from missing anti join review using(id,d,monthly)""")
    check(facts("select count(*),count(distinct(id,d,monthly)) from missing0")==[[305,305]],'原11项并集')
    check(facts("""select count(*) from union0 u left join panel p using(id,d,asof_day,monthly) where p.id is null or u.eligible""")==[[0]],'标签')
    return dict(rows=facts("select priority0,count(*),count(distinct id),countif(monthly),countif(earlier_cover),countif(kb_line is not null) from review group by all order by 1"),
      covers=facts("select count(*),countif(exact_row),countif(note_date<>filed_date) from covers"),
      check_keys=facts("select count(*),count(distinct id),countif(monthly) from missing0"))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('申报原行','covers','id,adsh'),('核查分层','review','id,d,monthly'),('观察缺口并集','missing0','id,d,monthly')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
