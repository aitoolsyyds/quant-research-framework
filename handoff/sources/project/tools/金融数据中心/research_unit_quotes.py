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
from research_unit_reports import REPORT as FOUND,EDGE,LBL,ADS,CAL,sources,inputs
from research_ads_independent import REPORT as TRIAL
from research_product_independent import REPORT as ROLES0,LABEL
from sec_class_ledger import ROOT,lookup
from sec_class_prices import STOCKS,csv,gzip
from kibot_reference import BRANCH,LEDGER
from asof_evidence import HISTORY,open_archive,archives
from collections import defaultdict
DEST=OUT/'普通股提前报送与两版行情'
REPORT=DEST/'原发披露及独立价格核对.json'
POLICY=dict(BASE,目标='分离普通股、组合单位、交易代码重用和存托证券切换，核查疑似缺行发生在哪个环节。',
 范围='全部提前报送及切换日对照，11个疑似遗漏和其余冲突日，三次股类转换，原七个标签边界。',
 输入='两版还原行情、准确代码的Kibot未复权日线、SEC 8-K及年报、FINRA日报、交易日历和观察键。',
 判断规则='只按原时段股票代码查报送，按供应商记录编号查档案。对照切换两侧及原未复权收盘。单独保存双报价、成交冲突和相互印证的缺行候选。区分事先披露和事后确认。',
 业务边界='不将历史主体不明、同代码反复使用、场外报送或拆分后同名证券直接拼接。引用证据不足不能自动补价。标签隔离，不作为选股依据。',
 核验依据='SEC发行人各自拆分公告与事后说明、异源报价原行、CNMS报告、D003旧版还原键与现行报价、两侧代码区间。',
 容差='主键、未调整收盘十进制和成交量判零精确。盘前盘后口径及拆股股数不等同。仅比报价关系，不用样本多数推断真值。',
 独立验收='按原始文件逐行回验全分母，股类标签反查时钟；误报和没有异源支持的控制组均保留。',
 输出='原件和映射、双版本逐日行情、独立价格、缺失调查分级、存托边界冲突及标签并集。')
FILINGS=[
 ('GPAC','1831979/000121390021013109/ea136951-8k_globalpartner.htm','714cac9103a6235427365c85813d850a978c251dc54ba186433238201dd81f32'),
 ('HCII','1823033/000119312521083029/d227847d8k.htm','2a8d6b97ca75ffb2973ee99c6644c34e5bca80d7309ee6868e8114275d1b2a66'),
 ('QETA','1978528/000182912623007706/quettaacqcorp_8k.htm','0a0e5b4387c27de96264b3860ce6a2394147f1d99c07cf399087c90a9dc422be')]
OLDEST='b193a46e700ed90af0ab29ed9af0c0a9483b665e94098e4c5a67e45f1ba917fc'
LATEST='9db688e2fea11b434d85dfc001833dd5034c11b2fb0c59e0d863ebe8b1ab3a36'
def init(db):
    pins=inputs(db);q=db.execute
    sources(db,pins,[(FOUND,'7c81623a7234d12c1c812ab12d43a3d8913a0a9ef1ccb23a723452710d5b1d43',[('全部边界','b'),('专项','sp'),('核查键','k')]),
        (EDGE,'aab0aef8152f9011f91b88eac9c9f4db910f68d429ab0e06955dac2c80d0fc75',[('股类交接','edge'),('日期差集','gap')]),
        (LBL,'fa9d3ec445b01319a52dc895e49f862c22f048f8bf1d44639e0b9c985f838285',[('应有行待核','om')]),
        (ADS,'4fc21163fd730464d38f643353256cc57936625e7a8c2165acb1c11673dcdbb6',[('证券变更','ads'),('旧输入','refs')]),
        (TRIAL,'100b40d5fef2a384d4cd14fb86ab41c3fd0c997dbad2572956a532ccc89ab4b9',[('标签边界','mark')]),
        (ROLES0,'a49904cb17deef04ce66558a567ac924e53f354efb7a2195d3ae5222807a6d0d',[('股类标签复验','prior0')]),
        (LABEL,'c08e8865ee39c181d0e6932ec437c19bd6995a680b564276f5e64786a81a0107',[('端点核查','lab')])])
    def bind(p,h):
        pins[str(p)]=sha(p);check(pins[str(p)]==h,'来源 '+p.name)
    bind(RECEIPT,'1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0')
    bind(PACKAGE,read(RECEIPT)['digest'])
    q('create temp table notes(id int,sym varchar,file0 varchar,accepted varchar,stated varchar,approx boolean,pos int,later_path varchar,later_time varchar)')
    with ZipFile(PACKAGE) as z:
        for sym,r,h in FILINGS:
            i,c,d,later,stamp,quote,unit,alt=q('select id,company,stated,path0,accepted,passage,peer,alt from edge where sym0=?',[sym]).fetchall()[0]
            check(int(c)==int(r.split('/')[0]) and r!=later,'发行人')
            pos,=[v for v in lookup(z,int(c)) if v[1]=='8-K' and v[3]==r]
            p=ROOT/r;bind(p,h);meta=p.with_suffix(p.suffix+'.json');bind(meta,sha(meta))
            check(read(meta)['url']=='https://www.sec.gov/Archives/edgar/data/'+r and read(meta)['sha256']==h,'回执')
            lp=ROOT/later;bind(lp,read(EDGE)['source'][str(lp)])
            check(quote in clean(lp.read_text()).replace(' ,',','),'事后原文')
            x=clean(p.read_text());j=x.index('may elect to separately trade')
            phrase=x[j-180:j+850];date0=datetime.fromisoformat(d).strftime('%B %-d, %Y')
            check(re.search(r'\b'+sym+r'\b',phrase) and unit in phrase and date0 in phrase and 'nasdaq' in phrase.lower() and
                pos[4][:10]<d and stamp[:10]>d,'分拆条件 '+sym)
            q('insert into notes values (?,?,?,?,?,?,?,?,?)',[i,sym,r,pos[4],d,'on or about' in phrase,j,later,stamp])
    q("""create temp table want as select id,share0,unit0,dt from b where has_share or control0
      union select id,share0,unit0,dt from sp""")
    bind(LEDGER,'06ee711db31fe0a994f56f97667ec43d742f1f45dbbcc95875a9566c0ce86f2a')
    symbols=defaultdict(set)
    for s,d in q('select unnest([share0,unit0]) sy,dt from want').fetchall():
        if s:symbols[s].add(d)
    known={}
    with LEDGER.open() as f:
        for line in f:
            x=json.loads(line);s=x['symbol']
            if s in symbols and x['adjustment_mode']=='raw':known[s]=x
    rec=[]
    for s,days in sorted(symbols.items()):
        data={};p=BRANCH/'raw/kibot/raw'/(s+'.csv')
        if s in known:
            x=known[s];check(x['status']=='downloaded' and p.resolve()==Path(x['path']).resolve(),'报价位置')
            bind(p,x['sha256'])
            with p.open() as fd:
                for n,line in enumerate(fd,1):
                    day,a,h,l,c,v=line.strip().split(',');d=day[6:]+'-'+day[:2]+'-'+day[3:5]
                    if d in days:
                        check(d not in data and datetime.strptime(day,'%m/%d/%Y').date().isoformat()==d,'原始日期')
                        data[d]=(n,a,h,l,c,v)
        else:check(not p.exists(),'未登记')
        for d in days:rec.append((s,d,str(p) if s in known else None,*data.get(d,(None,)*6)))
    q("create temp table ref0 as select unnest(?) sym,unnest(?) dt,unnest(?) path0,unnest(?) line0,unnest(?) o,unnest(?) h,unnest(?) l,unnest(?) c,unnest(?) v",[list(x) for x in zip(*rec)])
    bind(HISTORY/'stocks/清单.json','46a2fb1f64b5c76c6c5a9828d58b250c5e80c7bb4ef32e7425d751621fb16307')
    bind(STOCKS,'f5a30a16338de64b929a8ecfc358e31718eefc1d717df9988c28c1efee884a4f')
    check(set(archives('stocks'))=={OLDEST,LATEST},'档案')
    q("""create temp table links as with t as (
      select w.*,m.ticker,m.cik,m.venue,i.sym historical_code from want w join master m on w.id=m.permaticker
      left join intervals i on w.id=i.id and w.dt>=i.lo and w.dt<i.hi)
      select * from t""")
    open_archive(db,'stocks',OLDEST)
    for src,name in [('archive_rows','oldpx'),('base_archive','newpx')]:
        q(f"""create temp table {name} as select t.id,t.dt,s.closeunadj rawclose,s.closeadj adjclose,s.volume vol,s.lastupdated upd
            from links t join {src} s on s.ticker=t.ticker and s.date=t.dt""")
    return pins
def assess(db):
    q=db.execute
    facts=lambda sql:[list(r) for r in q(sql).fetchall()]
    q("""create temp table compare as with t as (
       select id,dt,amt,unit_amt,has_share,has_unit,control0 from b where control0 or has_share
       union all select id,dt,amt,unit_amt,has_share,has_unit,false from sp anti join b using(id,dt)
       union all select id,dt,amt,unit_amt,has_share,has_unit,false from sp semi join b using(id,dt)
       where (id,dt) not in(select (id,dt) from b where control0 or has_share))
       select l.*,t.amt,t.unit_amt,t.has_share,t.has_unit,t.control0,p.rawclose,p.adjclose,p.vol,p.upd,
        h.rawclose old_close,h.vol old_vol,(p.rawclose,p.adjclose,p.vol) is distinct from (h.rawclose,h.adjclose,h.vol) changed,
        a.path0 is not null kb_file,a.line0 kb_line,a.c kb_close,a.v kb_vol,u.line0 unit_line,u.c unit_close,u.v unit_vol,
        p.rawclose::decimal(36,14)=a.c::decimal(36,14) at_share,p.rawclose::decimal(36,14)=u.c::decimal(36,14) at_unit,
        p.vol::double=0 and t.has_share and coalesce(a.v::double,0)>0 zero_conflict,false eligible
       from links l join t using(id,dt) left join newpx p using(id,dt) left join oldpx h using(id,dt)
       left join ref0 a on l.share0=a.sym and l.dt=a.dt left join ref0 u on l.unit0=u.sym and l.dt=u.dt""")
    check(facts('select count(*),count(distinct(id,dt)) from compare')==facts('select count(*),count(*) from want'),'范围一致')
    q("""create temp table missing as select o.*,n.file0,n.accepted,n.stated,n.approx,n.later_time,c.amt,c.unit_amt,c.has_share,c.has_unit,
       c.rawclose,c.old_close,c.changed,c.kb_file,c.kb_line,c.unit_line,c.at_unit,
       case when c.has_share and c.has_unit then 'BOTH_REPORTED'
            when c.has_share then 'SHARE_REPORTED' when c.has_unit then 'ONLY_UNIT_REPORT' else 'NO_REPORT' end finding
       from om o join notes n using(id) join compare c on o.id=c.id and o.asof_day=c.dt
       where c.historical_code=c.unit0 and n.stated<=o.asof_day and n.accepted[:10]<o.asof_day and n.later_time[:10]>o.asof_day""")
    check(facts('select count(*),count(distinct(id,d,monthly)),countif(in_prior or in_label or eligible) from missing')==[[11,11,0]],'遗漏')
    q("""create temp table impact as select c.*,a.legal,a.effective,a.right0,a.carry0,
       (select count(*) from refs r where r.id=c.id and r.dt=c.dt and r.valued) nrefs
       from compare c join ads a using(id,dt)""")
    q("""create temp table labels0 as select p.* exclude(previous0),true was_present,m.id is not null conversion
      from prior0 p left join mark m using(id,d,monthly) union all by name
      select m.id,m.d,m.monthly,m.asof_day,m.entry,m.exit_day,l.enter_state,l.exit_state,false eligible,false was_present,true conversion
       from mark m join lab l using(id,d,monthly,entry) anti join prior0 p using(id,d,monthly)""")
    check(facts("select count(*)-count(distinct(id,d,monthly)),countif(eligible),countif(was_present),countif(conversion) from labels0")==[[0,0,56660,7]],'标签')
    return dict(missing=facts('select finding,count(*) from missing group by all order by 1'),
      early=facts("""select count(*),countif(changed),countif(kb_line is not null),countif(kb_vol::double>0),countif(at_unit and not at_share),
        countif(at_share and not at_unit),countif(historical_code=unit0) from compare semi join (from b where has_share and not control0) using(id,dt)"""),
      carry=facts('select share0,dt,amt,kb_close,kb_vol,rawclose,nrefs,zero_conflict from impact where carry0 order by 1'),
      labels=facts('select count(*),countif(not was_present) from labels0'))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('先行公告','notes','id'),('参照原行','ref0','sym,dt'),('两版日线','compare','id,dt'),('缺口分类','missing','id,d,monthly'),('转换日冲突','impact','id,dt'),('股类标签复验','labels0','id,d,monthly')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
