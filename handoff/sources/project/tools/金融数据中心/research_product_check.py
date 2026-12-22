"""Reconstruct exchange observations and filing cover rows. Future prices remain in the separate outcome audit."""
import re,json
from research_product_risk import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,
   connect,VERSION,TemporaryDirectory,persist,POLICY as BASE,REPORT as PRIOR,DEST as SRC,inputs,RAW,clean,datetime,
   PACKAGE,ZipFile,keys,PRIOR as MARKET)
from nasdaq_status_check import NS,SCOPE,Grid
from research_span import STOCKS
from label_open_checks import REPORT as LABEL
SCRIPT=Path(__file__)
OUT=WORK/'V2.2收益观察输入'/sha(SCRIPT)[:16]
DEST=OUT/'产品独立复核与停牌'
REPORT=DEST/'产品与开盘复核.json'
POLICY=dict(BASE,目标='从交易所原HTML、SEC封面表格和原始受理时间复核证券类别，独立核对停牌和删除时的行情与后续开盘缺口。',
 范围='三段交易所状态表，全部原模型观察、产品风险和停牌删除交集。另核两个单位与对应普通股，保留同码接续和晚报。',
 输入='冻结日月键、历史代码、市场原件、四项产品观察、六份受理时间和原申报、原行情分区与独立开盘状态。',
 判断规则='交易所日表逐页还原。申报单位、普通股和权证分别定位。同日存在更名或实际新增并存时禁止自动按停牌清除。日期相同另比到秒截止。',
 业务边界='事后诊断专用，交易所停牌不等同退市，当日供应商正量不等同可交易，次日状态不得参与当日选股。',
 输出='按原观察键隔离停牌删除、事件归属及次交易日状态。复核后的整体类别覆盖、原件位置和同码对照。',
 独立验收='HTML标签与原序号匹配，SEC从表格列和索引复算。独立按完整观察轴反查风险集，检查未命中和跨主体误扩。',
 完成条件='原页和发行人证据可定位，核对受理时刻及异常分母，保留未验范围。')
def sources(db):
    pins=inputs(db)
    def add(p,h):
        check(sha(p)==h,'来源变化 '+p.name);pins[str(p)]=h
    for f,h in [(PRIOR,'45148ac9c99421fd680ee6015247a163e051330f676df487c140677491c5bb73'),
        (LABEL,'c08e8865ee39c181d0e6932ec437c19bd6995a680b564276f5e64786a81a0107'),
        (STOCKS,'f5a30a16338de64b929a8ecfc358e31718eefc1d717df9988c28c1efee884a4f')]:add(f,h)
    for k,h in read(PRIOR)['source'].items():
        if k not in pins:add(Path(k),h)
    for f,k,t in [(PRIOR,'单位对照','unit_rows'),(PRIOR,'潜在影响','risk'),(PRIOR,'产品来源','product'),
                  (MARKET,'市场交集','linked'),(LABEL,'端点核查','labels')]:
        p=f.parent/(k+'.parquet');add(p,read(f)['files'][p.name]);db.read_parquet(str(p)).create_view(t)
    prices=[]
    for k,h in read(STOCKS)['files'].items():
        if re.search('year=202[456]/',k):add(Path(k),h);prices.append(k)
    db.read_parquet(prices,hive_partitioning=False).create_view('bars')
    rows=[];n=0
    for lo,hi in SCOPE[1:]:
        f=NS/(lo+'.json');add(f,read(MARKET)['source'][str(f)]);pages=read(f)['pages']
        for page,item in enumerate(pages,1):
            p=Path(item['file']);add(p,item['sha256'])
            g=Grid();g.feed(p.read_text(encoding='utf-8-sig'));g.close()
            check(g.validate(page,len(pages)) and item['rows']==len(g.data)-1,'页面')
            n+=1
            for j,r in enumerate(g.data[1:],1):
                if r[0]>'2026-01-02':continue
                types={'unit','units','depositary','depository','right','rights','warrants','warrant','preferred','etf'}
                hit=set(re.findall('[a-z]+',r[2].lower()))&types
                rows.append([lo,page,j,*r[:4],bool(hit)])
    db.execute("""create temp table grid as select unnest(?) window_start,unnest(?) page,unnest(?) line_no,
      unnest(?) asof_day,unnest(?) sym,unnest(?) issuer,unnest(?) event_type,unnest(?) hit""",
      [list(v) for v in zip(*rows)])
    return pins,n,len(rows)
def check_sec(db):
    results=[]
    with ZipFile(PACKAGE) as z:
        for i,rel in enumerate(keys):
            d=read(PRIOR)['sec'][i];cik,acc,name=rel.split('/')
            v=json.loads(z.read('CIK'+cik.zfill(10)+'.json'))['filings']['recent']
            j,=[j for j,no in enumerate(v['accessionNumber']) if no.replace('-','')==acc]
            check(v['primaryDocument'][j]==name and v['form'][j]=='8-K' and v['acceptanceDateTime'][j]==d['filing'][4],'受理')
            if i not in (0,1,5):continue
            text=(RAW/rel).read_text(errors='replace');mapping={}
            for tr in re.findall(r'<tr\b.*?</tr>',text,re.S|re.I):
                cells=[clean(a) for a in re.findall(r'<td\b.*?</td>',tr,re.S|re.I) if clean(a)]
                if len(cells)==3 and cells[-1]=='The Nasdaq Stock Market LLC':
                    check(cells[1] not in mapping,'代码重复')
                    mapping[cells[1]]=cells[0]
            u,c,w=('GIGGU','GIG','GIGGW') if i==5 else ('IRAAU','IRAA','IRAAW')
            check(mapping[u].startswith('Units,') and 'warrant' in mapping[u].lower() and
                mapping[c].startswith('Class A') and 'warrant' in mapping[w].lower(),'股类对照')
            results.append([i,u,c,w])
    rows=db.execute('select id,sym,asof_day,cutoff_utc,sec_before_cutoff,filing_no,accepted_at,cik from unit_rows').fetchall()
    for i,sym,day,cut,known,j,t,cik in rows:
        rec=read(PRIOR)['sec'][j]
        check(int(cik)==rec['cik'] and t==rec['filing'][4] and
          (datetime.fromisoformat(t)<=datetime.fromisoformat(cut))==known and
          (i,sym,j) in [(635279,'IRAAU',0),(642279,'GIGGU',5)],'时点或跨主体')
    check(sorted((r[1],r[2],r[4]) for r in rows)==[('GIGGU','2024-08-29',False),
      ('IRAAU','2024-01-25',False),('IRAAU','2024-03-13',False),('IRAAU','2024-09-06',True)],'四个对照')
    return results
def compare(db,a,b):
    check(not db.execute(f'({a} except all {b}) union all ({b} except all {a}) limit 1').fetchall(),'双向逐键')
def audit(db):
    q=db.execute
    q("""create temp table axis as select p.id,d,monthly,asof_day,sym,lo,hi from panel p
      left join intervals i on p.id=i.id and p.asof_day>=i.lo and p.asof_day<i.hi""")
    q("""create temp table rev as select a.*,g.* exclude(sym,asof_day) from grid g join axis a using(sym,asof_day)""")
    keys0='id,d,monthly,asof_day,sym,lo,hi,window_start,page,line_no,issuer,event_type'
    compare(db,'select '+keys0+' from rev','select '+keys0+' from linked')
    simple=keys0.replace('d,monthly,asof_day', 'asof_day')
    compare(db,'select distinct '+simple+' from rev where hit','select '+simple+' from product')
    flags="""select distinct id,sym,lo,hi from rev where hit"""
    expected="""select id,d,monthly,asof_day,sym from axis where sym is null or sym like '____U'
        or (id,sym,lo,hi) in ("""+flags+""") or (id,sym,hi) in
        (select m.permaticker::int,contraticker,date from acts a join master m using(ticker) where action='spacunitseparation')"""
    compare(db,expected,'select id,d,monthly,asof_day,sym from risk')
    check(q("""select count(*),countif(exact_market_day),countif(eligible),countif(reason='INTERVAL_REVIEW'),
       countif(reason='NO_ID') from risk""").fetchall()==[(46397,60,0,15334,8)],'逐键复核')
    q("""create temp table urgent as with paired as (select sym,asof_day,
       countif(event_type in ('Name/Symbol Changes','Security Additions'))>0 simultaneous
       from grid group by 1,2)
       select l.id,l.d,l.monthly,l.asof_day,l.sym,l.event_type,l.issuer,l.window_start,l.page,l.line_no,
         l.id_change,l.any_hint,m.ticker,m.cik,m.hi last_price,s.simultaneous,
         cast(b.volume as decimal(30,6)) reported_volume,z.entry,z.enter_state,false eligible
         from linked l join master m on l.id=m.permaticker and m.price_role='stocks'
         join paired s on s.sym=l.sym and s.asof_day=l.asof_day
         left join bars b on b.ticker=m.ticker and b.date=l.asof_day
         left join labels z on z.id=l.id and z.d=l.d and l.monthly=z.monthly where l.urgent""")
    check(q("""select count(*),count(distinct(id,asof_day)),countif(eligible or entry is null or entry<=asof_day
        or reported_volume is null or reported_volume<0),count(distinct(id,asof_day)) filter(where not any_hint)
        from urgent""").fetchall()==[(23,21,0,14)],'端点')
    return [list(r) for r in q("""select event_type,simultaneous,count(*),count(distinct (id,asof_day)),
      countif(reported_volume=0),countif(enter_state=1),countif(enter_state=2),countif(enter_state=0)
      from urgent group by 1,2 order by 1,2""").fetchall()]
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins,pages,rows=sources(db);controls=check_sec(db);stats=audit(db)
        files=persist(db,Path(tmp),[('停牌删除与开盘','urgent','id,d,monthly,page,line_no')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,columns=['type','simultaneous','n','keys','zero_volume','absent','zero_entry','present'],
           pages=pages,exchange_rows=rows,controls=controls,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats,pages,rows)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
