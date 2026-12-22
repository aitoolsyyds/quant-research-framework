"""Check the ten recurring cross-boundary NATR candidates against SEC filings. Do not replace a price or index."""
from research_unit_windows import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,
    VERSION,TemporaryDirectory,persist,REPORT as PRIOR,PRIOR as CHAIN,POLICY as BASE,CAL,csv,gzip)
from research_venue import PACKAGE,lookup,ZipFile,RECEIPT
from research_span import STOCKS,MASTER
from window_exceptions import RAW
from review_amounts import clean
from datetime import date,datetime
import re
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
DEST=OUT/'拆分日期原件'
REPORT=DEST/'十个递推区间.json'
POLICY=dict(BASE,目标='验证旧试算有值、判断日已过股类区间且NATR输入仍受该区间提示的全部十个案例。核实实际允许分开交易、开始挂牌与价格来源分别代表什么。',
 范围='按上游用途去重键全取十个编号。仅此固定分组，其他产品、上市资格与非递推窗口另核。SEC限定原始申报。OSPRU使用前身申报，禁止沿用当前主体。',
 输入='发行人10-K及同类公告、SEC归档受理时间、历史代码、递推输入起日、交易日历与标准化行情原件映射。',
 判断规则='独立抽取年报的分开交易日期，查同名单位与普通股文本。公告只做交叉参照。按实际种子和交易日核算早于发行人披露起点的窗口，留存供应商原始事件时点。日期不同不证明金额错误。',
 输出='逐证券日期、申报位置、证券和事件日对照、观察位置和原始起算分组。区分首日早于发行人所述股类起点与后续仍缺身份两类。',
 业务边界='同时交易期间，单位和独立股不能按同一价格推定。年报事后解释不回填实时可知。第三方或发行人日期未核不能直接切换股类。原始行情与计算结果不改。',
 独立验收='从原HTML直接查句子、受理时刻、普通股与权证并行、代码曾用名及申报范围。按实际种子与日历独立重放。',
 完成条件='原十项依据及12783个观察无遗漏，保留不同主体及文本矛盾。仅形成审核依据。')
dates={'LACQU':'2017-12-28','BRPAU':'2017-12-01','STNLU':'2017-12-22','HYACU':'2017-11-17','GSHTU':'2017-03-06','OSPRU':'2017-08-15','CNACU':'2017-08-10','KBLMU':'2017-05-02','MIIIU':'2016-08-29','LEVYU':'2014-01-06'}
DOCS={
 "LACQU": [
  [
   "1716947/000114420417065338/tv482071_8k.htm",
   "bdf6b78bfe32eb87420029acec3398c88252e792bd033d970ae78cccb1899edb"
  ],
  [
   "1716947/000161577418001769/s109174_10k.htm",
   "58476b64ec913ccbcd8169d21a03e7e143d2816be30646863f10edb6251415c2"
  ]
 ],
 "BRPAU": [
  [
   "1719406/000165495418003022/brpa_10k.htm",
   "e81f1a595cb90f523b245a1091f52d584052912f9389687cd8006be479f5c94f"
  ]
 ],
 "STNLU": [
  [
   "1709768/000121390017013530/f8k122117_sentinelenergy.htm",
   "bae524c1e63e28110c42ea08063c31a1b3990ce9b5bd778e00698fb6c374c078"
  ],
  [
   "1709768/000121390018003466/f10k2017_sentinelenergy.htm",
   "0b0e31ab0220caab60de7fcdfad96ec732d9c0d4771ad39d3df405745341cc9b"
  ]
 ],
 "HYACU": [
  [
   "1707306/000121390018003754/f10k2017_haymakeracqcorp.htm",
   "a7197efcfd87ba0b5a55ab91420f4a046b5c3ce460dece0bb73fb0d4c2f155b9"
  ]
 ],
 "GSHTU": [
  [
   "1682745/000110465917014051/a17-7612_18k.htm",
   "a10fb3820b67582d4f009770ed45fe00ac420c8f2d25b937589255098763cbda"
  ],
  [
   "1682745/000155837017002263/gsht-20161231x10k.htm",
   "830f1e7ab0a37295db8e75161809127ebce358a26f5a314b523c33072cf53598"
  ]
 ],
 "OSPRU": [
  [
   "1703785/000121390018003075/f10k2017_ospreyenergy.htm",
   "aad8f31523862d476418a47ff0ddda554a92e3dbd395c67802be0b25082a6c01"
  ]
 ],
 "CNACU": [
  [
   "1651944/000114420417041720/v472755_8k.htm",
   "1a054bed6438dc0cef5da63bddbe6458ba3efd51afd133417a50ef03b05ad4b2"
  ],
  [
   "1651944/000114420418036605/tv496828_10k.htm",
   "dd0fbac5bb08fbb877567e33784da94e091a8f33e627144a53a3d448fba29f03"
  ]
 ],
 "KBLMU": [
  [
   "1690080/000121390018003632/f10k2017_kblmergercorp.htm",
   "7f7e7a16d32225c09b402638d3b265079f40629751102df08103d8a1212dc0b1"
  ]
 ],
 "MIIIU": [
  [
   "1652362/000114420416121049/v447567_8k.htm",
   "d32433964bb2e45f7cbb19aa1e45c1e16df73c4301e8fd5c4fce475883cd1b0a"
  ],
  [
   "1652362/000114420417017749/v462300_10k.htm",
   "ad5e3f8a4f09400e3ca463246a675388cc011bef8a10a0d69a2925e8d8497f95"
  ]
 ],
 "LEVYU": [
  [
   "1585583/000091476014000005/l93908_8k010614.htm",
   "b6c9e24a039ccd96138edec2c4fd580dd1b404dc9a7be7d1c55df84c085751d6"
  ],
  [
   "1585583/000114420414019351/v373070_10k.htm",
   "277397a98ab3d47929ef1600013b68e62dc1bf5e3c91070c5b900257d8847996"
  ]
 ]
}
TERMS={'LACQU':'common stock and warrants commenced public trading on','BRPAU':'common stock, rights and warrants commenced public trading on',
 'STNLU':'ordinary shares began trading on the NASDAQ Stock Market on','HYACU':'common stock and warrants commenced public trading on',
 'GSHTU':'the Common Stock and Warrants began trading on NASDAQ','OSPRU':'common stock and warrants commenced separate trading on',
 'CNACU':'rights and warrants underlying our units began trading separately','KBLMU':'common stock, rights and warrants commenced separate public trading on',
 'MIIIU':'common stock and warrants began trading on the NASDAQ Capital Market on','LEVYU':'common stock and warrants began separate trading on'}
def bind(db):
    pins={}
    def add(p,h):
        check(sha(p)==h,'输入变化 '+p.name);pins[str(p)]=h
    add(PRIOR,'d52a9e9d4d11d3440e1f260e34f12edf59117fbd7b05ffa67199295e496d7aed')
    add(CHAIN,read(PRIOR)['source'][str(CHAIN)])
    add(RECEIPT,'1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0')
    add(PACKAGE,read(RECEIPT)['digest'])
    add(STOCKS,'f5a30a16338de64b929a8ecfc358e31718eefc1d717df9988c28c1efee884a4f')
    for f in (CAL,MASTER):add(f,read(PRIOR)['source'][str(f)])
    for ref,k,t in [(PRIOR,'用途影响','impact'),(CHAIN,'迁移线索','chain')]:
        p=ref.parent/(k+'.parquet');add(p,read(ref)['files'][p.name]);db.read_parquet(str(p)).create_view(t)
    files=[]
    for p,h in read(STOCKS)['files'].items():
        if re.search(r'year=201[3-8]/',p):add(Path(p),h);files.append(p)
    db.read_parquet(files,hive_partitioning=False).create_view('bars')
    docs={};records=[]
    with ZipFile(PACKAGE) as z:
        for s,entries in DOCS.items():
            day=dates[s];token=date.fromisoformat(day).strftime('%B %-d, %Y')
            docs[s]=[]
            for rel,h in entries:
                p=RAW/rel;add(p,h)
                rec=p.with_suffix('.htm.json');m=read(rec)
                check(m['sha256']==h and m['bytes']==p.stat().st_size and m['url']=='https://www.sec.gov/Archives/edgar/data/'+rel,'申报件')
                add(rec,sha(rec))
                cik=rel.split('/')[0]
                r,=[x for x in lookup(z,int(cik)) if x[3]==rel]
                t=clean(p.read_text(errors='replace'))
                check(datetime.fromisoformat(r[4]).utcoffset() is not None and s in t and re.search(r'\b'+s[:-1]+r'\b',t),'标识')
                if r[1]=='10-K':
                    anchor=TERMS[s]
                    a=t.index(anchor)
                    b=min((x.start() for x in re.finditer(token,t)),key=lambda j:abs(j-a))
                    check(abs(a-b)<200 and r[0]>day,'交易起点')
                    if s=='LACQU':check('common equity did not trade during its fiscal year ended December 31, 2017' in t,'交易与挂牌')
                    if s=='GSHTU':check('“GSHT” and “GSHT,”' in t and '“GSHT” and “GSHTW,”' in t,'代码冲突')
                    records.append((s,day,cik.zfill(10),r[4],s=='OSPRU',s in ('LACQU','GSHTU')))
                else:
                    check(r[1]=='8-K','表别')
                    anchor='separately trade'
                    a=t.index(anchor)
                    b=min((x.start() for x in re.finditer(token,t)),key=lambda j:abs(j-a))
                    check(abs(a-b)<260,'公告')
                docs[s].append(dict(meta=list(r),anchor=anchor,offset=a,date_offset=b,url=m['url']))
    check(len(records)==10 and set(x[0] for x in records)==set(dates),'公司分母')
    q=db.execute
    q("""create temp table docs as select unnest(?) prior_sym,unnest(?) common_day,unnest(?) filing_cik,
        unnest(?) sec_received,unnest(?) predecessor,unnest(?) text_review""",[list(x) for x in zip(*records)])
    with gzip.open(CAL,'rt') as f:cal=[r['session_date'] for r in csv.DictReader(f)]
    q('create temp table cal as select unnest(?) dt',[cal])
    return pins,docs
def review(db):
    q=db.execute
    q("""create temp table origin as select c.id,c.ticker,c.cik,c.start_day,c.d vendor_day,c.new_sym,
       z.*,c.source_line,seeds.seed from chain c
       join docs z using(prior_sym) join
       (select distinct id,if(d<'2018-01-02','2014-01-02','2018-01-02') seed from impact
       where purpose='NATR14' and old_state='VALID' and not admission) seeds using(id) where c.status='DOCUMENTED' and c.id in
        (select id from impact where purpose='NATR14' and old_state='VALID' and not admission)""")
    check(q("""select count(*),count(distinct id),countif(common_day>=vendor_day),countif((cik<>filing_cik)<>predecessor),
       countif(dt is null),countif(prior_sym<>new_sym||'U') from origin left join cal on common_day=dt""").fetchall()
       ==[(10,10,0,0,0,0)],'日期和主体')
    q("""create temp table traces as select a.*,dt,b.volume,b.ticker is not null has_bar,dt<common_day earlier,
       dt>=seed from_seed,false eligible from origin a join cal on dt>=start_day and dt<vendor_day
       left join bars b on a.ticker=b.ticker and dt=b.date""")
    check(not q("""select 1 from traces group by id,dt having count(*)>1 or not bool_and(has_bar) limit 1""").fetchall(),'价格轴')
    q("""create temp table review as with x as (select id,countif(from_seed and earlier) early_prices,
        countif(from_seed) n0 from traces group by id)
       select i.id,i.d,i.asof_day,i.cutoff_utc,i.old_state,i.used_days,a.prior_sym,a.seed,
         a.vendor_day,a.common_day,a.predecessor,a.text_review,x.early_prices,x.n0,
         a.sec_received::timestamptz<=i.cutoff_utc::timestamptz report_received,false eligible
       from impact i join origin a using(id) join x using(id)
       where i.purpose='NATR14' and not admission and i.old_state='VALID'""")
    check(q("""select count(*),count(distinct(id,d)),countif(d<seed or asof_day<vendor_day
       or n0<>used_days or seed<>if(d<'2018-01-02','2014-01-02','2018-01-02')) from review""").fetchall()
       ==[(12783,12783,0)],'递推映射')
    return [list(r) for r in q("""select prior_sym,common_day,vendor_day,seed,n0,early_prices,count(*),countif(report_received)
       from review group by all order by 1""").fetchall()]
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins,docs=bind(db);stats=review(db)
        files=persist(db,Path(tmp),[('逐日时段','traces','id,dt'),('种子交集','review','id,d')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,columns=['sym','issuer','action','seed','days','early','n','sec_by_cutoff'],
           docs=docs,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
