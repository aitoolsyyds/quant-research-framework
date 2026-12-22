"""Independent checks of cover classification, event precision and competing same-day instruments."""
from html.parser import HTMLParser
from fractions import Fraction as F
from datetime import datetime
import csv
from research_class_evidence import PINS,RAW,ARCHIVE,EVENTS,SCOPE,REPORT as REVIEW
from research_class_covers import RECEIPT,PACKAGE,lookup,ZipFile
from kibot_reference import BRANCH,LEDGER,inventory
from review_amounts import clean
from research_class_prices import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,
    VERSION,TemporaryDirectory,persist,REPORT as PRICES,WINDOW,STOCKS,MASTER,O,POLICY as BASE)
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
DEST=OUT/'交叉复核'
REPORT=DEST/'股类与公司行动复读.json'
POLICY=dict(BASE,目标='独立复核申报封面、两版价格差与分开交易边界，明确受影响的实际试算输入。',
 输入='已归档原件、Kibot原始逐日数据、旧试算和新版股票、三份8-K、SEC受理索引和事件回执。',
 判断规则='用独立HTML解析器重读股类，分数运算检查价格变化。候选时点仅为披露线索。比较收盘及量与两个不同交易代码，缺对手不推断。',
 输出='逐位置差异原因，独立股类对照，边界冲突及使用该位置的范围。与未知证据分开。',
 业务边界='同日两种产品实际均有报价才记双侧。当日量价冲突限于普通股用途，不修原件、不据其他日期写入、不得提前读取后续披露。',
 独立验收='全部有明确封面结论的案例核验。按原始小数重做拆股分红边界。批量对照已归档原行、真实异常与反例。',
 完成条件='差异与旧状态逐条对账，三份材料与独立来源可复读，未得到的证据保留。')
CASES={
 'QUMS':('2025-10-02','2025-09-30','on or about September 30, 2025','2070900/000182912625007682/quantumsphereacq_8k.htm','99a38082490d2f13d360ae4963c9d70d25a8604bec0605162f66fece718f7acc'),
 'ORIQ':('2025-09-09','2025-09-09','comprising the units has commenced','2044523/000164117225026935/form8-k.htm','450eefe57ee9399ba0226484e639052fe71c4298b36b9151914898f2eb8ad627'),
 'HVMC':('2025-10-03','2025-10-02','on or about October 2, 2025','2070602/000118518525001310/hvmc8k092925.htm','cce4c323fa7976c205a20dc03c7de3ce723b863c60aa763110eebb7b34246cd6')}
class Table(HTMLParser):
    def __init__(self):
        super().__init__();self.cells=None;self.cell=None;self.rows=[]
    def handle_starttag(self,t,attrs):
        if t=='tr':self.cells=[]
        if t in ('td','th'):self.cell=[]
    def handle_data(self,x):
        if self.cell is not None:self.cell.append(x)
    def handle_endtag(self,t):
        if t in ('td','th') and self.cells is not None and self.cell is not None:
            v=' '.join(' '.join(self.cell).replace(chr(8203),'').split())
            if v:self.cells.append(v)
            self.cell=None
        if t=='tr' and self.cells:
            self.rows.append(self.cells);self.cells=None
def repeat(db,pins):
    q=db.execute
    classes=0
    for sym,path,kind in q('select sym,document,class_hint from proof where row_no is not null').fetchall():
        p=Table();p.feed((RAW/path).read_text(errors='replace'));p.close()
        title,=[r[0].lower() for r in p.rows if len(r)==3 and r[1]==sym and 'nasdaq' in r[2].lower()]
        check({'UNIT':title.split(',')[0].split()[0] in ('unit','units'),
          'ADS':'depositary share' in title,'EQUITY_UNIT':'equity units' in title}[kind],'类别 '+sym)
        classes+=1
    check(classes==95,'封面数')
    # Compare intervals before rounding, independently from the SQL inequality.
    for kind,a,b,x,y,v,w,amt,ex,oldp,newp in q("""select explanation,px,current_px,old_raw,new_raw,old_vol,new_vol,
           amount,ex_price,old_adj,new_adj from diff where delta='CHANGED'""").fetchall():
        if kind=='SPLIT_SCALE':check(F(x)==F(y) and F(str(b))*F(amt)==F(str(a)),'拆股')
        elif kind=='CASH_ROUNDING':
            scale=F(ex)/(F(ex)+F(amt));e=F(1,2000)
            check(F(x)==F(y) and max((F(oldp)-e)*scale,F(newp)-e)<=min((F(oldp)+e)*scale,F(newp)+e),'分红')
        else:check(kind=='ZERO_TO_PRINT' and F(x)!=F(y) and F(v)==0<F(w),'量价')
    q("""create temp table classified as select id,d,purpose,old_state,
          countif(explanation='BOTH_MISSING') missing,countif(explanation='ADDED') added,
          countif(delta='CHANGED') changes,min(explanation) filter(where delta='CHANGED') cause,
          count(distinct explanation) filter(where delta='CHANGED') types,false eligible
          from diff group by all""")
    check(q("""select count(*),sum(changes),sum(added),countif(types>1),countif(types=0 and added=0)
        from classified""").fetchall()==[(143,559,211,0,0)],'所有差异')
    stats=[list(x) for x in q("""select old_state='VALID',coalesce(cause,'ADDED'),count(*) from classified group by 1,2 order by 1,2""").fetchall()]
    return dict(covers=classes,deltas=stats)
def dual(db,pins):
    q=db.execute
    inv=inventory()['raw'];data=[];filings=[]
    check(sha(LEDGER)==read(REVIEW)['source'][str(LEDGER.resolve())],'源')
    pins[str(LEDGER.resolve())]=sha(LEDGER)
    pins[str(PACKAGE)]=read(SCOPE)['source'][str(PACKAGE)]
    check(sha(PACKAGE)==pins[str(PACKAGE)],'索引')
    with ZipFile(PACKAGE) as z:
        for sym,(dt,day,phrase,path,h) in CASES.items():
            file=RAW/path;pins[str(file)]=h
            check(sha(file)==h and phrase in clean(file.read_text(errors='replace')),'原句')
            cik=int(path.split('/')[0])
            r,=[i for i in lookup(z,cik) if i[3]==path and i[1]=='8-K' and '8.01' in i[2]]
            filings.append((sym,day,dt,cik,path,r[4]))
            for k in (sym,sym+'U'):
                p=(BRANCH/'raw/kibot/raw'/(k+'.csv')).resolve()
                pins[str(p)]=inv[k]['sha256'];check(sha(p)==pins[str(p)],'独立行情')
                with p.open() as f:
                    for j,(d,op,hi,lo,c,v) in enumerate(csv.reader(f),1):
                        if F(v)<=0 or not (0<F(lo)<=min(F(op),F(c))<=max(F(op),F(c))<=F(hi)):continue
                        data.append((k,datetime.strptime(d,'%m/%d/%Y').date().isoformat(),j,c,v))
    q('create temp table k0 as select unnest(?) ticker,unnest(?) dt,unnest(?) line,unnest(?) px,unnest(?) vol',[list(s) for s in zip(*data)])
    q('create temp table decisions as select unnest(?) ticker,unnest(?) refday,unnest(?) change_day,unnest(?) cik,unnest(?) rel,unnest(?) stamp',[list(s) for s in zip(*filings)])
    paths=[k for k in read(STOCKS)['files'] if '/year=2025/' in k]
    for k in paths:pins[k]=read(PRICES)['source'][k]
    pins[str(MASTER)]=read(PRICES)['source'][str(MASTER)]
    db.read_parquet(paths,hive_partitioning=False).create_view('curr')
    db.read_parquet(str(MASTER)).create_view('m')
    q("""create temp table boundary as with dates as (
       select distinct ticker,dt from pts where ticker in (select ticker from decisions) and purpose='ROC10'
       union select ticker,refday from decisions union select ticker,change_day from decisions),
     both0 as (select a.*,m.permaticker::int id,d.dt,x.closeunadj px,x.volume vol,s.px share_px,s.vol share_vol,s.line share_line,
          u.px unit_px,u.vol unit_vol,u.line unit_line,
          s.px::decimal(24,10)=x.closeunadj::decimal(24,10) and s.vol::bigint=x.volume::bigint share_match,
          u.px::decimal(24,10)=x.closeunadj::decimal(24,10) and u.vol::bigint=x.volume::bigint unit_match
        from decisions a join dates d using(ticker) join m on m.ticker=a.ticker and m.cik::bigint=a.cik
        left join curr x on x.ticker=a.ticker and x.date=d.dt
        left join k0 s on s.ticker=a.ticker and s.dt=d.dt left join k0 u on u.ticker=a.ticker||'U' and u.dt=d.dt)
       select *,case when unit_match and share_line is not null and not share_match and unit_px::decimal(24,10)<>share_px::decimal(24,10)
           then 'DUAL_UNIT' when share_match then 'SHARE_MATCH' when unit_match then 'UNIT_MATCH'
           when unit_line is not null and unit_px::decimal(24,10)=px::decimal(24,10) then 'UNIT_PRICE_ONLY'
           else 'REVIEW' end finding,false eligible from both0""")
    check(q("""select count(*),countif(b.finding='SHARE_MATCH' and b.change_day=b.dt and b.px=r.new_raw and b.vol=r.new_vol)
        from diff r left join boundary b using(id,dt) where r.explanation='ZERO_TO_PRINT'""").fetchall()==[(3,3)],'新实报')
    q("""create temp table restricted as select p.id,p.d,p.dt,p.flag,p.purpose,p.pos,p.px,p.current_px,p.old_state,
        p.cutoff_utc,b.ticker,b.stamp,b.rel,b.share_line,b.unit_line,b.finding,'E' candidate,false eligible
        from pts p join boundary b using(id,dt) where b.finding='DUAL_UNIT'""")
    check(q('select count(*),count(distinct(id,d,purpose)) from restricted').fetchall()==[(2,2)],'边界')
    return [list(r) for r in q('select ticker,dt,finding from boundary where dt=refday or dt=change_day order by 1,2').fetchall()]
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins={str(p):h for p,h in PINS.items()};pins[str(REVIEW)]='e71664aebdf56fa904c96b33ef545df52583a3e3d4c1c117aab00149519af1a1'
        check(all(sha(Path(k))==h for k,h in pins.items()),'报告')
        pins.update(read(ARCHIVE)['source'])
        for doc,t,k in [(REVIEW,'proof','原件证据'),(EVENTS,'diff','事件与报价'),(PRICES,'pts','价格端点')]:
            path=doc.parent/(k+'.parquet');pins[str(path)]=read(doc)['files'][path.name]
            db.read_parquet(str(path)).create_view(t)
        check(all(sha(Path(k))==h for k,h in pins.items()),'来源')
        stats=repeat(db,pins);stats['boundaries']=dual(db,pins)
        check(all(sha(Path(k))==h for k,h in pins.items()),'原件')
        files=persist(db,Path(tmp),[('差异原因','classified','id,d,purpose'),('双侧行情','boundary','id,dt'),('双侧冲突','restricted','id,d,purpose,flag')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
