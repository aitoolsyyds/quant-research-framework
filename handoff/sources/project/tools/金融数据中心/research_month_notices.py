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
from research_unknown_axis import REPORT as UN,CAL,CHECK,FOUND,csv,gzip,sources
from research_unit_quotes import REPORT as QQ
from research_unit_zip import REPORT as RAW
from sec_class_ledger import ROOT,lookup
from sec_class_prices import SRC
from event_tape import ROOT as CNMS,URL
from datetime import timedelta
DEST=OUT/'组合单位提前交易月末'
REPORT=DEST/'原发行人公告及观察回溯.json'
POLICY=dict(BASE,目标='定位十个月末的同期证券、拆分公告、报送、旧未知原因及直接输入缺口。',
 范围='全部305项原件待查及其中十个有月末的历史编号，逐项区分公告拟定日期、实际报送、供应商切换和旧观察时钟。',
 输入='SEC 原件、发行人CIK及受理时间、FINRA原行、旧原资格矩阵和528份候选键，已核实两版原行情。',
 判断规则='公告原文同时找到交易所、普通股、单独代码和组合单位。同一代码有当日报送才记正量，前置公告需当日截止前已受理。后置申报另列，禁止倒灌。证券及单位报价不互相替代。',
 核验依据='各自8-K、MCAC的后置PRER14A和决策时钟，CNMS同日报送及原版本报价。当前CIK与原发行人不等时禁止直接用当前主体替代。',
 容差='公告起始、受理、成交和历史决策日均单独核对，以美国交易日历收盘后一秒为原模型截止。报送核对原件行和十进制原值。',
 业务边界='报送为事后交叉证据。未证明真正到达、交易连续性、合资格类别及价格口径之前仅供调查，禁止送入训练或发布。',
 输出='同期发行人、历史拆分起始证据、原交易日、逐项缺口和月末对照。保留原资格不变。',
 独立验收='逐项从日历、原始监管日报、申报号及528批次核对完整键，前后置证据、主体不等、报价类别和缺行分开统计。')
FILES={"GLAC":"1735041/000161577418007661/s111926_8k.htm","GRSH":"1720821/000110465918064170/a18-37219_18k.htm","CTAC":"1743725/000121390018014666/f8k102518_chasergtechnology.htm","MNCL":"1754170/000114420419010397/tv514755_8k.htm","DDMX":"1748252/000114420418054770/tv505161_8k.htm","CGRO":"1799611/000121390020015154/ea123128-8k_collectivegrowth.htm","ARYB":"1805387/000114036120016538/nc10013644x1_8k.htm","MCAC":"1803914/000110465920137515/tm2034213-3_prer14a.htm","QETA":"1978528/000182912623007706/quettaacqcorp_8k.htm","BLZR":"2075310/000121390025103296/ea0262910-8k_trail.htm"}
def init(db):
    pins={};q=db.execute
    sources(db,pins,[(UN,'8a293358f59358b17c96c456cd9922ae8ab9872c4b4e9ac95d4c4e12a2f02550',[('原缺口','g')]),
      (FOUND,'7c81623a7234d12c1c812ab12d43a3d8913a0a9ef1ccb23a723452710d5b1d43',[('全部边界','b')]),
      (RAW,'4b35b353b2e95b3d04c7840c89d3b9149ba19d291d0a9d8a2ee0f0008fafa35e',[('回放核对','px')])])
    def pin(p,h):
        pins[str(p)]=sha(p);check(pins[str(p)]==h,p.name);return p
    pin(RECEIPT,'1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0')
    pin(PACKAGE,read(RECEIPT)['digest'])
    pin(CAL,'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14')
    with gzip.open(CAL,'rt') as f:clocks={v['session_date']:(datetime.fromisoformat(v['close'])+timedelta(seconds=1)).isoformat() for v in csv.DictReader(f)}
    q("create temp table clock0 as select unnest(?) dt,unnest(?) cutoff",[list(clocks),list(clocks.values())])
    binding=pin(SRC/'范围.json','23f7bb4b5bcc3e7241d5cfa5ed86ce084caf4ffc1c99bb282f17897da5dbbf8e')
    total=0
    for lane in ['month56','fiscal','price188','price77']:
        files=[x['scope'] for x in read(binding)['files'].values() if x['lane']==lane]
        paths=[str(pin(Path(x['path']),x['sha256'])) for x in files]
        check(len(set(paths))==len(paths)==132,'批次')
        db.read_parquet(paths,hive_partitioning=False).create_view(lane)
        n,=q('select count(*) from '+lane).fetchall()[0]
        check(n==sum(x['rows'] for x in files),'键数')
        total+=n
        check(q(f"""select count(*) from {lane} p join g on p.security_id='SHARADAR:'||g.id and p.observation_date=g.d
            where g.monthly=?""",[lane in ('month56','fiscal')]).fetchall()==[(0,)],'意外入池')
    check(total==2*7612689,'旧键')
    q("""create temp table proof(id int,sym0 varchar,issuer0 varchar,document0 varchar,form0 varchar,submitted varchar,accepted varchar,
         stated varchar,approx boolean,offset0 int,context0 varchar)""")
    with ZipFile(PACKAGE) as z:
        for i,s,unit in q('select id,share0,unit0 from g where monthly order by id').fetchall():
            r=FILES[s];c=r.split('/')[0]
            filed,k,_,rel,t=next(x for x in lookup(z,int(c)) if x[3]==r)
            p=ROOT/rel;meta=p.with_suffix('.htm.json')
            pin(meta,sha(meta));pin(p,read(meta)['sha256'])
            check(read(meta)['url']=='https://www.sec.gov/Archives/edgar/data/'+r and k==('PRER14A' if s=='MCAC' else '8-K'),'SEC')
            text=clean(p.read_text());term='commenced separate trading' if s=='MCAC' else 'separately trade'
            j=text.lower().index(term);excerpt=text[j-480:j+910]
            check(all(re.search(pt,excerpt,re.I) for pt in (r'\b'+s+r'\b',r'\b'+unit+r'\b','Nasdaq',r'common stock|ordinary share',r'symbols? .{0,45}?\b'+s+r'\b')),'证券原名 '+s)
            matches=re.findall(r'(commencing on (?:or about )?|commenced separate trading from the MCAC Units on )([A-Z][a-z]+ \d{1,2}, \d{4})',excerpt,re.I)
            (word,d),=matches;start=datetime.strptime(d,'%B %d, %Y').date().isoformat()
            q('insert into proof values (?,?,?,?,?,?,?,?,?,?,?)',[i,s,c.zfill(10),r,k,filed,t,start,'about' in word,j,excerpt])
    parent=read(FOUND)['source']
    for d,s,u,j,k,x,y in q("""select distinct b.dt,b.share0,b.unit0,b.a_line,b.b_line,b.amt,b.unit_amt
       from g join b on b.id=g.id and b.dt=g.asof_day join proof e on e.id=g.id""").fetchall():
        p=CNMS/('CNMSshvol'+d.replace('-','')+'.txt');m=p.with_suffix('.json')
        pin(p,parent[str(p)]);pin(m,parent[str(m)])
        check(read(m)['url']==URL+p.name,'报送源')
        data=p.read_text().splitlines()
        for code,n,v in ((s,j,x),(u,k,y)):
            if n:
                row=data[n-1].split('|')
                check(row[:2]==[d.replace('-',''),code] and row[4]==v and Decimal(v)>0,'报送原始行')
            else:check(not any(row.split('|')[1]==code for row in data[1:-1]),'无报送')
    return pins
def assess(db):
    q=db.execute;facts=lambda s:[list(r) for r in q(s).fetchall()]
    q("""create temp table ledger as select g.*,e.issuer0,e.issuer0<>g.cik different_issuer,e.document0,e.form0,e.stated,e.approx,e.accepted,c.cutoff,
       e.accepted::timestamptz<c.cutoff::timestamptz before_cut,e.stated<=g.asof_day on_or_after,
       b.a_line,b.b_line,b.amt,b.unit_amt,b.has_share,b.has_unit,b.other_ids,b.start0,
       p.kb_close,p.unit_close,p.rawclose,p.vol,p.new_line,p.old_line,p.at_share,p.at_unit,
       case when e.id is null then 'OTHER_CASE'
            when e.stated>g.asof_day then 'BEFORE_NOTICE_DATE'
            when not b.has_share or b.other_ids>0 then 'UNCLEAR_REPORT'
            when e.accepted::timestamptz>=c.cutoff::timestamptz then 'POST_EVIDENCE'
            when e.issuer0<>g.cik then 'HISTORIC_ISSUER'
            else 'PRIOR_NOTICE_AND_REPORT' end finding,
       case when p.at_unit and not p.at_share then 'UNIT_CLOSE_ONLY'
         when p.at_share and not p.at_unit then 'SHARE_CLOSE_ONLY' else 'UNRESOLVED' end price_hint,
       false arrival_proven,false applied
       from g join b on g.id=b.id and g.asof_day=b.dt and g.share0=b.share0
       join clock0 c on c.dt=g.asof_day left join proof e on e.id=g.id and g.share0=e.sym0
       left join px p on g.id=p.id and p.dt=g.asof_day""")
    check(facts("""select count(*),count(distinct(id,d,monthly)),countif(monthly),countif(monthly and has_share),countif(eligible or applied)
        from ledger""")==[[305,305,10,10,0]],'分母')
    return dict(months=facts("""select share0,asof_day,stated,start0,before_cut,has_unit,different_issuer,price_hint from ledger where monthly order by asof_day,id"""),
      support=facts("""select finding,count(*),countif(monthly),countif(has_unit) from ledger group by all order by 1"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('原发公告','proof','id'),('缺口交叉','ledger','id,d,monthly')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
