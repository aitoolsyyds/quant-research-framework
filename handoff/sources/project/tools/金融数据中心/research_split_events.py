"""Group large matched bar differences by split events. Diagnostic only; future events never enter a model."""
from tempfile import TemporaryDirectory
from decimal import Decimal,localcontext
from collections import defaultdict,Counter
from bisect import bisect_right
import hashlib
from research_price_reference import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,RULE,PLAN,connect,
    save_new,K,MASTER,VERSION,YEARS,REPORT as PRICE,OUT as QUOTES,persist,POLICY as BASE,pin,RAW)
from research_quote_precision import REPORT as VERIFIED
from split_basis_check import verify_docs
SCRIPT=Path(__file__)
F=WORK/'行情参照/拆股口径-fdb23453298ff4a9'
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
DEST=OUT/'事后拆股归因'
REPORT=DEST/'事件与差异日.json'
POLICY=dict(BASE,目标='从原始日期而非重复窗口定位拆股口径变化。保留跨快照、历史代码、原始收盘和日量疑点。',
 范围='全13438个拆股事件和2014–2025年所有同代码同日开高低收任一超过1%的股票记录。并列上市状态、跨产品、无相邻行情不猜补。',
 业务边界='事后口径诊断。不能据未来事件改过去的数值、交易资格或特征。沿用旧2%事件筛查，只在本轮相邻来源比例以1%阈值唯一支持时归入倍率线索。',
 输入='冻结动作原表、股票分区、三个发行人的SEC原件、Kibot原始拆股日线、未调与拆股口径及逐行核对。',
 判断规则='对每次拆股，两家拆股序列的相对倍率变化分别与1和公告因子比对。只有原有事件复核、严格区分倍率与无变化、原价相对稳定同时成立才沿链累积。晚于Kibot实际下载日期者独立。所有不明步骤中断解释。',
 核验依据='用SEC对照日、相邻行情和原始精度重建；逐日比较四价而非仅复用收盘差异。无差异、未知和冲突各自统计。',
 输出='每个事件的状态和累计比例、差异行、影响字段、历史身份和成交量标记。原始数据和正式用途均不变。',
 独立验收='重算三例原件及事件边界，在同代码不代表同主体的前提下逐年复核来源。对大差异日用原始行与十进制乘积独立重放。',
 失败恢复='不完整结果保留在隔离目录；重跑核实上游及已完成的事件和逐年回执。')
def inputs():
    refs,paths=pin()
    add={F/'拆股基准核对.json':'035300fdac3383d35f43b92d4a0d1c2f178a69dd2d7ee8ab4af01690a21f59f7',
         F/'规则与范围.json':'f4abdd8c13f956cd1d000a1ef5fe01d48da6a1c88d442b3830d4bcecf079a51c',
         F/'stocks.json':'e34077c430cad434dcd4d6de46ebc3d085691477a5daa6baa19ff54eb1d8ae38',
         PRICE:'3007469656676d1cb265cf2cea49d37665d84bd469e1266e0fc5d84fe480bd36',
         VERIFIED:'6ab688944e149d335d2ec2eecb6cdabf6c561869031202490756291e35c11307'}
    cfg=read(F/'规则与范围.json')
    check(verify_docs()==cfg['controls'] and cfg['plan']==sha(PLAN) and cfg['version']==RULE and cfg['snapshot']==V,'控制原件')
    for y in YEARS:
        f=QUOTES/y/'摘要.json';add[f]=read(PRICE)['parts'][y]
        add[f.parent/'四价证据.parquet']=read(f)['files']['四价证据.parquet']
    for mode in ['raw','full']:
        path=K/(mode+'.json');add[path]=read(K/'核对索引.json')['receipts'][mode]
        add[K/(mode+'.parquet')]=read(path)['sha256']
    refs.update({str(p):h for p,h in add.items()});refs.update(cfg['files']['actions'])
    check(all(sha(Path(k))==v for k,v in refs.items()),'绑定变化')
    return refs,paths
def near(x,y):
    return abs(x-y)*100<=y
def step(r,download):
    if r['primary_state']!='SPLIT_STEP':return 'MISSING_PRIMARY_STEP'
    if not download:return 'NO_REFERENCE'
    if r['date']>download:return 'AFTER_DOWNLOAD'
    if r['reference_state'] not in ('SPLIT_STEP','NO_RELATIVE_STEP'):return 'UNSETTLED'
    a,b,c,d,u,v,w,x,f=[Decimal(r[k]) for k in ('prior_split','split_px','prev_adjusted','event_adjusted',
        'prior_nominal','nominal','prev_raw','event_raw','factor')]
    if not near(u*x,v*w):return 'RAW_SHIFT'
    same=near(a*d,b*c);changed=near(a*d,b*c*f)
    if same and not changed and r['reference_state']=='SPLIT_STEP':return 'SAME_STEP'
    if changed and not same and r['reference_state']=='NO_RELATIVE_STEP':return 'DIFFERENT_STEP'
    return 'UNSETTLED'
def chains(db,src):
    cfg=read(F/'规则与范围.json')
    db.read_parquet(list(cfg['files']['actions']),hive_partitioning=False).create_view('actions')
    raw=db.execute("select ticker,date,value from actions where action='split'").fetchall()
    events=read(F/'stocks.json')['rows']
    check(len(raw)==len(events)==13438 and sorted(raw)==sorted((r['ticker'],r['date'],r['factor']) for r in events),'事件总数')
    rows=defaultdict(list);periods={};stats=Counter();controls={}
    for r in events:rows[r['ticker']].append(r)
    for ticker,seq in rows.items():
        download=src.get(ticker,{}).get('downloaded_at_utc','')[:10]
        steps=[];scale=Decimal(1);outside=0;basis=0;unknown=0
        for r in sorted(seq,key=lambda x:x['date'],reverse=True):
            kind=step(r,download);stats[kind]+=1
            if kind in ('DIFFERENT_STEP','AFTER_DOWNLOAD'):
                scale*=Decimal(r['factor']);outside+=int(kind=='AFTER_DOWNLOAD');basis+=int(kind=='DIFFERENT_STEP')
            elif kind!='SAME_STEP':unknown+=1
            if ticker in cfg['controls'] and r['date']==cfg['controls'][ticker]['day']:controls[ticker]=kind
            steps.append([r['date'],kind,r['factor'],str(scale),basis,outside,unknown,download])
        steps.reverse();periods[ticker]=([s[0] for s in steps],steps)
    check(controls=={'AAPL':'SAME_STEP','TSCO':'DIFFERENT_STEP','LRCX':'DIFFERENT_STEP'},'原件对照')
    return periods,dict(stats),controls
def prepare(db,paths):
    for n,p in [('bars',[str(QUOTES/y/'四价证据.parquet') for y in YEARS]),('main',[paths[y][0] for y in YEARS]),
                ('master',str(MASTER))]:
        db.read_parquet(p,hive_partitioning=False).create_view(n)
    db.execute("""create temp table investigate as select e.id,e.d,e.ordinal,e.same_bits,e.large_bits,e.primary_zero,
        e.raw_state,e.full_state,e.identity_hint,m.ticker,s.open,s.high,s.low,s.close,s.closeunadj
        from bars e join master m on m.permaticker::int=e.id and m.price_role='stocks'
        join main s on s.ticker=m.ticker and s.date=e.d where e.large_bits>0""")
    check(db.execute("""select count(*),count(distinct (id,d)),countif(large_bits&14>0),countif(large_bits&8>0) from investigate""").fetchall()
          ==[(952657,952657,936545,924070)],'原始大差异')
def diagnose(db,src,periods,target):
    cursor=db.execute('select ticker,d,id,ordinal,open,high,low,close,large_bits from investigate order by ticker,d')
    last=None
    with target.open('x') as out:
        while batch:=cursor.fetchmany(20000):
            for t,d,i,n,o,h,l,c,flags in batch:
                if last!=t:
                    last=t;data=(RAW/(t+'.csv')).read_bytes()
                    check(hashlib.sha256(data).hexdigest()==src[t]['sha256'],'原价变化')
                    records=data.splitlines();days,items=periods.get(t,([],[]))
                mm,dd,yy=records[n-1].split(b',')[0].decode().split('/')
                check(yy+'-'+mm.zfill(2)+'-'+dd.zfill(2)==d,'日期错位')
                j=bisect_right(days,d)
                if j==len(items):start='';mode='NO_LATER_EVENT';scale=Decimal(1)
                else:
                    start,_,_,multiple,basis,late,unknown,_=items[j]
                    scale=Decimal(multiple)
                    mode=('INCOMPLETE_CHAIN' if unknown else 'BOTH' if basis and late else 'DOWNLOAD_GAP' if late
                          else 'SPLIT_BASIS' if basis else 'MATCHING_STEPS')
                old=res=0
                for bit,p,k in zip((1,2,4,8),map(Decimal,(o,h,l,c)),map(Decimal,records[n-1].decode().split(',')[1:5])):
                    if not near(p,k):old+=bit
                    if not near(p*scale,k):res+=bit
                check(old==flags,'阈值')
                valid=mode in ('BOTH','DOWNLOAD_GAP','SPLIT_BASIS')
                out.write(f'{i},{d},{start},{mode},{res if valid else ""}\n')
            guard(target,4<<30)
    db.execute("""create temp table daily as select a.id,a.d,a.ticker,t.next_event,t.basis,t.residual,
        a.large_bits,a.same_bits,a.primary_zero,a.raw_state,a.full_state,a.identity_hint,false eligible
        from investigate a join read_csv(?,header=false,columns={'id':'int','d':'varchar',
          'next_event':'varchar','basis':'varchar','residual':'utinyint'}) t using(id,d)""",[str(target)])
    target.unlink()
    check(db.execute("""select count(*),count(distinct(id,d)),countif(next_event<=d),countif(eligible)
        from daily""").fetchall()==[(952657,952657,0,0)],'日期范围')
def run():
    guard(OUT,6<<30);OUT.mkdir(parents=True,exist_ok=True)
    refs,paths=inputs()
    src=read(K/'规则与范围.json')['sources']['split']
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp,localcontext() as ctx:
        ctx.prec=160
        periods,stats,controls=chains(db,src)
        seq=[[t,*r] for t,(_,events) in periods.items() for r in events]
        db.execute("""create temp table steps as select unnest(?) ticker,unnest(?) event_day,unnest(?) step,
           unnest(?) factor,unnest(?) scale_text,unnest(?) different,unnest(?) late,unnest(?) unresolved,unnest(?) download""",
           [list(x) for x in zip(*seq)])
        prepare(db,paths);diagnose(db,src,periods,Path(tmp)/'lines.csv')
        summary=[list(r) for r in db.execute("""select basis,count(*),count(distinct id),countif(large_bits&14>0),
         countif(large_bits&14>0 and residual&14=0),countif(large_bits&8>0 and residual&8=0),countif(residual=0),
         countif(residual=0 and identity_hint='HISTORY_DIFFERS'),countif(residual=0 and primary_zero)
         from daily group by 1 order by 1""").fetchall()]
        files=persist(db,Path(tmp),[('事件序列','steps','ticker,event_day'),('日线诊断','daily','id,d')])
        doc=dict(snapshot=V,version=RULE,manual=VERSION,program=sha(SCRIPT),plan=sha(PLAN),source=refs,policy=POLICY,
            files=files,events=stats,controls=controls,columns=['basis','observations','ids','hlc_large','hlc_fits','close_fits','ohlc_fits','alias','zero'],
            summary=summary,applied=0,eligible=False)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'读回')
        print(REPORT,sha(REPORT),stats,summary)
if __name__=='__main__':
    with external_output_lock(M/'首批拆股诊断.lock'):run()
