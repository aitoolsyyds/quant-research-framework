"""Independent stock coverage over the complete MVP warm-up and observation grid. No trading inference."""
from pathlib import Path
from bisect import bisect_left,bisect_right
from collections import Counter
import csv,gzip
from center import M,O,V,check,guard,read,sha,external_output_lock
from governance import WORK,RULE,PLAN,SNAP
from evidence import save_new
from normalize import connect
from security_timeline import FILES
from key_clock_alignment import REPORT as CLOCK,OUT as GRID,CAL
from window_zip_check import SOURCE,FINAL,REPORT as PRICE,RAW,unpack
from incremental_inputs import MANUAL,VERSION,SRC,FINAL_REPORT,OUT as DELTA,POLICY as BASE
from incremental_fiscal import RESULT as FISCAL
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
REPORT=OUT/'主档与交易日覆盖.json'
STOCKS=O/'02_标准化数据/stocks'/V/'manifest.json'
MASTER=FILES/'master.parquet'
POLICY=dict(BASE,目标='从本版全部证券出发，查旧研究名册以外的证券，核清预热缺档与供应商首末日期内缺行。',
 范围='两版股票角色的并集。2014首个交易日至2025年末的全部交易日，含2015年前预热。截止判定日另查。',
 输入='原始股票主档、股票行情年度分区、日历、独立原包日期位图、上市及纳入来源事件。',
 输出='每证券在轴内的真实行数和日期边界、原标识、主档差异及新增历史覆盖。日期越界、重复或内部缺日不得按首末连续处理。',
 判断规则='用原始主档截取交易日，与实有日期精确比较。非空且所有键在日历和首末日内、无重复且实有数量等于期望时才证明提供方区间内无漏日。',
 业务边界='listed和initiated均为供应商线索。首末报价不是法律上市或退市证明。零成交和停牌仍须区分。不把旧研究范围当真实全市场分母。',
 独立验收='主档原包对历史身份表，标准化逐日行对原始ZIP重建位图。新增证券逐个回查。变更范围不写回旧矩阵和历史试算。',
 失败恢复='原件、日历或程序变化另版处理。任何日期内部缺行暂停本版连续区间压缩并按原键排查。')
PINS={STOCKS:'f5a30a16338de64b929a8ecfc358e31718eefc1d717df9988c28c1efee884a4f',
 FILES/'区间.json':'7dce17909be5b07293b6ab1766b9ba027c1f7146ddb389e99cc800a9665f7bde',
 SOURCE/'范围.json':'bd8d0df75920f0523acb30ac94f1b909e210c9b0605a032f802609c11f838b9b',
 SRC/'范围.json':'23f7bb4b5bcc3e7241d5cfa5ed86ce084caf4ffc1c99bb282f17897da5dbbf8e',
 RAW/'范围.json':'7bb3aa007eea35d77314b08c1787aef835700dcf3a76525f08c181634a508ab9',
 PRICE:'dc05d932946cd898497fbceb428e9721ec1dc16e4e3881cb81e826755f6e26d8',
 CLOCK:'5ed34e8b29a163b0b4289a82ba16ce0d0233725020d09a965754bd3df4efe7cb',
 CAL:'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14',
 FINAL_REPORT:'f67068149df908476891c808e7da394eaaa57df2aa5307a3d23d294b83906a44',
 FISCAL:'b6fc0c0dff976316c33e3375f39e2fa3f9afbd597e10366644717b6195340e17',
 MANUAL:VERSION,M/MANUAL.name:VERSION}
def config():
    check(all(sha(f)==h for f,h in PINS.items()),'输入版本')
    cfg=read(SOURCE/'范围.json')
    check(cfg['plan']==sha(PLAN) and cfg['version']==RULE and cfg['snapshot']==V and
          read(CLOCK)['binding']==sha(GRID/'依据.json'),'计划与旧矩阵')
    with gzip.open(CAL,'rt') as f:
        sessions=[x['session_date'] for x in csv.DictReader(f) if '2014'<=x['session_date'][:4]<='2026']
    ds=cfg['days']
    check(ds==sessions[:3018] and ds==sorted(set(ds)) and sessions[3018]=='2026-01-02','日历')
    return cfg,ds
def run():
    guard(OUT,5<<30);cfg,ds=config()
    source={str(f):h for f,h in PINS.items()}
    for p,h in [(MASTER,read(FILES/'区间.json')['files'][MASTER.name]),(FINAL/'数值位置.bin',read(PRICE)['file'])]:
        check(sha(p)==h,'数据层');source[str(p)]=h
    raw=read(RAW/'范围.json')['pairs'];roles={}
    names=['ticker','name','exchange','category','currency','location','firstadded','firstpricedate','lastpricedate']
    offsets=[read(SNAP)['tickers']['fields'].index(k) for k in names]
    source[str(SNAP)]=sha(SNAP)
    for name,inputs in raw.items():
        ref=inputs['tickers'];path=Path(ref['path'])
        check(sha(path)==ref['digest'],'主档原件');source[str(path)]=ref['digest']
        table={}
        for row in unpack(ref,'tickers'):
            if row[0]!='stocks':continue
            sid=int(row[1]);check(sid not in table,'主档重号')
            table[sid]=[row[i] for i in offsets]
        roles[name]=table
    current=roles['snapshot'];base=roles['base']
    mapping=cfg['mapping']
    check(len(mapping)==len(base)==21052 and len(current)==21092 and
          all(base[s][0]==old and current.get(s,[None])[0]==new for s,old,new in mapping),'身份集合')
    parts={p:h for p,h in read(STOCKS)['files'].items() if any('/year='+str(y)+'/' in p for y in range(2014,2026))}
    check(len(parts)==12 and all(sha(Path(p))==h for p,h in parts.items()),'年度原件')
    source.update(parts)
    with connect() as db:
        q=db.execute
        q('create temp table days as select unnest(?) d',[ds])
        q("""create temp table master as select permaticker::int id,ticker,lo,hi,start_at,start_kind,starts
             from read_parquet(?) where price_role='stocks'""",[str(MASTER)])
        ids={i:[t,lo,hi,start,kind,n] for i,t,lo,hi,start,kind,n in q('select * from master').fetchall()}
        check(set(ids)==set(current) and len(set(r[0] for r in ids.values()))==len(ids),'股票身份')
        db.read_parquet(list(parts),hive_partitioning=False).create_view('quotes')
        groups=q("""select m.id,count(*),min(date),max(date),count(distinct date),
            countif(d is null or date<lo or date>hi or m.id is null),countif(try_cast(volume as double)=0)
            from quotes x left join master m using(ticker) left join days on x.date=d group by m.id""").fetchall()
        check(all(i in ids and n==u and not bad for i,n,a,b,u,bad,z in groups),'域外或重复日')
    actual={i:[n,a,b,z] for i,n,a,b,u,bad,z in groups}
    bitmap=(FINAL/'数值位置.bin').read_bytes()
    mask=bytes(int(bool(v&2)) for v in range(256))
    width=len(ds);check(len(bitmap)==width*len(base),'位图')
    for j,(sid,old,new) in enumerate(mapping):
        row=bitmap[j*width:(j+1)*width].translate(mask)
        if new:
            lo,hi=ids[sid][1:3];left=bisect_left(ds,lo);right=bisect_right(ds,hi)
            check(row.count(1)==right-left==row[left:right].count(1),'首末范围内原件缺口 '+str(sid))
        else:check(not row.count(1),'主档缺但有报价')
    stats=Counter();changes=[];index=[]
    for sid in sorted(set(current)|set(base)):
        old=base.get(sid);new=current.get(sid)
        state='DROPPED' if not new else 'ADDED' if not old else 'RECODED' if old[0]!=new[0] else 'SHARED'
        stats[state]+=1
        if new:
            t,lo,hi,start,kind,n=ids[sid]
            check([t,lo,hi]==[new[0],new[-2],new[-1]] and start==lo and n==1,'主档首日与来源')
            left=bisect_left(ds,lo);right=bisect_right(ds,hi)
            count,a,b,z=actual.get(sid,[0,None,None,0])
            check(right-left==count and (not count or (a==ds[left] and b==ds[right-1])),'有效交易日')
            stats['days']+=count;stats['zero_volume']+=z;stats['observed_masters']+=int(count>0)
            if state=='ADDED' and count:stats['extra_days']+=count;stats['extra_ids']+=1
            index.append([sid,t,state,lo,hi,kind,left,right,count,z])
        if state!='SHARED':changes.append([sid,state,old,new])
    OUT.mkdir(parents=True,exist_ok=True)
    doc=dict(program=sha(SCRIPT),manual=VERSION,version=RULE,snapshot=V,plan=sha(PLAN),source=source,policy=POLICY,
        identity_fields=names,supersedes={'sha256':'46d81e2ca7e4c0a67722e123200847c50410aaa651df1b425d367a611aa6ce3c','reason':'前一试核件将币种列误标为地区，按原始字段名重建。旧件不可引用。'},
        changes=changes,columns=['id','code','state','first','last','start_kind','from_i','until_i','rows','zero_volume'],stocks=index,
        stats=dict(stats),eligible=False,internal_gaps=0,applied=0)
    print(REPORT,save_new(REPORT,doc),stats,[r for r in index if r[2]=='ADDED' and r[8]])
if __name__=='__main__':
    with external_output_lock(M/'金融中心研究范围.lock'):run()
