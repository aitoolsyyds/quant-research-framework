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
from sec_unit_batch import receipt,result,NAMES
from research_separation_axis import sources,CAL,csv,gzip
from research_panel import FILES,RESULT
from research_exchange_reverse import REPORT as EXT
from research_usage_coverage import REPORT as COV
from research_quality import COVERAGE
from sec_label_union import FIX
from collections import defaultdict
from form13_times import verify_package
REV=receipt(NAMES)
RH='808dc1819b3131fa22aef6718f8a4034e0ca158957e68b7f650ab7cfbc617910'
from venue_acceptance import REPORT as VTIME
VH='994e0513702d4081e93555cdc6e0a4c0dd253d52f4cf5e72933634bbaba3109c'
from venue_acceptance_check import REPORT as REVIEW
AUDIT='bf4986a2458e21e1e0285cc159f188c12af31006915686b5798e48ede77bc737'
from venue_anchor_history import REPORT as ANCHOR,bind
ANCHOR_HASH='66500200d527a59be1da3e8f319845635eebaf8ccafb97e839ee3ce276f497b5'
from venue_interval_check import REPORT as VCHECK
from venue_header_impact import REPORT as VHIT
from sec_unit_batch import REPORT as B
from sec_units_review import REPORT as UR,ROOT,Cover,norm
from filing_history import fetch
from center import now
from urllib.error import URLError,HTTPError
from collections import Counter
import argparse,time,html
B_HASH='160f69b8b9d66e86101f3888172b2d84e10639d4347e3de36c353fd7376a78fe'
U_HASH='3f1bf5019c9e5a84807b1338ca1f0f350e857cef150af2f6789724c6828c53cc'
VC_HASH='8e143a0bdbd017f7a4325b67e7f39c8d1416f2758495174031331ac164155de8'
HI_HASH='a19c240f74e327e99e5b8249092ea9629cc9ec4a326c716601226a9087a3d098'
from venue_market_sources import REPORT as SRC
SRC_HASH='163640b5ea8aebbb17f0583ef7d03b74663fbbdfef8d01e455bec6fed96badb5'
from venue_market_display import REPORT as SHOW
SHOW_HASH='8934b835fb4ea25f34b3f81a3a7fef3af854c3a1af3f76942192a0b87ad3408a'
from venue_market_check import REPORT as CK
CK_HASH='baaeb7b6114dc72fc39267553ce3121000a343012638e34e731fd53570000b10'
from issuer_evidence import OUT as IX
from security_sources import OUT as BASESEC,BRANCH
from first_price_documents import target,verify,public
from venue_market_events import REPORT as EVENTS
EVENTS_HASH='479d3d8201d35da0b8305fd2263a0794d34d55919c58df108630c972b3aec422'
from research_panel import STOCKS,MASTER
from governance import SNAP
SF='f5a30a16338de64b929a8ecfc358e31718eefc1d717df9988c28c1efee884a4f'
SNP='de4ea90636cb1d3717c1cb3974b8baf37c04bae82b46068d0abab7baa93558df'
from venue_end_quotes import REPORT as ENDS
END_HASH='b1d028f7967c537a6cf5e8ea84b06203826d9ae0c434a422f7d1b0b5bca83d48'
DEST=OUT/'末端全分区回验'
REPORT=DEST/'相同开收与量.json'
POLICY=dict(BASE,目标='在标准化库按日期而非源行顺序独立检查全部末端重复，按历史身份和决策日定位。',
 范围='D003所有代码和全部标准分区，回查相邻开收和正量一致的全部末端，保留未命中历史资格。',
 输入='原件独立末两行、标准化全期、逐段历史身份及观察。',
 判断规则='先对全量行按代码取日期最大的两项并逐字段对账，十进制直接比较，再核对原有历史分段。按日末区分观察和决定。',
 容差='无数值容差。原件与分区保留字符串，按实际十进制比较；跨年不截断。',
 业务边界='重复本身不能断定虚假成交。事件后的回溯不影响当时特征，不改变资格，不外推同码证券。',
 输出='全体复核、优先回溯和相关观察位置。',
 核验依据='行情逐个分区重新散列。逐行原始封装及字段、最后两日期、代码和永久身份绑定。',
 独立验收='全库在两种独立实现上核对原值、分类及汇总。')
def init(db):
    pins={}
    sources(db,pins,[(ENDS,END_HASH,[('末两行','tails'),('筛查','scan')]),(ANCHOR,ANCHOR_HASH,[('观察定位','a')])])
    p=FILES/'periods.parquet'
    pins[str(p)]='acf1b071c37eaee33f4f73bee6ff2d527f0cc439b40eca0f925c56f67ca23262'
    pins[str(STOCKS)]=SF
    check(all(sha(Path(k))==h for k,h in pins.items()),'行情源')
    partitions=read(STOCKS)['files']
    check(all(sha(Path(k))==h for k,h in partitions.items()),'行情分区')
    pins.update(partitions)
    db.read_parquet(list(partitions),hive_partitioning=False).create_view('stk')
    db.read_parquet(str(p)).create_view('per')
    return pins
def assess(db):
    q=db.execute
    q('create temp table pairs as select ticker,count(*) n,unnest(max(date,2)) date from stk group by 1')
    check(q('select sum(n) from (select distinct ticker,n from pairs)').fetchall()==[(read(STOCKS)['rows'],)],'行数')
    q("""create temp table dual as select s.*,row_number() over (partition by s.ticker order by s.date desc)-1 pos
       from stk s semi join pairs p using(ticker,date)""")
    for a,b in [('dual','tails'),('tails','dual')]:
        cols='pos,'+','.join(read(STOCKS)['fields'])
        check(not q(f'select {cols} from {a} except all select {cols} from {b} limit 1').fetchall(),'日期及原字段')
    prev={};summary=[]
    for t,d,o,h,l,c,v in q('select ticker,date,open,high,low,close,volume from dual order by ticker,date').fetchall():
        x,y,z,w,u=map(Decimal,(o,h,l,c,v))
        if t not in prev:flag='ONE_ROW'
        else:
            px,py,pz,pw,pu=prev[t]
            flag='NO_POSITIVE_REPEAT'
            if pu==u and u>0:
                flag='VOLUME_ONLY'
                if (px,pw)==(x,w):
                    flag='OTHER_RANGE'
                    if (y,z)==(py,pz):flag='IDENTICAL'
                    elif sorted([x,w])==[z,y] and (py>y or pz<z):flag='NARROWED'
        prev[t]=(x,y,z,w,u);summary.append([t,d,flag])
    q('create temp table results0 as select unnest(?) ticker,unnest(?) dt,unnest(?) confirmed',[list(a) for a in zip(*summary)])
    q("""create temp table verified as select s.*,r.confirmed from scan s join results0 r using(ticker,dt)""")
    check(q("select count(*),countif(reason<>confirmed) from verified").fetchall()==[(21092,0)],'独立对照')
    q("""create temp table trigger0 as select v.*,p.security_id,p.symbol_hint,p.exchange_hint,p.valid_from,p.valid_to,
        p.segment,p.issue,p.ticker is not null linked from verified v left join per p on v.ticker=p.ticker
        and v.dt>=p.valid_from and v.dt<p.valid_to where v.confirmed in ('IDENTICAL','NARROWED','OTHER_RANGE')""")
    q("""create temp table affected as select a.id,a.d,a.monthly,a.asof_day,a.outside0,a.adjustment,t.ticker,t.dt,t.confirmed,
        a.d=t.dt observed0,a.asof_day=t.dt decided0,false eligible from a join trigger0 t on t.security_id='SHARADAR:'||a.id
          and (a.d=t.dt or a.asof_day=t.dt)""")
    return dict(rows=read(STOCKS)['rows'],symbols=len(prev),checked=len(summary),
        focused=[list(r) for r in q('select confirmed,count(*),count(distinct ticker),countif(linked) from trigger0 group by 1 order by 1').fetchall()],
        matched=[list(r) for r in q('select confirmed,count(*),count(distinct id),countif(decided0),countif(observed0),countif(outside0) from affected group by 1 order by 1').fetchall()])
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[("双向对照","verified","ticker"),("优先复核","trigger0","ticker,security_id,segment"),("观察匹配","affected","id,d,monthly,ticker")])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
