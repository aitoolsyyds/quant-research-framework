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
DEST=OUT/'末端相邻报价'
REPORT=DEST/'原始成交末段.json'
POLICY=dict(BASE,目标='对全部行情末端按CVII发现的数量重复模式做对照，识别交易结束后疑似沿用旧价的情形。',
 范围='D003全历史逐代码最后两个有行日期，包含现存、终止及只有一行的代码。',
 输入='全历史压缩原件逐行保留原字段和物理行号，与标准化库独立复算。',
 判断规则='相邻两行的开盘、收盘和正成交量相同，末行高低等于两端，前行区间较宽时优先。其他重复与未重复均留对照。',
 容差='原始十进制不作近似。记录日期间隔。末行只是供应商末端，不等于最后交易日。',
 输出='全体代码最后两行以及原始行号、交易区间、重复分类和诊断理由。',
 业务边界='不得用未来末行特征做历史预测，不从重复推断错误或删除，不按同码推断连续同股。',
 核验依据='原件CRC、标题、成员、行数、代码数和每一行的字段数及日期。',
 独立验收='在所有标准分区用不同的排序与数值实现独立复算。')
def init(db):
    check(sha(STOCKS)==SF and sha(SNAP)==SNP,'行情版本')
    p=Path(read(SNAP)['stocks']['path']);data=read(STOCKS)
    check(sha(p)==data['sha256'] and data['version']==V and data['table']=='stocks','原件')
    pins={str(STOCKS):SF,str(SNAP):SNP,str(p):data['sha256']}
    latest={};prior={}
    with ZipFile(p) as z:
        m,=z.infolist()
        check(m.filename==data['member'] and m.CRC==data['crc'] and m.file_size==data['expanded'],'成员')
        with z.open(m) as f:
            check(next(f).decode().strip().split(',')==data['fields'],'标题')
            for n,row in enumerate(f,2):
                if b'"' in row or row.count(b',')!=9:raise ValueError(n)
                sym,d,_=row.split(b',',2)
                if not sym or len(d)!=10:raise ValueError(n)
                a=latest.get(sym)
                if a is None or d>a[0]:
                    if a:prior[sym]=a
                    latest[sym]=(d,n,row)
                elif d==a[0]:raise ValueError(n)
                elif sym not in prior or d>prior[sym][0]:prior[sym]=(d,n,row)
    check(n-1==data['rows']==data['unique_rows'] and len(latest)==data['symbols'],'范围')
    rows=[]
    for which,group in enumerate([latest,prior]):
        for day,line,raw in group.values():
            rows.append([which,line,*raw.decode().rstrip('\r\n').split(',')])
    db.execute("create temp table endings as select "+','.join('unnest(?) "'+x+'"' for x in ['pos','line0',*data['fields']]),[list(c) for c in zip(*rows)])
    return pins
def assess(db):
    q=db.execute
    q("""create temp table screen as with vals as (select ticker,"date" dt,line0,pos,cast(open as decimal(30,12)) op,
       cast(high as decimal(30,12)) hi,cast(low as decimal(30,12)) lo,cast(close as decimal(30,12)) cl,cast(volume as decimal(30,12)) vol from endings)
      select e.ticker,e.dt,e.line0,y.dt prior_day,y.line0 prior_line,e.dt::date-y.dt::date distance0,
      case when y.dt is null then 'ONE_ROW' when e.vol<>y.vol or e.vol<=0 then 'NO_POSITIVE_REPEAT'
       when e.op<>y.op or e.cl<>y.cl then 'VOLUME_ONLY'
       when e.hi=greatest(e.op,e.cl) and e.lo=least(e.op,e.cl) and (y.hi>e.hi or y.lo<e.lo) then 'NARROWED'
       when e.hi=y.hi and e.lo=y.lo then 'IDENTICAL' else 'OTHER_RANGE' end reason,false eligible
      from vals e left join vals y on y.ticker=e.ticker and y.pos=1 where e.pos=0""")
    check(q("select reason from screen where ticker in ('CVII','CVIIU')").fetchall()==[('NARROWED',)]*2,'对照')
    return dict(rows=read(STOCKS)['rows'],groups=[list(r) for r in q("select reason,count(*),countif(dt<'2026-01-01') from screen group by 1 order by 1").fetchall()])
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[("末两行","endings","ticker,pos"),("筛查","screen","ticker")])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
