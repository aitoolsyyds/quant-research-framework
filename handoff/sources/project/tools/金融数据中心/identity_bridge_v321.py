"""Evidence-only links for instrument class, corporate entitlements and event windows. No outcome feeds."""
from pathlib import Path
from tempfile import TemporaryDirectory
from collections import Counter
from center import M,guard,check,read,write,sha,external_output_lock
from terminal_docs_v32 import verify_doc,RAW
from filing_history import clean
from trial_v32 import task_check,bind,csvfile,record
from verify_trial_v32 import rows
from security_transition_v321 import BASE,SCHEDULE,H
from watch_transition_v321 import HR,SR
from registration_pool_v32 import REPORT as REG
from preregister_v31 import REPORT as PR
from terminal_links_v32 import EVENTS
from normalize import connect

CODE=Path(__file__).resolve()
OUT=BASE/('类别与权益-'+sha(CODE)[:12])
REPORT=OUT/'核实.json'
SOURCE=[
    ("1599298/000119312515175291/d922175dex991.htm","a2632cc671507934f2a3df2db9cfaf7c19084976bf4bdcb8f3b4b6d2d8346282","3,967,500 American Depositary Shares"),
    ("1599298/000119312520248702/d76627d8k12b.htm","47481678233b30974f6ed6b70b99558a669f5125137968288a93ef0c3ed95d44","remove the Old Summit ADS"),
    ("1599298/000159929821000011/smmt-20201231.htm","70872b8c9a031b52709a2ae55711da667dc1bd420a02428b7ccbfee20202b892","since March 2015. Each ADS represented five ordinary shares"),
    ("2018064/000119312524272955/d897660ds8.htm","e0244a5c312df5e0a2bfc8495f4f440a24b8e5c15abf9d499ed1f540c34c05ad","approximately $11.6955 per share"),
    ("2078416/000110465925121239/tm2533349d1_8k.htm","e6794b623889395fe0481f6b81ef530aa68050717dc9ef6cb42668c178e4e047","one share of the corresponding series"),
    ("1643303/000119312526134641/nndm-20251231.htm","cd9ceaa8bbd691a569a778867f048a25f8955fd866a336d040211c63f3acebc5","On March 7, 2016, American Depositary Shares"),
    ("1643303/000119312526462307/nndm-20261116.htm","119a17cf7ca2a391b1b996b9d85acc756246cd1491a3c3e9189dd9e31fa19a2d","Not for trading, but only in connection with the listing of the American Depositary Shares"),
    ("1748907/000119312524014239/d74405d8k.htm","19a3dcf06362ea4da29169b55e4095e2fa0ae0487a1c929fa5c3666623941fe4","ORTX The Nasdaq Capital Market"),
    ("1748907/000095017023062428/ortx-20230930.htm","c1bd1d0540697a604f6ba28e0f84214ca22aecf6625e7835f6ab1137711bc9cb","each representing ten ordinary shares"),
    ("1660484/000157104917002507/t1700745_10k.htm","d97c5a8f6b750ab4e5e9b564b793ee2b821e85bbf49d8f25608c4cc13f6b596c","since March 16, 2016"),
    ("1762303/000119312520233145/R8.htm","519be1c759c23107e33c9d69f5c564574a6c4bcc8838220c55acedaf2b03f118","upon market open on July 1, 2020"),
    ("1990550/000119312523254592/d560815d8k12g3.htm","9f03bef165bdfa0cc8acb5724a5c959f9f13cad9e961ab45007e4b3b5db0835d","October 12, 2023, under the symbol"),
    ("1873875/000121390023091083/ea189032-8k_incannex.htm","60dbe16144a0dd51e9361a7fec151d029e01969647afd477eb1dd911f28a461c","start of trading on November 30, 2023"),
    ("1728205/000114036121017802/brhc10024669_8k.htm","dea579f633b77908355bae92ba279d8abd74827cafdf3dbeee39578758ce15f3","start of trading on May 18, 2021"),
    ("1748907/000119312518317801/d602021dex992.htm","fd42821f29141511849d668f3ea4a21ae8d29d4f4590a6e1e34b699ae92d8d52","October 31, 2018 under the ticker symbol"),
]
# End is the first possible date for common shares, not an assertion of actual tradability.
CLASS={
 'SMMT':('167036','2020-09-21','0 1 2'),
 'NNDM':('124349',None,'5 6'),
 'ORTX':('113539',None,'14 8 7'),
 'INNL':('124188','2016-03-16','9'),
 'RCEL':('110504','2020-07-01','10'),
 'AMAM':('635514','2023-10-12','11'),
 'IXHL':('638232','2023-11-30','12'),
 'PLL':('119353','2021-05-18','13')}
ADS={'AUTL','BCYC','CMPS','GPCR','IMCR','MREO','NNDM','ONC'}


def sources(pins):
    evidence=['序号 SEC原件 回读UTC 摘要'.split()]
    for i,(rel,h,phrase) in enumerate(SOURCE):
        path=RAW/rel
        bind(path,h,pins)
        receipt=verify_doc(rel)
        bind(path.with_suffix('.htm.json'),receipt['receipt'],pins)
        text=clean(path.read_text(errors='replace'))
        check(phrase.lower() in text.lower(),str(i))
        evidence.append([i,'https://www.sec.gov/Archives/edgar/data/'+rel,receipt['at'],h])
    for p,h in [(HR,'a81b9dcdd53e5bce1bf23c364ab4b4b4f339dd889b1b7b5c48e79e7fee8dd083'),
                (SR,'793693984a0542c6aa23d01a34451c85674736b10c46a24594f48d661047d722'),
                (PR,'305e48525c51379b3eaf8602ad7f687234f660627789647aeec35c4f2421e1a9'),
                (REG,'20465cae8f22181b64020e7740b5497a436e0ce6b32a138f659b027e4c846122')]:
        bind(p,h,pins)
        check(not read(p).get('returns_read') and not read(p).get('formal'),'isolated')
        for k,v in read(p)['files'].items():bind(p.parent/k,v,pins)
    check(not read(PR)['labels_released'] and not read(PR)['authority_to_open'],'sealed')
    bind(EVENTS,'d4184d8abd3130fde7c8c1819a6ce83362acc8c5a90cf829c20d91cef5f52254',pins)
    bind(H,'193f80f99501dcde259926dbedd02b40c99823c69443327222814954c06fdab8',pins)
    bind(SCHEDULE,'9a802baa23d58fbb904432dc20cc2f78f6d9013d728ee3f139c2a7dc429867ab',pins)
    return evidence


def current():
    from trial_risk_v32 import frame
    from trial_v32 import clock
    info=[frame(f,{})[1] for f in ['long','short']]
    limits={d['signal']:clock(d['cutoff']) for d in info}
    a=['信号日 永久ID 代码 交易所名称 可核对登记中的最近标题 对应申报号 SEC受理UTC 补充证据收件UTC 申报链接 此前46只封面另核'.split()]
    for r in rows(REG.parent/'全池登记线索.csv'):
        if 'american deposit' in r['交易所名称'].lower() or 'american deposit' in r['可核对登记中的最近标题'].lower():
            check(r['此前46只封面另核'].startswith('存托证券') and 'american deposit' in r['交易所名称'].lower()
                  and 'american deposit' in r['可核对登记中的最近标题'].lower() and clock(r['SEC受理UTC'])<limits[r['信号日']],'two sources')
            a.append([r[k] for k in a[0]])
    check(len(a)==17 and {(r[0],r[2]) for r in a[1:]}=={(d,t) for d in ('2026-11-30','2026-12-15') for t in ADS},'two pools')
    return a


def windows():
    out=[]
    for f in [HR,SR]:
        notices={r['永久编号']:r for r in rows(f.parent/'证券切换.csv')}
        for r in rows(f.parent/'持有与入场换券待核.csv'):
            t=r['主档代码']
            day=r['生效日']
            ev=notices[r['永久编号']]
            check(ev['市场生效日']==day and ev['代码']==t and r['信号日']<day<=r['终点UTC'][:10],'dates')
            before=day<=r['入场UTC'][:10]
            check(before==(r['位置']=='信号至入场'),'open convention')
            if t=='SMMT':
                policy='信号时为存托股，不具普通股资格'
                terms='每份存托股换一新股，五份境外普通股换一新股'
                ref='1 2'
            else:
                check(t in ('LLYVA','LLYVK','TTGT'),'change')
                policy='开盘已换券，原股不可按原键买入，不享有入场前权益' if before else '持有跨换券，待核实际结算与下游行情'
                terms='每股换一新股及约11.6955美元，精确现金另核' if t=='TTGT' else '一股换对应系列新股一股'
                ref='3' if t=='TTGT' else '4'
            updated={**r,'原CUSIP':ev['原CUSIP'],'新CUSIP':ev['新CUSIP'],'交易所公告':ev['交易所公告'],
                     'SEC序号':ref,'权利条款':terms,'判断':policy,'退出开盘换券':int(r['终点UTC'][:10]==day),'标签状态':'未开放'}
            if not out:out.append(list(updated))
            out.append(list(updated.values()))
    check(len(out)==265 and len({tuple(r[:6]) for r in out[1:]})==264,'coverage')
    return out


def main():
    task_check()
    pins={}
    guard(OUT)
    evidence=sources(pins)
    snapshot=current()
    events=windows()
    with connect() as db:
        db.read_parquet([bind(Path(k),v,pins) for k,v in read(EVENTS)['files'].items()],hive_partitioning=False).create_view('acts')
        actions=db.execute("select ticker,date,value from acts where action='adrratiosplit' order by all").fetchall()
    classes=['代码 永久编号 最早可能转为普通股日 SEC序号 供应商比例事件 处理'.split()]
    for t,(sid,end,refs) in CLASS.items():
        log=[d+'='+v for symbol,d,v in actions if symbol==t]
        check(log,t)
        classes.append([t,'SHARADAR:'+sid,end,refs,','.join(log),'此前按存托股或身份待核隔离，切换后需检查回看窗口' if end else '全观察段隔离，未证明转普通股'])
    tables={'SEC原件.csv':evidence,'历史类别.csv':classes,'两期存托股.csv':snapshot,'换券窗口.csv':events}
    with TemporaryDirectory(dir=BASE) as td:
        tmp=Path(td)/'out'
        tmp.mkdir()
        for name,data in tables.items():csvfile(tmp/name,data)
        counts=dict(Counter(r[-3] for r in events[1:]))
        proof=dict(code=sha(CODE),pins=pins,files={k:sha(tmp/k) for k in tables},counts=counts,formal=False,
          returns_read=False,labels_released=False,grade='C',scope='交易所及 SEC 事后核对。八个与比例事件有交集的历史代码，可能起始日须另核。公告比率不证明成交或结算，不据此回填历史输入。')
        write(tmp/REPORT.name,proof)
        if not OUT.exists():tmp.rename(OUT)
        check(read(REPORT)==proof and all(sha(OUT/k)==v for k,v in proof['files'].items()),'readback')
        record('04',REPORT)
        print(REPORT,sha(REPORT),counts)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):main()
