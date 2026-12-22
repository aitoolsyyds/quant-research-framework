"""Negative controls for three vintages of SEC archived XBRL publication metadata."""
from zoneinfo import ZoneInfo
from collections import Counter
from datetime import datetime,timezone
from email.utils import parsedate_to_datetime
from xml.etree import ElementTree as ET
import re
from sec_rss_archive import OUT as RAW,validate,files,scope
from publication_days import inputs,OUT as DAILY,WORK,M,PLAN,RULE,V,MANUAL,Path,guard,read,sha,check,save_new,external_output_lock,POLICY as PRIOR,connect
from tempfile import TemporaryDirectory
from research_gp_packages import persist
SCRIPT=Path(__file__)
OUT=WORK/'V2.2披露时钟对照'/sha(SCRIPT)[:16]
REPORT=OUT/'月度时钟独立性.json'
MONTHS={'2013-03':'406734b844d1f19a89cd7e86593d25fb0c775d3b4b87fb676b38845c3dae4767',
        '2022-03':'920d7d0a401c85bb9cde48fa1f0c52624bf14b369725a7d6492d79d79dd9030c',
        '2025-12':'517be0ccdb8f970f7f3d350c18994e93106537c9a547df397f0b554765de42ec'}
POLICY=dict(PRIOR,目标='判断月度 RSS pubDate 能否给出受理以外的独立时间信息。',
 范围='首个候选月、引用密集月及末个候选月的全部 RSS 项目，映射旧观察实际依赖，不外推其余月份。',
 输入='SEC 结构化披露月档 XML、同一版本的原件目录和全体观察时点索引。',
 输出='逐件保留两种原始时间、来源顺序、文件日期和 UTC 对照。另列原观察使用范围并标注重复。',
 判断规则='比较有时区的 pubDate 和纽约本地受理秒值，检查偏移、夏令时与日期。相同值不构成额外的发布时间证明。',
 独立验收='原件按 XML 元素读取并按原始字节再次解析两种时间。用 SQL 纽约时区转换独立核对每一项。',
 完成条件='记录分母及全部不一致，区分受理日期、索引日期和截止日。不能以三个样本月断言其他月份都相同。')
def records(pins):
    cfg=scope()
    f=RAW/'范围.json';pins[str(f)]='69626d9f17cac8099c3089901d657e270958286bd7c02f81839a79652729ce1f'
    check(sha(f)==pins[str(f)] and read(f)==cfg,'RSS清单')
    pins.update(cfg['source'])
    rows=[]
    for month,h in MONTHS.items():
        name='xbrlrss-'+month+'.xml'
        p,r=files(name);meta=validate(name,cfg['files'][name])
        pins[str(p)]=meta['sha256'];pins[str(r)]=h
        check(sha(r)==h,'回执')
        before=len(rows)
        raw=p.read_bytes()
        tags=[re.findall(rb'<'+t+rb'>([^<]+)</'+t+rb'>',raw) for t in (b'pubDate',b'edgar:acceptanceDatetime',b'edgar:accessionNumber')]
        check(len(tags[0])-1==len(tags[1])==len(tags[2])==meta['items'],'原字节')
        for _,node in ET.iterparse(p):
            if node.tag!='item':continue
            seq=len(rows)-before
            pub=node.findtext('pubDate')
            a,acc,cik,form,fd=[node.findtext('.//{*}'+t) for t in ('acceptanceDatetime','accessionNumber','cikNumber','formType','filingDate')]
            check((pub.encode(),a.encode(),acc.encode())==(tags[0][seq+1],tags[1][seq],tags[2][seq]),'原始序列')
            ny=ZoneInfo('America/New_York')
            local=datetime.strptime(a,'%Y%m%d%H%M%S').replace(tzinfo=ny)
            u=parsedate_to_datetime(pub)
            check(u.utcoffset() is not None and local.utcoffset()==local.replace(fold=1).utcoffset(),'时区')
            day=datetime.strptime(fd,'%m/%d/%Y').date().isoformat()
            rows.append((month,seq+1,acc,cik.zfill(10),form,day,pub,a,u.astimezone(timezone.utc).isoformat(),u==local,day==local.date().isoformat()))
            node.clear()
        check(len(rows)-before==meta['items'],'节点总量')
    return rows
def run():
    guard(OUT,3<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=inputs(db);pins[str(SCRIPT)]=sha(SCRIPT)
        rows=records(pins)
        q=db.execute
        q('set timezone=\'UTC\'')
        cols='month0 ordinal adsh cik form filed pub_raw accepted_raw stamp0 same0 aligned'.split()
        q('create temp table events as select '+','.join('unnest(?) as '+c for c in cols),[list(v) for v in zip(*rows)])
        check(q("""select count(*),countif(not same0),countif(not aligned),countif(
          timezone('America/New_York',strptime(accepted_raw,'%Y%m%d%H%M%S'))!=stamp0::timestamptz) from events""").fetchall()==[(26100,0,1781,0)],'时钟反查')
        q("""create temp table matched as select r.idx,r.security_id,r.d,r.adsh,r.cik,r.filed,r.form,
          count(e.adsh) matches,countif(e.cik=r.cik and e.filed=r.filed and e.form=r.form) linked,
          min(e.ordinal) ordinal, false eligible from req r left join events e using(adsh)
          where left(r.filed,7) in ('2013-03','2022-03','2025-12') group by all""")
        stats=dict(rows=len(rows),same=len(rows),different_days=1781,by_month=[list(r) for r in q("""select month0,count(*),
           countif(same0),countif(not aligned),count(distinct adsh) from events group by 1 order by 1""").fetchall()],
           used=list(q("select count(*),countif(matches=1 and linked=1),countif(matches>1),countif(matches=0) from matched").fetchall()[0]))
        outputs=persist(db,Path(tmp),[('受理时间对照','events','month0,ordinal'),('引用核查','matched','security_id,d,idx')])
        for k,h in outputs.items():
            f=OUT/k
            if not f.exists():(Path(tmp)/k).rename(f)
            check(sha(f)==h,'版本')
        check(all(sha(Path(p))==h for p,h in pins.items()),'来源')
        print(REPORT,save_new(REPORT,dict(source=pins,stats=stats,files=outputs,policy=POLICY,plan=sha(PLAN),version=RULE,
           snapshot=V,manual=sha(MANUAL),eligible=False,applied=False)),stats)
if __name__=='__main__':
    with external_output_lock(M/'SEC月度披露索引.lock'):run()
