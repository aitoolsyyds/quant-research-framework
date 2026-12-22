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
from filing_period_index import source,produce,SCOPE,SCRIPT as LOADER,BAL,FLOW
from filing_period_audit import INDEX,PROOF,expected,SCRIPT as AUDITOR
from issuer_period_windows import REPORT as WINDOW,ROLL
from issuer_period_evidence import REPORT as EVT
from collections import defaultdict,Counter
from hashlib import sha256
DEST=OUT/'财务事实补充索引'
REPORT=DEST/'申报范围独立复验.json'
POLICY=dict(BASE,目标='先按研究实际申报范围确定应有键，补查原季包过滤掉的申报，按原始位置分别回查。',
 范围='两个索引批次包含的全部研究输入、九个月及原报和修订候选。复用原有16分区。缺少事实的申报按CIK分组重查。',
 输入='已冻结的公司事实全量原包、原期间索引及独立复验、双版申报键、原报修订表。',
 判断规则='保留原单位、期间、命名空间、值、序号和同一申报的所有版本。不按金额推断申报号。缺少主体、未收录和未找到目标标签分开。',
 输出='按主体分区的事实定位、应有键清单与不可用状态。与旧分区无重复。保留完整索引摘要和原申报来源。',
 失败恢复='只复用已绑定范围、原包、程序和回读摘要一致的分区。未写入验收的分区必须重新反向检查。',
 业务边界='公司事实与申报季度包同源，不推断按时到达或独立核实。缺少嵌入CIK的材料仅保留，不自动归属证券。',
 独立验收='两种遍历方式按原位置复验全部新增事实和空缺。全量申报键反查并确认分区不重叠。')
def init(db):
    pins={}
    def pin(p,h):
        check(sha(p)==h,'绑定 '+str(p));pins[str(p)]=h
    pin(INDEX,'6333c6a58c1951e8d001774c4c7d3648b2f098de90830cc1040f178c7b202dd9')
    pin(PROOF,'26bbdfde60401408994f9f377fc7f5906e3f47eb1f2c61f63d2f2a41dffc349e')
    pin(SCOPE,'24590ad4be0a7bea16f3149aa18b21cbddd6ba74a8d4715f76adbc8e3ce015bb')
    pin(LOADER,'7bc3b489dc3543e5555a0c91d9f1e9fcd1f41fadcfb04397ac808d74fa3e383b')
    pin(AUDITOR,read(PROOF)['program']);pin(source.resolve(),read(SCOPE)['archive'])
    prior=[]
    for path,h in sorted(read(INDEX)['parts'].items()):
        ref=Path(path);pin(ref,h)
        f=ref.parent/'定位.parquet';pin(f,read(ref)['file']);prior.append(str(f))
    check(len(prior)==16 and read(PROOF)['source']==sha(INDEX),'前期范围')
    db.read_parquet(prior).create_view('prior0')
    for doc,h,v,k in [(ROLL,'117bfd52cac22461c86826c7d21599b828aa66a286e069b9b25aa91b65651593','link0','申报键'),
        (WINDOW,'2be632257072d1a82d2e03f78269bbdb46cb805d4e2af0ebd20305c71055d670','alt0','原报及修订'),
        (EVT,'84bebc34a48b661758904421a9a03623f9be1e1d25c49c491339fdda87b2da4d','exceptions','逐键处置')]:
        pin(doc,h);f=doc.parent/(k+'.parquet');pin(f,read(doc)['files'][f.name]);db.read_parquet(str(f)).create_view(v)
    db.execute("""create temp table demand as select company cik,acc from link0 union select company,acc from alt0""")
    db.execute("""create temp table missing as from demand anti join prior0 using(cik,acc)""")
    check(db.sql("select count(*),count(distinct cik) from demand").fetchall()==[(128377,4976)] and
          db.sql("select count(*),count(distinct cik) from missing").fetchall()==[(11645,3222)],'冻结分母')
    return pins

def recover(db,pins):
    targets=defaultdict(set)
    keys=db.sql('select cik,acc from missing order by 1,2').fetchall()
    for co,acc in keys:targets[co].add(acc)
    disabled='0001790169'
    check(len(targets[disabled])==16 and read(INDEX)['excluded'].get(disabled) is not None,'主体缺口')
    freeze=OUT/'补充范围.json'
    binding=save_new(freeze,dict(inputs=pins,program=sha(SCRIPT),snapshot=V,version=RULE,
        plan=sha(PLAN),targets=[list(k) for k in keys],excluded=disabled,policy=POLICY,eligible=False))
    pins[str(freeze)]=binding
    parts=[];absent=[];extracted=0
    with ZipFile(source) as z:
        name='CIK'+disabled+'.json'
        check(z.getinfo(name).CRC==2189348802 and 'cik' not in json.loads(z.read(name)),'缺证原件')
        for i in range(16):
            folder=OUT/f'扩展{i:02d}'
            group=sorted(c for c in targets if c!=disabled and int(c)%16==i)
            reused=folder.exists()
            with connect() as writer:
                rec=produce(writer,z,folder,group,targets,binding)
                if not reused:writer.fetchall()
            f=folder/'定位.parquet';r=folder/'回读.json';proof=folder/'反向复核.json'
            check(sha(f)==rec['file'] and read(r)==rec,'分区')
            pins[str(f)]=sha(f);pins[str(r)]=sha(r);parts.append(str(f))
            absent.extend(c for c,v in rec['members'].items() if v is None)
            mark=dict(binding=binding,part=sha(r),program=sha(SCRIPT),rows=rec['rows'],members=len(group))
            if not proof.exists():
                found=defaultdict(dict)
                for co,acc,ns,tag,unit,pos,start,end,day,kind,value in db.read_parquet(str(f)).fetchall():
                    check((ns,tag,unit,pos) not in found[co],'原位置重复')
                    found[co][ns,tag,unit,pos]=(acc,start,end,day,kind,value)
                total=0
                for co in group:
                    ix,vals=expected(z,co,targets[co],set(BAL+FLOW))
                    check(ix==rec['members'][co] and vals==found.pop(co,{}),'独立原值重建 '+co)
                    total+=len(vals)
                check(not found and total==rec['rows'],'漏项')
                save_new(proof,mark)
            check(read(proof)==mark,'重验')
            pins[str(proof)]=sha(proof)
            extracted+=rec['rows'];print(i,extracted,flush=True)
    db.read_parquet(parts).create_view('extra0')
    db.execute('create temp table absent(cik varchar)')
    if absent:db.executemany('insert into absent values (?)',[(co,) for co in absent])
    return extracted

def assess(db):
    q=db.execute
    check(not q("select 1 from extra0 join prior0 using(cik,acc) limit 1").fetchall(),'重复')
    q("""create temp table ledger as with raw as (
          select cik,acc,count(*) n,'PREVIOUS' state0 from prior0 group by 1,2
          union all select cik,acc,count(*) n,'ADDITIONAL' state0 from extra0 group by 1,2)
          select d.*,coalesce(n,0) n,case when d.cik='0001790169' then 'MISSING_CIK'
            when a.cik is not null then 'MISSING_MEMBER' else coalesce(state0,'NO_SELECTED_FACT') end state0,
            false eligible from demand d left join raw using(cik,acc) left join absent a using(cik)""")
    def rows(s):return [list(r) for r in q(s).fetchall()]
    check(rows('select count(*),count(distinct(cik,acc)),countif(eligible) from ledger')==[[128377,128377,0]],'清单')
    return dict(keys=rows('select state0,count(*),sum(n) from ledger group by 1 order by 1'),
       pending=rows("""select g.state0,count(*),count(distinct g.acc) from exceptions e join ledger g
         on g.cik=e.company and g.acc=e.acc where e.method is null group by 1 order by 1"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);n=recover(db,pins);stats=assess(db);stats['extracted']=n
        files=persist(db,Path(tmp),[('申报键覆盖','ledger','cik,acc')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
