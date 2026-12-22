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
from fiscal_headers import fetch,validate,location
from fiscal_header_check import judge,tests,ZONE
from center import now
from urllib.error import HTTPError,URLError
from datetime import timezone
import argparse,time
DEST=OUT/'原始受理更正层'
REPORT=DEST/'受理跨界逐件复核.json'
POLICY=dict(BASE,目标='重读时钟变化中已存申报头。新增取件仅限旧池中跨越历史决策截止的冲突。',
 范围='全部739个冲突，先追溯原头部。非跨界或池外未取件保留，未来可按需核验。',
 输入='原始SEC申报头、两版索引、同一申报原表、原证券反查及时间冲突。',
 判断规则='对齐完整主体、申报号、申报日期和表单，两种解析逐字节核对唯一秒值，夏令时歧义或不一致不能猜改。',
 容差='原始纽约时间与仅一个版本的秒数完全相符，零容差。',
 业务边界='独立更正层仅复原官方受理秒数。原数据不改，不代表官方公开或供应商分发，不覆盖旧值。',
 输出='每件原文与校验、冲突及更正依据、原两版刻度、相关决策影响。未核实保留缺口。',
 核验依据='两版完整原包、原件头和实际截止，申报主体同一性、程序版本及访问回执。',
 独立验收='SGML命名字段与逐行解析对照，原文直接换算 UTC，逐件复核媒体类型、单一归属和截止。')
def init(db):
    pins={}
    db.execute("set timezone='UTC'")
    sources(db,pins,[(REVIEW,AUDIT,[('时钟差异','t')]),(REV,RH,[('反向全表','inv')])])
    jobs=db.execute("""select t.company,t.adsh,t.form,t.filed,t.prior_at,t.public_at,t.cross_cut,
        bool_or(i.in_day or i.in_month) in_pool,bool_or(i.in_month) month0,t.cutoff
        from t join inv i using(adsh) where t.timing='CHANGED' group by all
        order by month0 desc,in_pool desc,cross_cut desc,t.company,t.adsh""").fetchall()
    tests()
    check(len(jobs)==739,'范围')
    pending=0;attempts=0;done=[];apply=[]
    for co,acc,form,fd,old,new,cross,in_pool,monthly,cut in jobs:
        item=dict(cik=co,acc=acc,form_old=form,form_new=form,filed_old=fd,filed_new=fd,old=old.isoformat(),new=new.isoformat())
        p,m,url=location(item)
        target=bool(cross and in_pool)
        absent=OUT/(co+'-'+acc+'-404.json')
        if target and not p.exists() and not absent.exists() and attempts<LIMIT:
            attempts+=1
            try:fetch(item)
            except (URLError,TimeoutError,ConnectionError,ValueError) as e:
                code=getattr(e,'code',None)
                err=dict(at=now(),code=code,kind=type(e).__name__,retry=getattr(e,'headers',{}).get('Retry-After'),adsh=acc)
                if code==404:save_new(absent,err)
                else:
                    save_new(OUT/('失败-'+str(time.time_ns())+'.json'),err);raise
            if attempts%20==0:print('fetched',attempts,acc,flush=True)
        proposed=None;stamp=None
        if p.exists():
            info=validate(item)
            status,fields=judge(item,p.read_bytes())
            check(info['status']==status and fields[b'ACCEPTANCE-DATETIME']==info['acceptance'],'两种解析')
            pins[str(p)]=info['file'];pins[str(m)]=info['metadata']
            if status in ('OLD_NY','NEW_NY'):
                stamp,=info['acceptance']
                proposed=datetime.strptime(stamp,'%Y%m%d%H%M%S').replace(tzinfo=ZONE).astimezone(timezone.utc)
                check(proposed==(old if status=='OLD_NY' else new) and proposed in (old,new),'受理秒值')
        elif absent.exists():
            check(read(absent)['code']==404 and read(absent)['adsh']==acc,'归档缺口')
            status='UNAVAILABLE';pins[str(absent)]=sha(absent)
        else:
            pending+=int(target);status='PENDING' if target else 'DEFERRED'
        done.append((acc,co,in_pool,monthly,target,status,stamp,proposed,str(p) if p.exists() else None))
    print('total',len(done),'fetched',attempts,'pending',pending,flush=True)
    if pending:raise SystemExit(0)
    db.execute('create temp table decision(adsh varchar, company varchar, in_pool bool, monthly bool, target bool, status0 varchar, stamp varchar, corrected_acceptance timestamptz, path0 varchar)')
    db.executemany('insert into decision values (?,?,?,?,?,?,?,?,?)',done)
    return pins
def assess(db):
    q=db.execute
    q("""create temp table overlay as select d.*,t.prior_at,t.public_at latest_index_at,t.cutoff,t.cross_cut,
         d.corrected_acceptance<t.cutoff original_before,d.corrected_acceptance<>t.public_at revised,
         false eligible from decision d join t using(company,adsh)""")
    check(q('select count(*),count(distinct adsh),countif(eligible) from overlay').fetchall()==[(739,739,0)],'冲突')
    return dict(summary=[list(r) for r in q("""select status0,count(*),countif(target),countif(target and monthly),
       countif(revised),countif(target and original_before) from overlay group by 1 order by 1""").fetchall()])
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[("受理复核","overlay","company,adsh")])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    ap=argparse.ArgumentParser();ap.add_argument('--fetch-limit',type=int,default=0);LIMIT=ap.parse_args().fetch_limit
    with external_output_lock(M/'首批到达核对.lock'):run()
