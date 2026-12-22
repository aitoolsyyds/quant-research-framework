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

from issuer_facts_scan import REPORT as MATCH,ROLL
from issuer_facts_risks import REPORT as RISK
from issuer_period_cover import ROOT
from filing_history import fetch
import argparse
from urllib.error import HTTPError,URLError
DEST=OUT/'申报日冲突原报'
REPORT=DEST/'取件范围.json'
POLICY=dict(BASE,目标='只补取 254 个未定期间关联的去重主件，优先有实际历史引用的索引期间线索。',
 范围='SEC双版本原申报索引，按登记主体与申报号去重。按报告行、证券月引用绑定，覆盖没有旧引用的争议。',
 输入='原索引、已关联申报、实际历史引用和风险修正。仅用公开 SEC 归档，不外发研究资料。',
 判断规则='双版本申报号、申报人、文件名及表单一致，逐份核对 URL、正文摘要及长度。禁止从文件名推断实际期间。',
 业务边界='下载成功只能证明取得原件。限制请求总量，拒绝与限流停止。无参只读缓存。',
 输出='固定取件范围，原件与摘要；后续判读以内容为准。',
 失败恢复='每次从固定清单按证据读回，已下载不重抓。出现残留或签名不符先停查。',
 独立验收='复读原件字节与摘要，独立核查期末和历史观察键。')
def init(db):
    pins={}
    for doc,h,views in [(MATCH,'b1318b8127d3434149fde747ba7facb1f59ac49221c82416e2c551c8802b6065',{'s':'逐申报','old0':'旧引用'}),
         (RISK,'1b22bb7d0fc8b823ed6c3c32f52caa139f8a655a2f8bb0aece99ca75d8c1a6bd',{'m':'证券月风险','tr':'月度输入'}),
         (ROLL,'117bfd52cac22461c86826c7d21599b828aa66a286e069b9b25aa91b65651593',{'h':'申报原行'})]:
        check(sha(doc)==h,'凭证');pins[str(doc)]=h
        for k,f in views.items():
            p=doc.parent/(f+'.parquet')
            check(sha(p)==read(doc)['files'][p.name],'明细');pins[str(p)]=sha(p)
            db.read_parquet(str(p)).create_view(k)
    db.execute("set timezone='UTC'")
    db.execute("create temp table targets as select * from s where linked and bucket is not null and bucket<>'PRIOR_COVER'")
    return pins
def scope(db):
    pins=init(db);q=db.execute
    check(q("select count(*),count(distinct acc),sum(uses),countif(bucket='ASSET_INDEX') from targets").fetchall()==[(254,213,988,89)],'范围')
    work=[]
    for company,acc,kind,name,bucket,n,keys,uses in q("""select t.company,t.acc,t.kind,h.primary0,t.bucket,
          count(distinct h.batch),count(distinct idx),sum(uses)//2
        from targets t join h using(company,acc,kind) where h.filed0=t.filing and h.rp=t.actual
        group by 1,2,3,4,5 order by bucket='ASSET_INDEX' desc,8 desc,2""").fetchall():
        rel=f"{int(company)}/{acc.replace('-','')}/{name}"
        check(n==2 and re.fullmatch(r'\d+/\d{18}/[\w.-]+\.htm',rel),'位置')
        work.append([company,acc,kind,rel,bucket,keys,uses])
    check(len(work)==len(set(r[1] for r in work))==213 and sum(r[-2] for r in work)==254 and sum(r[-1] for r in work)==988,'文件数')
    return dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
        policy=POLICY,files={},stats=dict(primary=len(work),keys=254,observations=736),jobs=work,eligible=False,applied=0)
def source_file(rel):
    p=ROOT/rel;rc=p.with_suffix(p.suffix+'.json')
    check(p.resolve()==p and p.is_relative_to(ROOT),'文件位置')
    if not p.is_file():
        check(not rc.exists() and not p.with_suffix('.part').exists(),'中断现场 '+rel)
        return None
    doc=read(rc)
    check(doc['url']=='https://www.sec.gov/Archives/edgar/data/'+rel and doc['bytes']==p.stat().st_size and sha(p)==doc['sha256'],'回读依据 '+rel)
    return p,rc
def run(n):
    guard(OUT,6<<30)
    with connect() as db:doc=scope(db)
    DEST.mkdir(exist_ok=True,parents=True)
    if not REPORT.exists():save_new(REPORT,doc)
    check(doc==read(REPORT),'范围冻结')
    got=tries=0;failed=[]
    print(REPORT,sha(REPORT),flush=True)
    for co,acc,kind,rel,*_ in doc['jobs']:
        if not source_file(rel) and tries<n:
            guard(ROOT/rel,5<<30);tries+=1
            try:fetch(rel)
            except HTTPError as err:
                print('HTTP',acc,err.code,flush=True);failed.append(acc)
                if err.code not in (404,502,503,504) or len(failed)>=3:break
            except (URLError,TimeoutError) as err:
                print('transient',acc,type(err).__name__,flush=True);failed.append(acc)
                if len(failed)>=3:break
        if source_file(rel):got+=1
        if got and got%25==0 and tries and tries<n:print(got,tries,flush=True)
    print('verified',got,'attempts',tries,'failures',failed)
if __name__=='__main__':
    a=argparse.ArgumentParser();a.add_argument('--fetch-limit',type=int,default=0);args=a.parse_args()
    with external_output_lock(M/'首批到达核对.lock'):run(args.fetch_limit)
