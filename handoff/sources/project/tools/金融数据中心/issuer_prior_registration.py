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

from issuer_disputed_presentation import REPORT as PRE
from issuer_disputed_balance import REPORT as BAL
from issuer_disputed_sources import ROOT,source_file
from issuer_period_roll import TIME
from filing_history import fetch
import argparse
DEST=OUT/'同月前版来源'
REPORT=DEST/'登记与申报.json'
POLICY=dict(BASE,目标='给八组同月出现多个实际期末的报表单独建立先前披露证据，核查正式申报和注册报表的区别。',
 输入='两次SEC申报目录、同月早期及正式披露候选、冻结的模型日期和研究原行。',
 范围='八组原行及全部同日申报。按主体、日期查全，将S-1系列和招股书424B4纳入原件回读。保留其余表单。',
 判断规则='同一CIK没有证明永续证券关系。只有同一主体两版索引、同日申报与原件内容一致才列明依据。审批及上传日不当成实际公开时间。',
 输出='同日逐件索引与两版来源定位，主件路径和摘要。重跑优先本地回读。',
 业务边界='仅核实早期版本及其引用关系。禁止合并原版本或填入未知时点。',
 失败恢复='无参只读，主件缺失不写完整回执。指定取件上限后才发出公开请求，拒绝或故障停止。',
 独立验收='按两版原始目录逐件对照，复查表单期间、金额和所有实际版本影响。')
def init(db):
    pins={}
    db.execute("set timezone='UTC'")
    for r,h,views in [(PRE,'a41ff9f77af946c6b8ad8e1a7a2f8bed199d8927019d6f16ec7f1cb6ba5714c9',{'ledger':'逐键结论','pos':'实际引用','months':'月度范围'}),
       (BAL,'3390a87b04efaa2d111f2c1b776ccb2e98649659971f15cb6dcb1eef251274cd',{'ver':'原行与前版','effects':'日期影响','collision':'模拟冲突'})]:
        check(sha(r)==h,'范围');pins[str(r)]=h
        for k,f in views.items():
            p=r.parent/(f+'.parquet')
            check(sha(p)==read(r)['files'][p.name],'明细');pins[str(p)]=sha(p)
            db.read_parquet(str(p)).create_view(k)
    return pins
def build(db,pins,n):
    check(sha(TIME)=='cde5a1ed9bf97cc2de1d7519987c1ab33cb97706d9731ebe34ddc99c66341f71','索引凭据')
    pins[str(TIME)]=sha(TIME)
    archives={k:h for k,h in read(TIME)['source'].items() if k.endswith('/submissions.zip')}
    check(len(archives)==2,'两版')
    versions=db.execute("""select company,prior_filed,prior_idx,idx from ver where prior_idx is not null order by company""").fetchall()
    check(len(versions)==8,'先前申报')
    pairs=[]
    for pack,h in sorted(archives.items()):
        check(sha(Path(pack))==h,'原件');pins[pack]=h
        with ZipFile(pack) as z:
            for company,dt,idx,newer in versions:
                member=f'CIK{company}.json'
                obj=json.loads(z.read(member))
                check(str(obj['cik']).zfill(10)==company,'主体')
                for name in [member]+[f['name'] for f in obj['filings']['files']]:
                    check(name.startswith('CIK'+company),'历史主体')
                    ds=obj['filings']['recent'] if name==member else json.loads(z.read(name))
                    for i,day in enumerate(ds['filingDate']):
                        if day!=dt:continue
                        form,rp,acc,stamp,primary=(ds[k][i] for k in ['form','reportDate','accessionNumber','acceptanceDateTime','primaryDocument'])
                        rel=f"{int(company)}/{acc.replace('-','')}/{primary}"
                        pairs.append((h,name,i,company,day,idx,newer,form,rp,acc,stamp,rel,form in ('S-1','S-1/A','424B4'),False))
    db.execute("""create temp table versions0(pack varchar,member0 varchar,position0 int,company varchar,day0 varchar,
        prior_idx bigint,idx bigint,kind varchar,period0 varchar,acc varchar,received varchar,rel varchar,wanted boolean,eligible boolean)""")
    db.executemany("insert into versions0 values (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",pairs)
    q=db.execute
    check(not q("""select acc from versions0 group by company,day0,prior_idx,idx,kind,period0,acc,received,rel
         having count(*)<>2 or count(distinct pack)<>2""").fetchall(),'版本不一致')
    q("""create temp table pick as select distinct company,day0,prior_idx,idx,kind,period0,acc,received,rel,eligible
         from versions0 where wanted""")
    check(q('select count(*),count(distinct prior_idx),count(distinct rel) from pick').fetchall()==[(9,8,9)],'注册文件')
    for rel, in q('select rel from pick order by 1').fetchall():
        check(re.fullmatch(r'\d+/\d{18}/[\w.-]+\.htm',rel),'文件名')
        if not source_file(rel) and n>0:fetch(rel);n-=1
        check(source_file(rel) is not None,'未取件 '+rel)
        for p in source_file(rel):pins[str(p)]=sha(p)
    return dict(entries=len(pairs),selected=9,pairs=8)
def run(n):
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=build(db,pins,n)
        files=persist(db,Path(tmp),[('同日全件','versions0','prior_idx,acc,pack'),('注册文件','pick','prior_idx,acc')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    a=argparse.ArgumentParser();a.add_argument('--fetch-limit',type=int,default=0)
    with external_output_lock(M/'首批到达核对.lock'):run(a.parse_args().fetch_limit)
