"""Read all retained EDGAR submission members for candidate legal filers and preserve exact event locations."""
import csv
from collections import Counter
import gzip
import json
from pathlib import Path
import re
import sys
import tempfile
import zipfile
from center import M,V,check,guard,read,sha,external_output_lock
from evidence import save_new
from governance import WORK,PLAN,RULE
from normalize import connect
from form13_times import verify_package
from security_sources import HIST,RAW,OUT as SRC
from security_timeline import FILES,OUT as TL

SCRIPT=Path(__file__)
OUT=WORK/'发行人申报时点'/sha(SCRIPT)[:16]
PRE=HIST/'listing_reliability_filing_index.csv.gz'
FORMS=('8-A12B','8-A12B/A','CERTNAS','CERT','CERTARCA','25','25/A','25-NSE','25-NSE/A','15-12B','15-12B/A')
ITEMS=('1.03','2.01','3.01','4.02','5.01','5.03','5.06')
HEADER=('accessionNumber','form','items','filingDate','reportDate','acceptanceDateTime','primaryDocument','fileNumber')
POLICY={
'目标':'按发行人查找取得上市、变更控制人、退市及修订的原件线索，保留提交日与接收时间。',
'范围':'当前主档、SEC 证券目录和退市申报涉及的 CIK 以及历史上市可靠性索引全部相关 CIK。每个主体查全部主记录和历史附件。',
'业务边界':'表单和项目编号只定位原件。不能据此确定交易状态或历史会计主体连续。保留每份修订及同一申报号的所有主体。',
'输入':'EDGAR submissions.zip 全部相关分片、既有历史申报索引、发行人及候选证券范围。',
'输出':'CIK、原成员名、行号、受限事件、日期与接收时间、原始表单和文件位置，以及当前代码和历史更名线索。',
'判断规则':'按十位 CIK 定位原主体，按明确表单或 8-K 和修订的指定项目定位线索。缺主文件与缺历史附件分别列出。',
'核验依据':'EDGAR 原始元数据与 ZIP 校验，旧版提取结果按完整键反查。原件正文另行核对。',
'容差':'申报号、CIK、表单、原始时点和成员行号零偏差。所有源字段保持原文。',
'异常分类':'历史缺件、同申报多主体、接收时点异常、修订、发行人类别与主档代码冲突分别检查。',
'修复方法':'回读实际历史附件及原件封面，核实主体和所涉证券类别。补证前不得替换映射。',
'修复边界':'不从发行人名称、当前代码、登记日期或 CIK 相同推定证券主键及历史生效。',
'关联影响':'B03、B04、Q03、Q04、Q09、Q13、Q14、Q19、Q22。',
'独立验收':'逐分片原始字段和落盘内容双向全量比较。核对旧版全量线索及新扫描的增量。',
'失败恢复':'固定清单按 CIK 分组，分片内原子保存。恢复核验真实输入、分片范围和摘要。',
'完成条件':'全部目标 CIK 逐一登记结果，缺件单列；未读原件、上市和时点未知均不能正式使用。',
'持续维护':'EDGAR 新版重新核查缺档和新增申报，保留旧映射和用途约束。'}

def holders(db):
    cp=FILES/'区间.json'
    raw=SRC/'原始键/来源核对.json'
    cfg=read(TL/'范围.json')
    check(sha(TL/'范围.json')==read(cp)['binding'] and cfg['source']==sha(raw) and cfg['plan']==sha(PLAN),'scope')
    for p,n,t in ((cp,'master','cik'),(raw,'company','cik'),(raw,'removal','issuer_cik')):
        f=p.parent/(n+'.parquet')
        check(read(p)['files'][f.name]==sha(f),'source file')
        db.read_parquet(str(f),hive_partitioning=False).create_view(n)
    ciks={r[0] for r in db.sql('select cik from master where cik is not null union select cik from company union select issuer_cik from removal').fetchall()}
    with gzip.open(PRE,'rt',encoding='utf-8-sig',newline='') as f:
        ciks.update(r['issuer_cik'].zfill(10) for r in csv.DictReader(f))
    check(all(re.fullmatch('[0-9]{10}',c) and int(c)>0 for c in ciks),'cik lookup')
    rule=dict(version=RULE,plan=sha(PLAN),snapshot=V,program=sha(SCRIPT),policy=POLICY,scope=sha(cp),
        source=verify_package(),prior=sha(PRE),forms=list(FORMS),items=list(ITEMS),cols=list(HEADER),count=len(ciks))
    return sorted(ciks),rule

def batch(z,ciks,folder):
    issuer_path=folder/'profiles.csv'
    rows_path=folder/'filings.csv'
    counts=Counter()
    with issuer_path.open('x',newline='') as pf,rows_path.open('x',newline='') as ff:
        issuers=csv.writer(pf)
        events=csv.writer(ff)
        issuers.writerow(['cik','name','status','symbols','venues','former','members','missing','rows_checked','rows_selected'])
        events.writerow(['cik','member','ordinal',*HEADER])
        for c in ciks:
            main='CIK'+c+'.json'
            counts['issuers']+=1
            if main not in z.NameToInfo:
                issuers.writerow([c,'','ABSENT','[]','[]','[]','[]',json.dumps([main]),0,0])
                counts['missing_main']+=1
                continue
            doc=json.loads(z.read(main))
            check(int(doc['cik'])==int(c),'CIK drift')
            extra=doc['filings']['files']
            seen=[]
            missing=[]
            n=chosen=0
            for member in [main]+[r['name'] for r in extra]:
                check(member==main or re.fullmatch('CIK'+c+r'-submissions-\d+\.json',member),'member name')
                if member not in z.NameToInfo:
                    missing.append(member)
                    continue
                f=doc['filings']['recent'] if member==main else json.loads(z.read(member))
                check(all(len(f[k])==len(f['form']) for k in HEADER),'columns')
                n+=len(f['form'])
                seen.append([member,len(f['form']),z.getinfo(member).CRC])
                for j,form in enumerate(f['form']):
                    if form not in FORMS:
                        if form not in ('8-K','8-K/A'):
                            continue
                        if not set(v.strip() for v in (f['items'][j] or '').split(',')).intersection(ITEMS):
                            continue
                    events.writerow([c,member,j,*[f[k][j] for k in HEADER]])
                    chosen+=1
            check(len({r[0] for r in seen})==len(seen),'duplicate member')
            counts.update(checked=n,selected=chosen,members=len(seen),missing_history=len(missing))
            issuers.writerow([c,doc['name'],'PARTIAL' if missing else 'INDEX_READ',*[json.dumps(doc[k],ensure_ascii=False)
               for k in ('tickers','exchanges','formerNames')],json.dumps(seen),json.dumps(missing),n,chosen])
    return dict(counts)

def build(db,z,group,folder,rule):
    counts=batch(z,group,folder)
    files={}
    for t in ('profiles','filings'):
        p=folder/(t+'.csv')
        f=p.with_suffix('.parquet')
        db.execute("""copy (select * from read_csv(?,header=true,all_varchar=true,strict_mode=true,
            nullstr='__absent__',max_line_size=16000000)) to ? (format parquet,compression zstd)""",[str(p),str(f)])
        db.read_parquet(str(f),hive_partitioning=False).create_view('part',replace=True)
        with p.open(encoding='utf-8',newline='') as raw:
            rows=csv.reader(raw,strict=True)
            check(next(rows)==db.table('part').columns and Counter(map(tuple,rows))==Counter(db.sql('select * from part').fetchall()),'archive replay')
        files[f.name]=sha(f)
        p.unlink()
    save_new(folder/'回读.json',dict(rule=rule,ids=group,counts=counts,files=files))

def run(trial):
    guard(OUT,6<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    results={}
    totals=Counter()
    with connect() as db,zipfile.ZipFile(RAW/'submissions.zip') as z:
        check(len(z.NameToInfo)==len(z.filelist),'duplicate archive entries')
        ids,cfg=holders(db)
        rule=save_new(OUT/'规则.json',cfg)
        csv.field_size_limit(16000000)
        for i in range(0,len(ids),400):
            group=ids[i:i+400]
            folder=OUT/f'{i:06d}'
            if not folder.exists():
                guard(OUT,3<<30)
                with tempfile.TemporaryDirectory(dir=OUT) as tmp:
                    build(db,z,group,Path(tmp),rule)
                    Path(tmp).rename(folder)
            p=folder/'回读.json'
            d=read(p)
            check(d['rule']==rule and d['ids']==group and all(sha(folder/k)==h for k,h in d['files'].items()),'shard')
            results[folder.name]=sha(p)
            totals.update(d['counts'])
            if trial or i%4000==0:
                print(i,dict(totals),flush=True)
            if trial:
                return
        check(totals['issuers']==len(ids) and cfg['program']==sha(SCRIPT) and verify_package()==cfg['source'],'all entities')
        print(save_new(OUT/'发行人索引.json',dict(rule=rule,parts=results,counts=dict(totals),eligible=False)),dict(totals))
if __name__=='__main__':
    with external_output_lock(M/'发行人申报索引.lock'):
        check(sys.argv[1:] in ([],['--trial']),'usage')
        run('--trial' in sys.argv)
