"""Index candidate event disclosures from each retained issuer submission, including historical members."""
import csv
import json
from collections import Counter
from pathlib import Path
import sys
import tempfile
import zipfile

from center import V,M,check,guard,external_output_lock,read,sha
from evidence import save_new
from governance import RULE,PLAN,WORK
from issuer_evidence import HEADER,OUT as ISSUERS
from issuer_scope import OUT as EXT
from form13_times import verify_package
from normalize import connect

SCRIPT=Path(__file__)
OUT=WORK/'公司事件独立申报'/sha(SCRIPT)[:16]
POLICY={
'目标':'按 SEC 归档原始申报记录独立构建可对照的事件线索。保留原始项目、修订和关联时点。',
'范围':'证券及发行人已登记主体和全部历史附件。遍历每份申报，单列表单频数及目标表单。',
'业务边界':'同一 CIK 下含申报方和标的方。同日可能多次申报。原件、证券适用性及首次可得时间须另核。',
'输入':'SEC submissions.zip 原件，发行人索引、合并范围、主体成员及历史档案清单。',
'输出':'按分片存申报号、表单、项目、申报日、接收时间、报告日、源成员与行号。未证实的供应商可得时间留空。',
'判断规则':'筛选全部 8-K 系列、13D、13G、TO 和历史要约表单、迟报通知。保留原始表单拼法。其他表单按种类计数。',
'核验依据':'https://www.sec.gov/search-filings/edgar-application-programming-interfaces 及归档列数组与 ZIP CRC。',
'容差':'每个主体、成员、实际行数、源文本及行序号应逐项相同。保留空字段。',
'异常分类':'原件缺失、历史卷缺失、重复成员、字段列数异常、时点缺失和无法映射的项目分开记录。',
'修复方法':'按来源快照定位原件、核实正文、修订、申报主体与标的身份，重跑受影响分片。',
'修复边界':'不以提交日替代交易发生时间，不改供应商数据，不推断证券唯一归属。',
'关联影响':'D008、Q09、Q14、Q19、Q21、Q22 及后续主体关系和财务可得性。',
'独立验收':'成员数与旧独立索引比对。源位置按列数组读入并与 Parquet 排序回放逐项比对，另验原件与供应商双向差集。',
'失败恢复':'分片绑定源、程序、规则与成员，原子保存，复用时逐个核对摘要和计数。',
'完成条件':'已纳入的主体和成员逐条计数，目标记录无损回读。未证实覆盖和历史归属继续限制用途。',
'持续维护':'新 SEC 包及新增表单另建版本。重审新增、修改和删除相关申报及所有受影响日期。'}
COLUMNS=['cik','member','ordinal',*HEADER]

def candidate(form):
    label=form.replace(' ','').replace('-','')
    return label.startswith(('8K','SC13D','SC13G','SCHEDULE13D','SCHEDULE13G','SCTO',
        'SC14D','SC13E','SC14F','NT10','NT20','NT11','NTN','NT15','NT8','NTF','NTABS','NTSD','NTX'))

def context():
    base=ISSUERS/'发行人索引.json'
    ext=EXT/'合并范围.json'
    package=verify_package()
    check(read(ISSUERS/'规则.json')['source']==package and read(EXT/'范围.json')['index']==sha(base),'scope binding')
    batches={}
    seen=set()
    for prefix,path,rule in [('main',base,'规则.json'),('extra',ext,'范围.json')]:
        prior=read(path)
        check(prior['rule']==sha(path.parent/rule) and read(path.parent/rule)['plan']==sha(PLAN),'issuer dataset')
        for name,h in prior['parts'].items():
            cp=path.parent/name/'回读.json'
            o=read(cp)
            check(sha(cp)==h and o['rule']==prior['rule'] and not seen.intersection(o['ids']),'subject drift')
            check(sha(cp.parent/'profiles.parquet')==o['files']['profiles.parquet'],'member drift')
            seen.update(o['ids'])
            batches[prefix+name]=cp
    check(len(seen)==read(ext)['all_counts']['issuers'],'issuer coverage')
    return batches,dict(version=RULE,snapshot=V,plan=sha(PLAN),program=sha(SCRIPT),source=package,policy=POLICY,
         primary=sha(base),extra=sha(ext),counts=read(ext)['all_counts'],columns=COLUMNS)

def extract(db,z,cp,folder,rule):
    profiles=db.execute("select cik,members,missing,rows_checked from read_parquet(?) order by cik",
                        [str(cp.parent/'profiles.parquet')]).fetchall()
    check([r[0] for r in profiles]==read(cp)['ids'],'profile scope')
    groups=Counter()
    counts=Counter()
    out=folder/'source.csv'
    records=[]
    with out.open('x',encoding='utf-8',newline='') as f:
        writer=csv.writer(f)
        writer.writerow(COLUMNS)
        for cik,members,absent,n in profiles:
            counts['issuers']+=1
            main='CIK'+cik+'.json'
            if main not in z.NameToInfo:
                check(json.loads(absent)==[main] and not int(n),'absent subject')
                counts['absent']+=1
                continue
            obj=json.loads(z.read(main))
            check(int(obj['cik'])==int(cik),'wrong CIK')
            files=[main]+[row['name'] for row in obj['filings']['files']]
            check([m for m in files if m not in z.NameToInfo]==json.loads(absent),'absent history')
            counts['missing']+=len(json.loads(absent))
            expected=[]
            for m in files:
                if m not in z.NameToInfo:
                    continue
                data=obj['filings']['recent'] if m==main else json.loads(z.read(m))
                size=len(data['form'])
                check(all(len(data[k])==size for k in HEADER),'inconsistent SEC arrays')
                expected.append([m,size,z.getinfo(m).CRC])
                counts.update(checked=size,members=1)
                groups.update(data['form'])
                for i,form in enumerate(data['form']):
                    if candidate(form):
                        writer.writerow([cik,m,i,*[data[k][i] for k in HEADER]])
                # Replay from the original arrays in source order without using CSV conversion.
                columns=[data[k] for k in HEADER]
                for i,row in enumerate(zip(*columns)):
                    if candidate(row[1]):
                        records.append((cik,m,str(i),*('' if v is None else str(v) for v in row)))
            check(expected==json.loads(members) and sum(e[1] for e in expected)==int(n),'member census')
    counts['selected']=len(records)
    target=folder/'events.parquet'
    db.execute("""copy (select * from read_csv(?,all_varchar=true,header=true,strict_mode=true,nullstr='__absent__'))
                  to ? (format parquet,compression zstd)""",[str(out),str(target)])
    table=db.read_parquet(str(target),hive_partitioning=False)
    check(table.columns==COLUMNS and sorted(table.fetchall())==sorted(records),'member positions')
    check(counts['checked']==sum(groups.values())==read(cp)['counts']['checked']
        and sum(v for k,v in groups.items() if candidate(k))==len(records),'form counts')
    out.unlink()
    save_new(folder/'回读.json',dict(rule=rule,prior=sha(cp),source=sha(target),counts=dict(counts),forms=dict(groups)))

def run(trial):
    guard(OUT,5<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    batches,cfg=context()
    rule=save_new(OUT/'范围.json',cfg)
    parts={}
    counts=Counter()
    forms=Counter()
    tests={list(batches)[0],list(batches)[-1]}
    tests.update(k for k,p in batches.items() if '0000320193' in read(p)['ids'])
    with zipfile.ZipFile(cfg['source']['path']) as z,connect() as db:
        check(len(z.NameToInfo)==len(z.filelist),'duplicate entries')
        for k,cp in batches.items():
            if trial and k not in tests:
                continue
            dest=OUT/k
            if not dest.exists():
                guard(OUT,3<<30)
                with tempfile.TemporaryDirectory(dir=OUT) as tmp:
                    extract(db,z,cp,Path(tmp),rule)
                    Path(tmp).rename(dest)
            ref=dest/'回读.json'
            result=read(ref)
            check(result['rule']==rule and result['prior']==sha(cp) and result['source']==sha(dest/'events.parquet'),'stored event part')
            parts[k]=sha(ref)
            counts.update(result['counts'])
            forms.update(result['forms'])
            if trial or len(parts)%15==0:
                print(k,dict(counts),flush=True)
    if trial:
        return
    check(all(counts[k]==cfg['counts'][k] for k in ('issuers','members','checked')) and set(parts)==set(batches)
        and cfg['program']==sha(SCRIPT) and cfg['source']==verify_package(),'full scope')
    print(save_new(OUT/'事件源.json',dict(rule=rule,counts=dict(counts),parts=parts,forms=dict(forms),eligible=False)),dict(counts))

if __name__=='__main__':
    with external_output_lock(M/'申报事件提取.lock'):
        check(sys.argv[1:] in ([],['--trial']),'usage')
        run('--trial' in sys.argv)
