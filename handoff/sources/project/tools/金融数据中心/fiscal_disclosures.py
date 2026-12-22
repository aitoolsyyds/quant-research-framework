"""Reopen every registered SEC submissions member and retain statement locators without changing acceptance times."""
import csv
from collections import Counter
import json
from pathlib import Path
import sys
import tempfile
import zipfile

from center import guard,external_output_lock,read,check,sha,M,V
from evidence import save_new
from governance import PLAN,WORK,RULE
from normalize import connect
from event_revision import OUT as SUP,HEADER,COLUMNS,settings
from sec_snapshot import PACKAGE
from fiscal_headers import GUIDE

SCRIPT=Path(__file__)
OUT=WORK/'财报历史申报定位'/sha(SCRIPT)[:16]
FORMS='10-Q 10-K 10-K405 10QSB 10KSB 10KSB40 10-KSB 10-QSB 10KT405 10-KT 10-QT 20-F 40-F'.split()
SELECT={k+s for k in FORMS for s in ('','/A')}
POLICY=dict(GUIDE,目标='复查现有 SEC 发行人范围全部历史申报，定位定期报表和修订的接收时间及所属期间。',
 范围='按第二份 SEC 归档所有已登记发行人、成员逐行检查。保留美国定期、过渡期、历史表单和境外年报，其他表单按表单代码计数。',
 业务边界='此集合不能证明所有证券已匹配。6-K、8-K、补充通知、注册声明及基金申报等不能机械视为定期报表。',
 判断规则='源行按主体、成员及从零起始的原始行号保留，主体和申报号复合键重复另计，不折叠不同期间及修订。',
 输入='冻结 SEC 新版历史包、全部原始成员位置及逐表单计数。',输出='可回查的表单定位、期间、原登记日、原接收时点及原始行号。',
 容差='ZIP 校验、成员、数量和原始字段精确匹配。',独立验收='Parquet 对 CSV 全字段多重集合核对，分母按原 ZIP 成员行数和前序清单逐表单反查。',
 完成条件='所有登记成员及主体数核实，原始表单数量及入选定位数全部对账，不赋予可用资格。',
 失败恢复='分片原子保存，恢复时核对输入、程序及已完成分片。')

def extract(folder,db,z,meta,key,reference):
    guard(folder,2<<30)
    counts=Counter()
    forms=Counter()
    src=folder/'rows.csv'
    people=set()
    with src.open('x',encoding='utf-8',newline='') as stream:
        writer=csv.writer(stream)
        writer.writerow(COLUMNS)
        for cik,member,n,crc in meta['locations']:
            people.add(cik)
            if n is None:
                check(member not in z.NameToInfo,'unexpected missing member')
                counts['missing']+=1
                continue
            check(member.startswith('CIK'+cik) and z.getinfo(member).CRC==crc,'member name or CRC')
            obj=json.loads(z.read(member))
            if 'filings' in obj:
                check(int(obj['cik'])==int(cik) and member=='CIK'+cik+'.json','identity')
                obj=obj['filings']['recent']
            check(all(len(obj[col])==n for col in HEADER),'column alignment')
            counts.update(members=1,checked=n)
            forms.update(obj['form'])
            for pos,form in enumerate(obj['form']):
                if form in SELECT:
                    writer.writerow([cik,member,pos,*[obj[k][pos] for k in HEADER]])
                    counts['selected']+=1
    check(sorted(people)==sorted(meta['ids']),'scope')
    counts['issuers']=len(people)
    p=folder/'定期申报.parquet'
    db.execute("""copy (select * from read_csv(?,header=true,all_varchar=true,strict_mode=true,nullstr='__missing__'))
         to ? (format parquet,compression zstd)""",[str(src),str(p)])
    records=db.read_parquet(str(p))
    with src.open('r',encoding='utf-8',newline='') as stream:
        original=csv.reader(stream,strict=True)
        check(next(original)==records.columns==COLUMNS and Counter(map(tuple,original))==Counter(records.fetchall()),'round trip')
    src.unlink()
    save_new(folder/'回读.json',dict(binding=key,source=reference,counts=dict(counts),forms=dict(forms),file=sha(p)))

def run(trial):
    guard(OUT,3<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    base=SUP/'新包'
    prior=read(base/'汇总.json')
    batches,cfg=settings(True)
    check(read(base/'范围.json')==cfg and sha(base/'范围.json')==prior['rule'] and
          set(prior['parts'])==set(batches),'source inventory')
    rule=save_new(OUT/'范围.json',dict(plan=sha(PLAN),version=RULE,snapshot=V,program=sha(SCRIPT),policy=POLICY,
        raw=cfg['archive'],summary=sha(base/'汇总.json'),forms=sorted(SELECT),fields=COLUMNS))
    totals,forms=Counter(),Counter()
    parts={}
    with connect() as db,zipfile.ZipFile(PACKAGE) as z:
        keys=sorted(batches)
        for group in ([keys[0],keys[-1]] if trial else keys):
            src=base/group/'回读.json'
            check(sha(src)==prior['parts'][group],'source')
            dest=OUT/group
            if not dest.exists():
                with tempfile.TemporaryDirectory(dir=OUT) as root:
                    path=Path(root)/group
                    path.mkdir()
                    extract(path,db,z,read(src),rule,sha(src))
                    path.rename(dest)
            proof=read(dest/'回读.json')
            check(proof['source']==sha(src) and proof['binding']==rule and
                  sha(dest/'定期申报.parquet')==proof['file'],'partition')
            parts[group]=sha(dest/'回读.json')
            totals.update(proof['counts'])
            forms.update(proof['forms'])
            if len(parts)%15==0:
                print(len(parts),totals['checked'],flush=True)
        if trial:
            print(totals)
            return
        check(all(totals[k]==prior['counts'][k] for k in ['checked','issuers','members']) and
           dict(forms)==prior['forms'] and totals['selected']==sum(forms[k] for k in SELECT),'population')
        db.read_parquet([str(OUT/g/'定期申报.parquet') for g in keys]).create_view('allrows')
        n,positions,identities,missing,amended=db.execute("""select count(*),count(distinct(cik,member,ordinal)),
             count(distinct(cik,accessionNumber)),countif(try_cast(reportDate as date) is null),
             countif(ends_with(form,'/A')) from allrows""").fetchone()
        check(n==positions==totals['selected'] and sha(SCRIPT)==read(OUT/'范围.json')['program'],'locators')
    totals.update(repeated=n-identities,no_period=missing,amendments=amended)
    print(save_new(OUT/'申报汇总.json',dict(rule=rule,parts=parts,counts=dict(totals),forms=dict(forms),eligible=False)),totals)

if __name__=='__main__':
    with external_output_lock(M/'财报申报定位.lock'):
        run('--trial' in sys.argv)
