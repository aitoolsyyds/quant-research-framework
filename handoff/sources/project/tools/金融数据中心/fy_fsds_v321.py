"""05 / C. Independently trace the archived SEC data sets, without rewriting snapshot claims."""
from fy_primary_v321 import schedule
from fy_priority_v321 import OUT as SOURCE,REPORT as PLAN,task_check,sha,read,write,record,Path,M,check,guard,external_output_lock,Counter,bind,csvfile
from security_sources import RAW
from annual_scope_v32 import subset
from collections import defaultdict
from decimal import Decimal as D
from datetime import date
from tempfile import TemporaryDirectory
from zipfile import ZipFile
import sys
CODE=Path(__file__).resolve()
OUT=SOURCE/('季包原行-'+sha(CODE)[:12])
REPORT=OUT/'核对.json'
def trace(tmp):
    task_check()
    a=schedule()
    inputs={str(PLAN):sha(PLAN)}
    by_acc={r['申报编号']:r for r in a}
    check(len(by_acc)==405,'filings')
    registry=RAW.parent/'derived/fsds_quality.json'
    bind(registry,'e164d8dcfed3b9a5bfb6a4da4c94410d48f8f415c19090ac566bdb4e59b9ac83',inputs)
    subjects={}
    tags=defaultdict(list)
    points=defaultdict(list)
    packages=0
    for item in read(registry)['packages']:
        if not item["submissions"] and item["path"].endswith("/2009q1.zip"):continue
        keys={acc.encode() for acc,r in by_acc.items() if item['first_filed']<=r['披露日'].replace('-','')<=item['last_filed']}
        if not keys:continue
        check(item['zip_integrity']=='PASS','package')
        p=(RAW/'fsds'/Path(item['path']).name).resolve()
        bind(p,item['sha256'],inputs)
        meta=Path(str(p)+'.meta.json')
        info=read(meta)
        check(info['sha256']==item['sha256'] and info['url']=='https://www.sec.gov/files/dera/data/financial-statement-data-sets/'+p.name,'meta')
        inputs[str(meta)]=sha(meta)
        with ZipFile(p) as z:
            matched=set()
            for i,x in subset(z,'sub',keys):
                acc=x['adsh']
                check(acc not in subjects,'duplicate accession')
                subjects[acc]=(p.name,info['downloaded_at_utc'],i,x)
                matched.add(acc.encode())
            if not matched:continue
            for i,x in subset(z,'pre',matched):
                if x['tag'] in ('GrossProfit','Assets') and x['inpth']=='0' and x['stmt'] in ('IS','BS'):
                    tags[x['adsh'],x['tag'],x['version']].append((i,x['stmt'],x['report'],x['line'],x['plabel']))
            for i,x in subset(z,'num',matched):
                if x['tag'] not in ('GrossProfit','Assets') or x['segments'] or x['coreg'] or not x['version'].startswith('us-gaap/'):continue
                if x['uom']!='USD' or x['qtrs']!=('4' if x['tag']=='GrossProfit' else '0') or not x['value']:continue
                if x['ddate']==subjects[x['adsh']][3]['period']:
                    points[x['adsh'],x['tag']].append((i,x['version'],D(x['value'])))
        packages+=1
        if packages%5==0:print('packages',packages,len(subjects),flush=True)
    data=['idx 代码 申报编号 优先级 原始期末 季包 季包收到 sub行 规范日期 规范差天 SEC财年 季包财年 主体数 归档实例 毛利相符 资产相符 利润表列示 资产负债表列示 结论'.split()]
    evidence=['申报编号 季包 num行 概念 标签版 规范日期 USD pre行 报表 报表号 报表行 标题'.split()]
    for r in a:
        acc=r['申报编号']
        name,stamp,no,sub=subjects.get(acc,('','','',{}))
        day=sub.get('period','')
        diff=(date.fromisoformat(day)-date.fromisoformat(r['期末'])).days if day else None
        values=[]
        shown=[]
        for k,col,stmt in [('GrossProfit','毛利USD','IS'),('Assets','资产USD','BS')]:
            hits=points[acc,k]
            values.append({x[2] for x in hits}=={D(r[col].lstrip("'"))})
            shown.append(any(any(y[1]==stmt for y in tags[acc,k,v]) for i,v,n in hits))
            for i,v,n in hits:
                for line in tags[acc,k,v] or [('',)*5]:
                    evidence.append([acc,name,i,k,v,day,str(n),*line])
        if not sub:result='缺申报'
        elif not (int(sub['cik'])==int(r['CIK']) and sub['filed']==r['披露日'].replace('-','') and sub['form']=='10-K' and
            sub['fp']=='FY' and sub['nciks']=='1' and sub['fy']==r['SEC年度']):result='主体或年度复核'
        elif not (diff==0 or (abs(diff)<=6 and date.fromisoformat(day).day>=28)):result='规范日期复核'
        elif not all(values):result='缺金额或存在差异'
        elif not all(shown):result='报表列示待查'
        else:result='原行及金额一致'
        data.append([r['idx'],r['代码'],acc,r['优先级'],r['期末'],name,stamp,no,day,diff,r['SEC年度'],sub.get('fy',''),
             sub.get('nciks',''),sub.get('instance',''),*values,*shown,result])
    check(len(data)==406 and all(len(r)==len(data[0]) for r in data),'length')
    csvfile(tmp/'季包逐份.csv',data)
    csvfile(tmp/'金额与列示.csv',evidence)
    result=dict(code=sha(CODE),inputs=inputs,files={p.name:sha(p) for p in tmp.iterdir()},packages=packages,
       summary=dict(Counter(r[-1] for r in data[1:])),formal=False,returns_read=False,
       scope='SEC 季包与 Companyfacts 同源。规范期末与原申报日期并列，偏移只作季包对照，不用于决定期间或财年。不能证明当时收到、证券资格或可交易性。')
    write(tmp/REPORT.name,result)
    if not OUT.exists():tmp.rename(OUT)
    check(read(REPORT)==result and all(sha(OUT/k)==v for k,v in result['files'].items()),'readback')
    print(REPORT,sha(REPORT),result['summary'])
if __name__=='__main__':
    guard(OUT,3<<30)
    if sys.argv[1:]==['--register']:
        with external_output_lock(M/'V3.2.lock'):
            task_check()
            x=read(REPORT)
            check(x['code']==sha(CODE) and all(sha(Path(k))==h for k,h in x['inputs'].items()) and all(sha(OUT/k)==h for k,h in x['files'].items()),'inputs')
            record('05',REPORT)
            print(sha(REPORT))
    else:
        with external_output_lock(M/'V3.2历史年报原行.lock'),TemporaryDirectory(dir=SOURCE) as td:trace(Path(td))
