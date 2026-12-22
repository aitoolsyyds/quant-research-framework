"""Explain unlinked SEC NUM rows without rewriting the FSDS package."""
from collections import Counter,defaultdict
from decimal import Decimal
import csv
import io
import json
from pathlib import Path
import zipfile
from center import M,V,guard,external_output_lock,read,sha,check
from evidence import save_new
from governance import WORK,PLAN,RULE
from normalize import connect
from fiscal_numeric import OUT as NUM,POLICY as P,context
from fiscal_numeric_audit import OUT as AUD
from fiscal_link import OUT as LINK
from fiscal_amounts import OUT as AM
from vintages import source,digest
from security_sources import RAW

SCRIPT=Path(__file__)
OUT=WORK/'季度申报关联缺口'/sha(SCRIPT)[:16]
POLICY=dict(P,目标='查季度包中缺 SUB 主记录的 NUM 申报号，核对 SEC 历史索引和 Companyfacts，并定位受影响的财务记录。',
 范围='所有季度被独立识别为缺少申报号的明细，按原行保留。只比较三项时点余额的同申报、同单位、同主体、同期间和同版本范围。',
 判断规则='先核包内和跨包缺口，再按历史申报号寻找发行人、表单及登记日。证据不足时保持缺口，不合并相近日期。',
 输出='原 ZIP 摘要、申报号及缺失明细的全部行号，主体、日期、原始标签与金额核对、原供应商记录影响。',
 独立验收='与全期 CSV 逐行回读的分母、申报位置、Companyfacts 与原始金额逐项比对，并验证无重复。',修复边界='补充关联线索不覆盖季度包，不转写正式数据。所有 SEC 资料同源。')
MAPPING={'Assets':'assets','Liabilities':'liabilities','StockholdersEquity':'equity'}

def run():
    guard(OUT)
    OUT.mkdir(parents=True,exist_ok=True)
    cfg=context()
    summary=read(NUM/'金额原件.json')
    review=read(AUD/'独立复核.json')
    check(review['counts']==summary['counts'] and read(NUM/'范围.json')==cfg and review['source']==sha(NUM/'金额原件.json'),'coverage')
    sec=read(LINK/'依据.json')['sec']
    check(all(sha(Path(k))==v for k,v in sec.items()),'SEC parts')
    amounts=read(AM/'逐键汇总.json')
    paths=[]
    for y,h in amounts['parts'].items():
        f=AM/y/'金额.parquet'
        check(sha(f.parent/'回读.json')==h and sha(f)==read(f.parent/'回读.json')['values'],'diagnoses')
        paths.append(str(f))
    rule=save_new(OUT/'范围.json',dict(plan=sha(PLAN),snapshot=V,version=RULE,program=sha(SCRIPT),policy=POLICY,
       amounts=sha(AM/'逐键汇总.json'),audit=sha(AUD/'独立复核.json'),scope=sha(LINK/'依据.json'),facts=digest(source)))
    missing=defaultdict(list)
    related=defaultdict(list)
    packages={}
    with connect() as d:
        d.read_parquet(paths).create_view('amounts')
        d.read_parquet(list(sec)).create_view('filings')
        ids=set()
        for name,h in summary['parts'].items():
            key=name[:-4]
            path=NUM/key/'回读.json'
            audit=AUD/(key+'.json')
            check(sha(path)==h and sha(audit)==review['parts'][name] and read(audit)['part']==h,'package')
            filers=path.parent/'filers.parquet'
            check(sha(filers)==read(path)['files']['filers.parquet'],'filers')
            subjects={a for a, in d.execute('select adsh from read_parquet(?)',[str(filers)]).fetchall()}
            check(not subjects.intersection(ids),'conflict')
            ids.update(subjects)
            expected=read(path)['counts']['unlinked']
            if not expected:
                continue
            file=RAW/'fsds'/name
            check(sha(file)==cfg['sources'][name]['sha256'],'ZIP')
            n=0
            with zipfile.ZipFile(file) as z,z.open('num.txt') as raw,io.TextIOWrapper(raw,encoding='utf8',newline='') as f:
                rows=csv.DictReader(f,dialect='excel-tab',strict=True)
                for pos,r in enumerate(rows,2):
                    a=r['adsh']
                    if a in subjects:
                        continue
                    n+=1
                    check(packages.setdefault(a,name)==name,'multiple origins')
                    missing[a].append(pos)
                    if r['tag'] in MAPPING and r['qtrs']=='0' and r['version'].startswith('us-gaap/') and r['uom']=='USD' and not r['segments'] and not r['coreg']:
                        related[a].append([pos,r['ddate'],r['tag'],r['value']])
            check(n==expected,'missing census')
        check(sum(map(len,missing.values()))==summary['counts']['unlinked'] and not ids.intersection(missing),'orphan denominator')
        cases={}
        stats=Counter()
        with zipfile.ZipFile(source) as facts:
            for a,lines in sorted(missing.items()):
                found=d.execute("""select distinct cik,form,reportDate,filingDate,acceptanceDateTime,primaryDocument,member,ordinal
                        from filings where accessionNumber=?""",[a]).fetchall()
                check(len(found)==1,'issuer ambiguous')
                cik,form,period,filed,stamp,name,member,index=found[0]
                raw=json.loads(facts.read('CIK'+cik+'.json'),parse_float=Decimal)
                check(int(raw['cik'])==int(cik),'issuer mismatch')
                out={}
                for tag,col in MAPPING.items():
                    quarter=[(n,v) for n,day,k,v in related[a] if k==tag and day==period.replace('-','')]
                    company=[str(x['val']) for x in raw['facts']['us-gaap'].get(tag,{}).get('units',{}).get('USD',[])
                       if x['accn']==a and x['filed']==filed and x['end']==period and x['form']==form and not x.get('start')]
                    good=len(quarter)==len(company)==1 and bool(quarter[0][1]) and Decimal(quarter[0][1])==Decimal(company[0])
                    stats['reconciled_fields' if good else 'unconfirmed_fields']+=1
                    rows=d.execute("""select ticker,dimension,original,currency,result from amounts where possible_id=?
                       and cik=? and date=? and reportperiod=? and field=? order by ticker,dimension""",[a,cik,filed,period,col]).fetchall()
                    comparison=[]
                    for symbol,dim,value,unit,status in rows:
                        check(status=='NO_FSDS','prior status')
                        agrees=good and unit=='USD' and bool(value) and Decimal(value)==Decimal(company[0])
                        stats['same_amount' if agrees else 'vendor_review']+=1
                        comparison.append([symbol,dim,value,unit,agrees])
                    out[col]=dict(tag=tag,source_lines=[list(t) for t in quarter],companyfacts=company,match=good,vendor=comparison)
                cases[a]=dict(package=packages[a],lines=lines,issuer=cik,form=form,period=period,filed=filed,stamp=stamp,
                           document=name,member=member,index=index,comparison=out,eligible=False)
                stats['source_lines']+=len(lines)
    print(save_new(OUT/'缺口追溯.json',dict(rule=rule,counts=dict(stats),cases=cases,eligible=False)),dict(stats),len(cases))

if __name__=='__main__':
    with external_output_lock(M/'季度缺口回查.lock'):
        run()
