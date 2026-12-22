"""Retrieve originals only for nonidentical asset claims that reached a historical denominator."""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import re
import time
from urllib.error import URLError

from center import M,V,guard,external_output_lock,read,sha,check,now
from evidence import save_new
from governance import PLAN,RULE,WORK
from normalize import connect
from fiscal_amount_impact import OUT as I
from fiscal_context import OUT as C
from fiscal_link import OUT as L
from fiscal_scale import OUT as S,POLICY as P
from form13_direct import RAW
from filing_history import fetch

SCRIPT=Path(__file__)
OUT=WORK/'实际分母申报原文'/sha(SCRIPT)[:16]
POLICY=dict(P,目标='核对所有存在币种或金额差异且实际进入历史分母的申报主文档，供上下文独立复核。',
 范围='旧毛利资产有值分母对应的全部候选申报。每个申报号只读取一次，保留多月引用。',
 输入='冲突与实际分母的交集、SEC 主体申报定位、主文件、已有原件归档。',输出='逐申报原件、长度、哈希、来源、对应月份与覆盖。未取到的明确保留。',
 判断规则='按 CIK、原申报号、报告期、提交日及主文件定位。已有可靠原件按摘要复用。正文中出现标签不代表资产已核对。',
 业务边界='未核实附件、合并范围、主体及单位前只登记原件。40-F 主文件可能仅为封面。',
 独立验收='复查原始字节与回执，反查全部实际分母唯一归属。复用档案和新增来源分别统计。',完成条件='主文档逐件登记，仍需检查正文及原表金额、单位、补充及修订，不授予资格。')

def tasks():
    prior=read(I/'回查/回读.json')
    report=read(C/'分歧/回读.json')
    check(sha(I/'回查/回读.json')==read(C/'范围.json')['screen'] and report['binding']==sha(C/'范围.json')
        and all(sha(C/'分歧'/k)==v for k,v in report['files'].items()) and
        all(sha(I/'回查'/k)==v for k,v in prior['files'].items()),'scope')
    check(sha(L/'依据.json')==read(I/'范围.json')['binding'] and sha(I/'回查/回读.json')==read(S/'范围.json')['origin'] and
          sha(S/'范围.json')==read(S/'单位与原件.json')['rule'],'original locations')
    sec=read(L/'依据.json')['sec']
    check(all(sha(Path(k))==v for k,v in sec.items()),'SEC index')
    known={j['accession']:j for j in read(S/'单位与原件.json')['evidence']}
    with connect() as d:
        d.read_parquet(str(C/'分歧/实际分母.parquet')).create_view('impact')
        d.read_parquet(str(I/'回查/关联变化.parquet')).create_view('assets')
        d.read_parquet(list(sec)).create_view('sec')
        cur=d.execute("""select a.ticker,a.cik,a.possible_id as accession,a.reportperiod,a.date,s.form,s.primaryDocument as document,
             a.assets,a.amount,a.currency,a.unit,a.result,i.idx,a.security_id,a.pack,a.num_line,
             list(i.observation_date order by i.observation_date) as months
             from assets a join impact i on a.security_id=i.security_id and a.ordinal=i.idx and a.possible_id=i.possible_id
             join sec s on s.cik=a.cik and s.accessionNumber=a.possible_id and s.filingDate=a.date and s.reportDate=a.reportperiod
             group by all order by a.date desc,a.possible_id""")
        records=[dict(zip([q[0] for q in cur.description],v)) for v in cur.fetchall()]
    cases={row['accession']:row for row in records}
    check(len(cases)==len(records)==prior['results']['selected']['filings'] and
         sum(len(i['months']) for i in records)==prior['results']['selected']['observations'],'population')
    for acc,i in cases.items():
        path=str(int(i['cik']))+'/'+acc.replace('-','')+'/'+i['document']
        check(re.fullmatch(r'\d+/\d{18}/[\w.-]+\.htm',path),'document path')
        i['url']='https://www.sec.gov/Archives/edgar/data/'+path
        i['relative']=path
        if acc in known:
            row=known[acc]
            check(row['url']==i['url'] and row['dates']==i['months'] and sha(Path(row['source']))==row['sha256'],'original')
            i['legacy']=dict(path=row['source'],sha256=row['sha256'])
    return dict(policy=POLICY,program=sha(SCRIPT),fetcher=sha(SCRIPT.with_name('filing_history.py')),plan=sha(PLAN),
       version=RULE,snapshot=V,scale=sha(S/'单位与原件.json'),prior=sha(C/'分歧/回读.json'),jobs=cases)

def validate(row):
    legacy=row.get('legacy')
    if legacy:
        path=Path(legacy['path'])
        expected=legacy['sha256']
        pointer=None
    else:
        path=RAW/row['relative']
        ref=path.with_suffix('.htm.json')
        meta=read(ref)
        check(meta['url']==row['url'] and meta['bytes']==path.stat().st_size,'metadata')
        expected=meta['sha256']
        pointer=sha(ref)
    check(sha(path)==expected and path.stat().st_size>2000,'size and digest')
    raw=path.read_bytes().lower()
    check(b'<html' in raw and b'</html' in raw and b'request rate threshold' not in raw,'not a primary HTML document')
    return dict(source=str(path),sha256=expected,metadata=pointer,legacy=bool(legacy),size=len(raw),
                inline=b'ix:nonfraction' in raw,eligible=False)

def run(limit):
    guard(OUT,4<<30)
    dest=OUT/'逐件'
    dest.mkdir(parents=True,exist_ok=True)
    cfg=tasks()
    key=save_new(OUT/'范围.json',cfg)
    proofs={}
    counts=Counter()
    calls=errors=0
    for acc,row in cfg['jobs'].items():
        ref=dest/(acc+'.json')
        source=RAW/row['relative']
        if 'legacy' not in row and not source.exists():
            check(not ref.exists() and not source.with_suffix('.htm.json').exists() and not source.with_suffix('.part').exists(),'incomplete file')
            if calls>=limit:
                continue
            guard(source,4<<30)
            calls+=1
            time.sleep(1.1)
            try:
                fetch(row['relative'])
            except (URLError,ConnectionError,TimeoutError,ValueError) as ex:
                status=getattr(ex,'code',None)
                retry=getattr(ex,'headers',{}).get('Retry-After')
                save_new(OUT/(acc+'-failed-'+str(time.time_ns())+'.json'),dict(rule=key,acc=acc,
                   at=now(),error=type(ex).__name__,http=status,retry=retry))
                errors+=1
                if status in (401,403,429) or retry or errors>=3 or isinstance(ex,ValueError):
                    raise
                continue
        original=validate(row)
        check(sha(SCRIPT)==cfg['program'],'program changed')
        proofs[acc]=save_new(ref,dict(binding=key,accession=acc,original=original))
        counts['legacy' if original['legacy'] else 'central']+=1
        counts['inline']+=int(original['inline'])
        counts['months']+=len(row['months'])
    tag=hashlib.sha256(json.dumps(proofs,sort_keys=True).encode()).hexdigest()[:16]
    print(save_new(OUT/('原件覆盖-'+tag+'.json'),dict(binding=key,receipts=proofs,counts=dict(counts),
       missing=sorted(set(cfg['jobs'])-set(proofs)),eligible=False)),len(proofs),dict(counts),calls,errors)

if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--fetch-limit',type=int,default=0)
    with external_output_lock(M/'分母申报原文.lock'):
        run(p.parse_args().fetch_limit)
