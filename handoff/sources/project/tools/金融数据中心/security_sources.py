"""Validate retained Nasdaq Form 25 documents against the EDGAR filing index, not trading eligibility."""
import csv
from collections import Counter
from datetime import datetime,timezone
import hashlib
import json
from pathlib import Path
import re
import tempfile
from xml.etree import ElementTree as ET
import zipfile

from center import M,V,read,sha,guard,check,external_output_lock
from evidence import save_new
from governance import WORK,PLAN,RULE
from normalize import connect

SCRIPT=Path(__file__)
OUT=WORK/'证券身份独立来源'/sha(SCRIPT)[:16]
BRANCH=Path('因子研究与量化选股/研究数据/纳斯达克免费数据获取_2026-11-30').resolve()
RAW=BRANCH/'raw'
HIST=BRANCH/'derived'
NASDAQ='0001354457'
TABLES=('nasdaqlisted.txt','otherlisted.txt','company_tickers_exchange.json','submissions.zip')
RULES={
'目标':'核对纳斯达克退市通知、交易所目录和 SEC 发行人快照，保留同主体多类别及修订。',
'范围':'本地交易所申报主体的全部 25-NSE 及修订、两个证券目录和 SEC 同轮公司证券目录，不缩至当前上市者。',
'业务边界':'申报号和类别是原件证据。退市通知、签署日和接收时间均不自动等于最后交易日或生效日。快照不外推。',
'输入':'原始 XML 或完整申报附件、EDGAR 归档及索引、本地历史观察清单、交易所快照和元数据。',
'输出':'原件摘要、逐个申报号的发行人及类别、原始时区和 UTC、目录完整键、受限信息和未取得日期。',
'判断规则':'从完整归档独立重建申报分母。按申报号、主体、类别、签署、接收、提交和表单逐项查异。测试证券单列。',
'核验依据':'https://www.sec.gov/files/form25.pdf 及 https://www.nasdaqtrader.com/Trader.aspx?id=SymbolDirDefs 和本地原件。',
'容差':'标识符和日期零容差。XML 实体按解析后文本对照。接受时间须带时区。',
'异常分类':'无原件、索引冲突、同一发行人多证券、修订、无证券代码、无生效日期、测试证券分开。',
'修复方法':'核原版、修订、证券类别、交易所停复牌及结算证据。先保留原标签，不按日期接近自动认领。',
'修复边界':'不按 CIK 或名称拼接历史，不推算缺日期，不向当前代码传递退市收益。',
'关联影响':'Q03、Q04、Q09、Q14、Q19、Q22、B03 和 B04。',
'独立验收':'重建全部 EDGAR 申报号与原始 XML 和已存清单双向核对。单独比较目录行数和快照身份。',
'失败恢复':'固定原始版本。重验哈希后独立落盘，不改原件与已登记任务。',
'完成条件':'全部申报原件与来源可定位，未证明历史资格继续受限。',
'持续维护':'新目录、补报和撤回各自独立绑定，按原申报号和类别重核。'}

def origin():
    evidence={}
    for name in TABLES:
        f=RAW/name
        meta_file=RAW/(name+'.meta.json')
        meta=read(meta_file)
        check(meta['http_status']==200 and meta['bytes']==f.stat().st_size and sha(f)==meta['sha256'],'file '+name)
        check(meta['url'].startswith(('https://www.sec.gov/','https://www.nasdaqtrader.com/')),'origin')
        evidence[name]=dict(file=str(f),sha256=meta['sha256'],source=meta['url'],meta=sha(meta_file),at=meta['downloaded_at_utc'])
    return dict(version=RULE,snapshot=V,plan=sha(PLAN),program=sha(SCRIPT),policy=RULES,sources=evidence,
       archive=sha(HIST/'nasdaq_form25_index.json'),observations=sha(HIST/'historical_removal_observations.csv'))

def registry():
    checked={}
    old=read(HIST/'nasdaq_form25_index.json')
    legacy={r['accessionNumber']:r for r in old}
    check(len(legacy)==len(old),'accessions')
    with zipfile.ZipFile(RAW/'submissions.zip') as z:
        name='CIK'+NASDAQ+'.json'
        current=json.loads(z.read(name))
        check(int(current['cik'])==int(NASDAQ),'exchange CIK')
        files=current['filings']['files']
        for key in [name]+[item['name'] for item in files]:
            rows=current['filings']['recent'] if key==name else json.loads(z.read(key))
            for i,form in enumerate(rows['form']):
                if form not in ('25-NSE','25-NSE/A'):
                    continue
                acc=rows['accessionNumber'][i]
                found=legacy.pop(acc)
                check(found['source_member']==key and all(found[k]==rows[k][i] for k in
                     ('form','filingDate','acceptanceDateTime','primaryDocument','size')),'SEC accession metadata')
                check(re.fullmatch(r'[0-9]{10}-[0-9]{2}-[0-9]{6}',acc) and acc not in checked,'accession')
                checked[acc]=found
    check(not legacy,'unexpected exchange record')
    return checked

def documents():
    lookup=registry()
    files={p.stem:p for p in (RAW/'form25').glob('*.xml')}
    for p in (RAW/'form25_fulltext').glob('*.txt'):
        check(p.stem not in files,'multiple originals')
        files[p.stem]=p
    check(set(files)==set(lookup),'original coverage')
    with (HIST/'historical_removal_observations.csv').open(encoding='utf-8-sig',newline='') as f:
        for x in csv.DictReader(f,strict=True):
            acc=x['accession']
            doc=lookup.pop(acc)
            p=files[acc]
            payload=p.read_bytes()
            check(Path(x['source_path']).resolve()==p.resolve() and hashlib.sha256(payload).hexdigest()==x['source_sha256'],'form hash')
            if p.suffix=='.txt':
                payload,=re.findall(b'<XML>(.*?)</XML>',payload,re.DOTALL)
                payload=payload.strip()
            check(b'<!DOCTYPE' not in payload,'XML declaration')
            tree=ET.fromstring(payload)
            check(tree.tag=='notificationOfRemoval','type')
            fields={'exchange_cik':'exchange/cik','issuer_cik':'issuer/cik','issuer_name':'issuer/entityName',
              'exchange_name':'exchange/entityName','class_text':'descriptionClassSecurity','rule_provision':'ruleProvision',
              'signature_date':'signatureData/signatureDate'}
            actual={name:(tree.findtext(key) or '').strip() for name,key in fields.items()}
            for k,v in actual.items():
                check(v==x[k],'original mismatch '+acc+' '+k)
            check(actual['exchange_cik']==NASDAQ and not any(x[k] for k in
                  ('effective_listing_start','effective_delisting_date','ticker','terminal_cashflow')),'unproven link')
            stamp=datetime.fromisoformat(doc['acceptanceDateTime'])
            check(stamp.utcoffset() is not None and stamp==datetime.fromisoformat(x['acceptance_at_utc']) and
                  doc['filingDate']==x['filing_date'],'filing time')
            yield dict(**actual,accession=acc,form=doc['form'],filing_date=doc['filingDate'],original_time=doc['acceptanceDateTime'],
              accepted_utc=stamp.astimezone(timezone.utc).isoformat(),class_hint=x['class_text_hint'],source_member=doc['source_member'],
              source=str(p.relative_to(BRANCH)),source_sha256=x['source_sha256'],issuer_file_number=tree.findtext('issuer/fileNumber') or '',
              effective_removal='',vendor_arrival='',security_id='',quality='P')
    check(not lookup,'missing original')

def directories(name):
    file=RAW/name
    with file.open(encoding='utf-8-sig',newline='') as f:
        records=list(csv.DictReader(f,delimiter='|',strict=True))
    first='Symbol' if name=='nasdaqlisted.txt' else 'ACT Symbol'
    footer=records.pop()[first]
    check(footer.startswith('File Creation Time: '),'footer')
    for i,r in enumerate(records,2):
        check(r[first] and r['Test Issue'] in ('Y','N'),'directory row')
        yield dict(directory=name,record_line=str(i),symbol=r[first],display=r['Security Name'],
           market=r.get('Market Category',r.get('Exchange')),test_issue=r['Test Issue'],etf=r['ETF'],
           nasdaq_symbol=r.get('NASDAQ Symbol',r[first]),file_time_literal=footer)
def companies():
    obj=read(RAW/'company_tickers_exchange.json')
    check(obj['fields']==['cik','name','ticker','exchange'],'issuer fields')
    for i,(cik,name,ticker,exchange) in enumerate(obj['data']):
        check(0<int(cik)<10**10,'issuer identity')
        yield dict(company_ordinal=str(i),cik=str(cik).zfill(10),entity=name,symbol=ticker or '',exchange=exchange or '')

def parquet(db,folder,name,items):
    tmp=folder/(name+'.csv')
    with tmp.open('x',encoding='utf-8',newline='') as f:
        for n,row in enumerate(items,1):
            if n==1:
                cols=tuple(row)
                writer=csv.DictWriter(f,cols)
                writer.writeheader()
            check(tuple(row)==cols,'schema')
            writer.writerow(row)
    p=folder/(name+'.parquet')
    db.execute("""copy (select * from read_csv(?,header=true,all_varchar=true,strict_mode=true,nullstr='__invalidnull__'))
        to ? (format parquet,compression zstd)""",[str(tmp),str(p)])
    db.read_parquet(str(p),hive_partitioning=False).create_view(name,replace=True)
    check(db.sql('select count(*) from '+name).fetchall()==[(n,)],'roundtrip')
    with tmp.open(encoding='utf-8',newline='') as f:
        raw=csv.reader(f,strict=True)
        check(next(raw)==list(cols) and Counter(map(tuple,raw))==Counter(db.sql('select * from '+name).fetchall()),'value roundtrip')
    tmp.unlink()
    return n

def run():
    guard(OUT,4<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    policy=save_new(OUT/'规则.json',origin())
    dest=OUT/'原始键'
    if not dest.exists():
        with tempfile.TemporaryDirectory(dir=OUT) as tmp,connect() as db:
            folder=Path(tmp)
            forms=parquet(db,folder,'removal',documents())
            names=parquet(db,folder,'company',companies())
            listed=parquet(db,folder,'directory',(x for k in TABLES[:2] for x in directories(k)))
            counts=db.sql("""select count(distinct issuer_cik),countif(form='25-NSE/A'),
                    countif(signature_date>filing_date),countif(regexp_matches(issuer_cik,'^[0-9]{10}$')) from removal""").fetchall()[0]
            totals=dict(forms=forms,issuers=counts[0],amendments=counts[1],signature_after_filing=counts[2],cik10=counts[3],
                company=names,directory=listed,test=db.sql("select countif(test_issue='Y') from directory").fetchall()[0][0])
            check(sha(SCRIPT)==read(OUT/'规则.json')['program'],'script drift')
            save_new(folder/'来源核对.json',dict(rule=policy,counts=totals,files={p.name:sha(p) for p in folder.glob('*.parquet')},
               eligible=False,corrections=0))
            folder.rename(dest)
    ref=dest/'来源核对.json'
    check(read(ref)['rule']==policy and all(sha(dest/k)==v for k,v in read(ref)['files'].items()),'corrupt evidence')
    print(sha(ref),read(ref)['counts'])
if __name__=='__main__':
    with external_output_lock(M/'历史证券原件核对.lock'):
        run()
