"""Offline artifact checks and reusable raw mappings; no factor or return testing."""
import argparse
from collections import Counter
import csv
from datetime import datetime
import gzip
import hashlib
import io
import json
from pathlib import Path
import zipfile

from acquire import ROOT, now, sha


def save(name, value):
    (ROOT / 'derived' / name).write_text(json.dumps(value, ensure_ascii=False, indent=2))


def ledger(name):
    path = ROOT / (name + '_manifest.jsonl')
    return [json.loads(x) for x in path.read_text().splitlines()] if path.exists() else []


def prices():
    rows = list({(r['symbol'],r['adjustment_mode']):r for r in ledger('price')}.values())
    # Manifest rows are appended only after the file is closed and hashed.
    ok = [r for r in rows if r['status'] == 'downloaded']
    summary = dict(as_of_utc=now(), attempted_series=len(rows), completed_series=len(ok),
                   downloaded_ticker_requests=len({r['symbol'] for r in ok}),
                   certified_lifetime_securities=0, accepted_historical_eligibility_intervals=0,
                   distinct_ticker_session_pairs=sum(r['rows'] for r in ok if r['adjustment_mode']=='raw'),
                   rows_including_three_adjustment_modes=sum(r['rows'] for r in ok),
                   per_mode={mode:dict(series=sum(r['adjustment_mode']==mode for r in ok),
                                      rows=sum(r['rows'] for r in ok if r['adjustment_mode']==mode))
                             for mode in ['raw','full','split']},
                   first_date=min((r['first_date'] for r in ok), default=None),
                   last_date=max((r['last_date'] for r in ok), default=None),
                   duplicate_dates=sum(r['duplicate_dates'] for r in ok),
                   ohlcv_invalid_rows=sum(r['ohlcv_invalid_rows'] for r in ok),
                   nonmonotonic_series=sum(not r['monotonic'] for r in ok),
                   zero_volume_rows=sum(r['zero_volume_rows'] for r in ok),
                   failures=[r for r in rows if r['status']!='downloaded'])
    save('price_quality.json',summary)
    keys=['symbol','adjustment_mode','rows','first_date','last_date','duplicate_dates',
          'ohlcv_invalid_rows','zero_volume_rows','sha256','path','identity_status']
    with (ROOT/'derived/price_coverage.csv').open('w') as f:
        w=csv.DictWriter(f,keys,extrasaction='ignore');w.writeheader();w.writerows(ok)
    print({k:v for k,v in summary.items() if k!='failures'},'failures',len(summary['failures']),flush=True)


def submissions():
    path=ROOT/'raw/submissions.zip'
    result=dict(path=str(path),sha256=sha(path),checked_at_utc=now(),members=0,
                crc_errors=[],json_parse_errors=[],primary_entity_files=0,historical_shards=0,
                total_filing_metadata_rows=0,first_filing_date=None,last_filing_date=None)
    forms=Counter()
    with zipfile.ZipFile(path) as z:
        result['members']=len(z.infolist())
        result['uncompressed_bytes']=sum(x.file_size for x in z.infolist())
        for i,info in enumerate(z.infolist()):
            try:
                raw=z.read(info)  # ZipFile verifies CRC on complete member read.
                if not info.filename.endswith('.json'):
                    result.setdefault('non_json_members',[]).append(info.filename)
                    continue
                j=json.loads(raw)
                if 'filings' in j:
                    result['primary_entity_files']+=1
                    data=j['filings']['recent']
                else:
                    result['historical_shards']+=1
                    data=j
                n=len(data.get('accessionNumber',[]))
                result['total_filing_metadata_rows']+=n
                forms.update(data.get('form',[]))
                dates=[d for d in data.get('filingDate',[]) if d]
                if dates:
                    lo,hi=min(dates),max(dates)
                    result['first_filing_date']=min(result['first_filing_date'] or lo,lo)
                    result['last_filing_date']=max(result['last_filing_date'] or hi,hi)
            except zipfile.BadZipFile as e:
                result['crc_errors'].append([info.filename,str(e)])
            except Exception as e:
                result['json_parse_errors'].append([info.filename,repr(e)])
            if (i+1)%100000==0: print('submissions checked',i+1,flush=True)
    result['form_counts']=dict(forms)
    result['zip_integrity']='PASS' if not result['crc_errors'] else 'FAIL'
    save('submissions_quality.json',result)
    print(result,flush=True)


def companyfacts():
    path=ROOT/'raw/companyfacts.zip'
    result=dict(path=str(path),sha256=sha(path),checked_at_utc=now(),company_files=0,
                concept_definitions=0,fact_observations=0,selected_fact_rows=0,
                selected_missing_acceptance=0,changed_value_candidate_period_keys=0,
                selected_duplicate_vintage_keys=0,errors=[],units=Counter(),forms=Counter(),
                first_period_end=None,last_period_end=None,first_filed=None,last_filed=None)
    tags={'Assets','Liabilities','StockholdersEquity','NetIncomeLoss','Revenues',
          'RevenueFromContractWithCustomerExcludingAssessedTax','OperatingIncomeLoss',
          'NetCashProvidedByUsedInOperatingActivities','PaymentsToAcquirePropertyPlantAndEquipment',
          'CashAndCashEquivalentsAtCarryingValue','CommonStockSharesOutstanding',
          'EntityCommonStockSharesOutstanding','WeightedAverageNumberOfDilutedSharesOutstanding',
          'EarningsPerShareDiluted','PaymentsOfDividends','CommonStockDividendsPerShareDeclared'}
    keys=['cik','taxonomy','concept','unit','start','end','val','accn','form','filed',
          'fy','fp','frame','acceptance_at_utc','availability_status','source_member']
    # A CIK identifies a filing entity, never a security/class. Keep all vintages.
    with zipfile.ZipFile(ROOT/'raw/submissions.zip') as sz, zipfile.ZipFile(path) as z, \
         gzip.open(ROOT/'derived/companyfacts_selected_vintages.csv.gz','wt',newline='') as out:
        w=csv.DictWriter(out,keys,extrasaction='ignore');w.writeheader()
        result['members']=len(z.infolist());result['uncompressed_bytes']=sum(i.file_size for i in z.infolist())
        for info in z.infolist():
            try:
                j=json.loads(z.read(info));result['company_files']+=1
                cik=str(j['cik']).zfill(10);accept={}
                main=f'CIK{cik}.json'
                if main in sz.NameToInfo:
                    sub=json.loads(sz.read(main))
                    pieces=[sub['filings']['recent']]+[json.loads(sz.read(x['name'])) for x in sub['filings']['files'] if x['name'] in sz.NameToInfo]
                    for piece in pieces:
                        accept.update(zip(piece.get('accessionNumber',[]),piece.get('acceptanceDateTime',[])))
                for taxonomy,concepts in j.get('facts',{}).items():
                    result['concept_definitions']+=len(concepts)
                    for tag,definition in concepts.items():
                        for unit,observations in definition.get('units',{}).items():
                            result['fact_observations']+=len(observations);result['units'][unit]+=len(observations)
                            if tag not in tags: continue
                            periods={};vintage_keys=set()
                            for obs in observations:
                                acc=accept.get(obs.get('accn'))
                                row=dict(obs,cik=cik,taxonomy=taxonomy,concept=tag,unit=unit,
                                         acceptance_at_utc=acc or '',availability_status='EXACT_SEC_ACCEPTANCE' if acc else 'MISSING_DO_NOT_USE_ASOF',source_member=info.filename)
                                w.writerow(row);result['selected_fact_rows']+=1
                                result['selected_missing_acceptance']+=not bool(acc)
                                result['forms'][obs.get('form','')]+=1
                                for field,lo,hi in [('end','first_period_end','last_period_end'),('filed','first_filed','last_filed')]:
                                    d=obs.get(field)
                                    if d:
                                        result[lo]=min(result[lo] or d,d);result[hi]=max(result[hi] or d,d)
                                key=(obs.get('start'),obs.get('end'))
                                periods.setdefault(key,set()).add(str(obs.get('val')))
                                vk=(key,obs.get('accn'))
                                result['selected_duplicate_vintage_keys']+=vk in vintage_keys;vintage_keys.add(vk)
                            result['changed_value_candidate_period_keys']+=sum(len(v)>1 for v in periods.values())
            except Exception as e:
                result['errors'].append([info.filename,repr(e)])
            if result['company_files']%1000==0: print('companyfacts checked',result['company_files'],flush=True)
    result['units']=dict(result['units']);result['forms']=dict(result['forms'])
    result['zip_integrity']='PASS' if not result['errors'] else 'FAIL_OR_PARSE_ERROR'
    save('companyfacts_quality.json',result)
    print(result,flush=True)


def fsds():
    packages=[];ciks=set();accessions=set();duplicate=0;missing_sic=0;amendments=0
    fields=['adsh','cik','name','sic','form','period','fy','fp','filed','accepted',
            'prevrpt','instance','nciks','aciks','source_package','accepted_timezone_status']
    with gzip.open(ROOT/'derived/fsds_filing_sic_vintages.csv.gz','wt',newline='') as out:
        w=csv.DictWriter(out,fields,extrasaction='ignore');w.writeheader()
        for path in sorted((ROOT/'raw/fsds').glob('*.zip')):
            result=dict(path=str(path),sha256=sha(path),members=[],errors=[],submissions=0,
                        first_filed=None,last_filed=None,first_accepted=None,last_accepted=None)
            try:
                with zipfile.ZipFile(path) as z:
                    result['uncompressed_bytes']=sum(i.file_size for i in z.infolist())
                    for info in z.infolist():
                        h=hashlib.sha256();lines=0;header=b'';last=b''
                        with z.open(info) as f:
                            for chunk in iter(lambda:f.read(4*1024*1024),b''):
                                if not header: header=chunk.split(b'\n')[0]
                                h.update(chunk);lines+=chunk.count(b'\n');last=chunk[-1:]
                        result['members'].append(dict(name=info.filename,uncompressed_bytes=info.file_size,
                             sha256=h.hexdigest(),rows=max(0,lines+(last!=b'\n')-1) if info.filename.endswith('.txt') else None,
                             fields=header.decode('utf-8-sig',errors='replace').split('\t') if info.filename.endswith('.txt') else None))
                    with z.open('sub.txt') as f:
                        for row in csv.DictReader(io.TextIOWrapper(f,encoding='utf-8-sig'),delimiter='\t'):
                            w.writerow(dict(row,source_package=path.name,accepted_timezone_status='NAIVE_EDGAR_TIMESTAMP_REQUIRES_ACCESSION_UTC_CROSSCHECK'))
                            result['submissions']+=1;ciks.add(row['cik'])
                            duplicate+=row['adsh'] in accessions;accessions.add(row['adsh'])
                            missing_sic+=not bool(row['sic']);amendments+=row['form'].endswith('/A')
                            for field,lo,hi in [('filed','first_filed','last_filed'),('accepted','first_accepted','last_accepted')]:
                                d=row[field]
                                if d: result[lo]=min(result[lo] or d,d);result[hi]=max(result[hi] or d,d)
                result['zip_integrity']='PASS'
            except Exception as e:
                result['errors'].append(repr(e));result['zip_integrity']='FAIL'
            packages.append(result);print('checked',path.name,result['submissions'],flush=True)
    save('fsds_quality.json',dict(packages=packages,company_ciks=len(ciks),unique_accessions=len(accessions),
         duplicate_accessions_across_packages=duplicate,missing_sic_rows=missing_sic,amendment_filings=amendments,
         note='SIC as of filing; not security/exchange membership. All raw NUM/TAG/PRE remain in ZIP; no vintage collapse.'))


if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('stage',choices=['prices','submissions','companyfacts','fsds'])
    globals()[p.parse_args().stage]()
