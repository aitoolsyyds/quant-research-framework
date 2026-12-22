"""Verify bounded F4 data outputs and freeze;never rehash accepted F1 content."""
import csv,gzip,hashlib,json,math
from collections import Counter
from datetime import datetime,timezone
from pathlib import Path
import pyarrow.parquet as pq
ROOT=Path(__file__).resolve().parent
DATA=ROOT.parent;OLD=DATA/'纳斯达克免费数据获取_2026-11-30';BOARD=DATA.parent
MANIFEST=ROOT/'F4_fixed_manifest.json'

def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def load(name):return json.loads((ROOT/'derived'/name).read_text())
def csvrows(p):
    opener=gzip.open if p.suffix=='.gz' else open
    with opener(p,'rt',newline='') as f:yield from csv.DictReader(f)

def main():
    if MANIFEST.exists():raise SystemExit('F4 fixed;verify instead of overwriting')
    request=[json.loads(x) for x in (ROOT/'requests.jsonl').read_text().splitlines()]
    assert len(request)==4 and all(r['status']=='downloaded' for r in request)
    for r in request:
        p=Path(r['path']);assert p.stat().st_size==r['bytes'] and sha(p)==r['sha256']
    assert sum(r['bytes'] for r in request)==84280620
    probes=load('fsdn_probe_summary.json');assert len(probes)==2
    assert all(r['bad_crc_member'] is None and r['read_status']=='COMPLETE_STREAM_TABLE_SCAN_NO_EXTRACTION' for r in probes)
    obs=[json.loads(x) for x in (ROOT/'derived/fsdn_class_observations.jsonl').read_text().splitlines()]
    s=load('fsdn_class_observation_summary.json')
    assert len(obs)==6243 and len({(r['accession'],r['fact_dimension_hash'],r['coreg']) for r in obs})==6243
    assert sum(r['unambiguous_triplet'] for r in obs)==5690
    assert sum(r['multi_issuer_filing'] for r in obs)==164
    for r in obs:
        if r['unambiguous_triplet']:
            assert not r['multi_issuer_filing'] and not r['coreg'] and all(len(v)==1 for v in r['values_by_tag'].values())
    nas=[r for r in obs if r['nasdaq_text_observed'] and r['unambiguous_triplet']]
    assert len(nas)==3277 and all(r['acceptance_utc'] for r in nas)
    assert len({r['issuer_cik'] for r in nas})==1376
    assets=list(csvrows(ROOT/'derived/Assets_annual_form_vintages.csv.gz'))
    assert len(assets)==223607 and len({r['cik'] for r in assets})==15291
    for r in assets:
        assert r['unit']=='USD' and r['acceptance_at_utc'] and r['end']<=r['filed']
        assert math.isfinite(float(r['val'])) and float(r['val'])>=0
        assert '2008-01-01'<=r['end']<='2025-12-31'
    assert sum(1 for _ in csvrows(ROOT/'derived/Assets_annual_form_quarantine.csv.gz'))==10941
    pp=ROOT/'derived/OSAP_first_pair_raw_2010_2025.parquet';pf=pq.ParquetFile(pp)
    assert pf.schema_arrow.names==['permno','yyyymm','Mom12m','AssetGrowth'] and pf.metadata.num_rows==1580627
    keys=set();months=set();finite=Counter()
    for batch in pf.iter_batches(batch_size=65536):
        for r in batch.to_pylist():
            k=r['permno']*1000000+r['yyyymm'];assert k not in keys;keys.add(k)
            assert 201001<=r['yyyymm']<=202512;months.add(r['yyyymm'])
            a=r['Mom12m'] is not None and math.isfinite(r['Mom12m']);b=r['AssetGrowth'] is not None and math.isfinite(r['AssetGrowth'])
            finite['Mom12m']+=a;finite['AssetGrowth']+=b;finite['both']+=a and b
    assert len(months)==192 and dict(finite)=={'Mom12m':801202,'AssetGrowth':879299,'both':708285}
    op=list(csvrows(ROOT/'derived/AAPL_MSFT_opening_inputs_2019_2020.csv'))
    assert len(op)==1010 and len({(r['symbol'],r['session_date']) for r in op})==1010
    for r in op:
        assert all(math.isfinite(float(r[k])) and float(r[k])>0 for k in ['kibot_vendor_raw_open','kibot_vendor_split_open','yahoo_split_basis_open'])
    assert sum(1 for _ in csvrows(ROOT/'derived/calendar_2018_2021_input.csv'))==1008
    actions=list(csvrows(ROOT/'derived/AAPL_official_action_history.csv'));assert len(actions)==98
    assert all(not r['ex_dividend_date'] for r in actions)
    ac=list(csvrows(ROOT/'derived/AAPL_2019_2020_cash_amount_crosscheck.csv'));assert len(ac)==8 and all(r['amount_check_pass']=='True' for r in ac)
    assert sum(1 for _ in csvrows(ROOT/'derived/MSFT_2019_2020_original_dividend_declarations.csv'))==8
    # Provenance bindings reuse accepted hashes for large existing sources.
    f1=OLD/'snapshots/final_20261130T115334Z/manifest.json';j=json.loads(f1.read_text())
    inherited={r['path']:r for k in ['source_records','derived_artifacts','reused_artifacts'] for r in j[k]}
    required=[OLD/'raw/submissions.zip',OLD/'derived/companyfacts_selected_vintages.csv.gz',OLD/'derived/price_coverage.csv',
              OLD/'derived/XNAS_alias_schedule_1971_2026.csv.gz',OLD/'derived/calendar_provenance.json']
    required += [OLD/'raw/kibot'/mode/(sym+'.csv') for sym in ['AAPL','MSFT'] for mode in ['raw','split']]
    bindings=[]
    for p in required:
        r=inherited[str(p.resolve())];assert p.stat().st_size==r['bytes']
        bindings.append(dict(path=str(p.resolve()),bytes=r['bytes'],sha256=r['sha256'],verification='INHERITED_F1_ACCEPTED_MANIFEST_SIZE_CHECK_ONLY_NO_REHASH'))
    osap=BOARD/'数据备份/OSAP_2026.10';oj=json.loads((osap/'manifest.json').read_text())
    rr=next(r for r in oj['files'] if r['path']=='公开数据/Firm Level Characteristics/Predictors.parquet')
    bindings.append(dict(path=str((osap/rr['path']).resolve()),bytes=rr['bytes'],sha256=rr['sha256'],verification='INHERITED_FIXED_OSAP_MANIFEST_NO_REHASH'))
    extra=[BOARD/'核查/OSAP_High52_2026-11-30'/n for n in ['AAPL_yahoo.json','MSFT_yahoo.json','AAPL_daily.csv','MSFT_daily.csv','manifest.json']]
    extra += [DATA/'历史纳斯达克资格与价格分段_2026-11-30/raw/MSFT_2020_10K.html',f1,
              BOARD/'中控/首轮实验已授权配置_v1.json']
    repo=osap/'公式源码/解压源码/CrossSection-9f053398c4995651d822e90d81526d0644c6f3e5/Signals/pyCode'
    extra += [repo/'Predictors/Mom12m.py',repo/'Predictors/AssetGrowth.py',repo/'DataDownloads/CompustatAnnual.py']
    for p in extra:bindings.append(dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=sha(p),verification='SMALL_REUSED_SOURCE_OR_CONTRACT_HASH_CHECKED'))
    (ROOT/'derived/reused_input_bindings.json').write_text(json.dumps(bindings,ensure_ascii=False,indent=2)+'\n')
    checks=dict(status='LOCAL_SOURCE_FIELD_AND_PROVENANCE_CHECKS_PASS',new_source_files=4,new_source_bytes=84280620,
                FSDN_observation_groups=6243,FSDN_unambiguous_triplets=5690,Nasdaq_observation_groups=3277,
                prepared_Assets_versions=223607,OSAP_pair_rows=1580627,OSAP_months=192,
                opening_rows=1010,calendar_rows=1008,AAPL_action_rows=98,MSFT_original_cash_declarations=8,
                complete_history_qualification_or_permno_bridges_produced=0,wealth_labels_computed=0,
                scope='Localdata preparation only;not source-independent full-XBRL truth,accepted research universe orfactor validity.')
    (ROOT/'evidence/local_verification.json').write_text(json.dumps(checks,ensure_ascii=False,indent=2)+'\n')
    files=[]
    for p in sorted(ROOT.rglob('*')):
        if p.is_file() and '__pycache__' not in p.parts:
            files.append(dict(path=str(p.resolve()),relative_path=str(p.relative_to(ROOT)),bytes=p.stat().st_size,sha256=sha(p)))
    result=dict(schema='F4-data-preparation-v1',frozen_at_utc=datetime.now(timezone.utc).isoformat(),artifacts=files,
                downloaded_sources=request,reused_sources=bindings,local_checks=checks,
                contract='First experiment approved v1;data acceptance and applicability separate;no universe substitution or paid service',
                archival_owner='Original archive chat;no upload performed here')
    MANIFEST.write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    for r in files:assert sha(Path(r['path']))==r['sha256']
    receipt=dict(manifest=str(MANIFEST.resolve()),manifest_sha256=sha(MANIFEST),artifact_count=len(files),artifact_bytes=sum(r['bytes'] for r in files),
                 reused_source_bindings=len(bindings),checks=checks,mismatches=0,controller_fixed_delivery_acceptance='PENDING')
    (ROOT/'F4_fixed_receipt.json').write_text(json.dumps(receipt,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(receipt,ensure_ascii=False,indent=2))

if __name__=='__main__':main()
