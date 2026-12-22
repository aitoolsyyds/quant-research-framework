"""Hash completed source files and freeze a source/quality/rights manifest."""
import json
from pathlib import Path
from acquire import ROOT,now,sha


def run():
    latest={};attempts=[]
    for p in sorted(ROOT.glob('*_manifest.jsonl')):
        for line in p.read_text().splitlines():
            row=json.loads(line);row['attempt_ledger']=p.name
            if row.get('path'): latest[row['path']]=row
            if row.get('status')=='failed':attempts.append(row)
    for row in json.loads((ROOT/'derived/serial_probe_results.json').read_text()):
        if row.get('status')=='downloaded':
            row['adjustment_mode']=row['mode'];row['attempt_ledger']='derived/serial_probe_results.json'
            latest[row['path']]=row
    fs=json.loads((ROOT/'derived/fsds_quality.json').read_text())
    fslookup={r['path']:r for r in fs['packages']}
    reflist=json.loads((ROOT/'derived/reference_quality.json').read_text())
    refs={r['path']:r for r in reflist}
    records=[];bad=[]
    for dest,row in sorted(latest.items()):
        if row['status']!='downloaded':continue
        path=Path(dest)
        digest=sha(path)
        if digest!=row['sha256'] or path.stat().st_size!=row['bytes']:
            bad.append(dest)
        domain=__import__('urllib.parse',fromlist=['urlparse']).urlparse(row['url']).hostname
        row['verified_sha256']=digest
        row['integrity_status']='PASS' if dest not in bad else 'FAIL'
        headers=row.get('head_headers',{}) or row.get('headers',{})
        row['provider_version_identifier']=headers.get('x-amz-version-id') or headers.get('ETag') or headers.get('Last-Modified') or 'UNKNOWN_NOT_SUPPLIED_OR_NOT_CAPTURED'
        row['content_version_identifier']='sha256:'+digest
        if domain and domain.endswith('sec.gov'):
            row['license_status']='public EDGAR access and SEC website copying policy verified; individual issuer/exhibit third-party rights not blanket cleared; local research with source attribution and fair-access'
        elif domain and domain.endswith('kibot.com'):
            row['license_status']='verified internal-use/archive license; no raw redistribution or resale'
            row['research_status']='conditional_by_field_period_identity_action_review_not_global_research_ready'
            if domain=='api.kibot.com':row['authentication_scope']='literal public guest; no private credentials'
        elif domain and domain.endswith('nasdaqtrader.com'):
            row['license_status']='public download verified; additional redistribution rights unknown'
            row['universe_status']='CURRENT_ONLY_NOT_HISTORICAL_COMMON_STOCK_MEMBERSHIP'
        elif domain and domain.endswith('dartmouth.edu'):
            row['license_status']='official free research download; additional redistribution rights unknown'
        elif domain and domain.endswith('stlouisfed.org'):
            row['license_status']='H15 public-domain data citation requested; current revised vintage only'
        if dest in fslookup:
            row['table_quality']=fslookup[dest]
        elif dest in refs:
            row['table_quality']=refs[dest]
        elif path.name=='submissions.zip':
            row['table_quality']=json.loads((ROOT/'derived/submissions_quality.json').read_text())
        elif path.name=='companyfacts.zip':
            q=json.loads((ROOT/'derived/companyfacts_quality.json').read_text())
            row['table_quality']={k:v for k,v in q.items() if k not in ['units','forms']}
        records.append(row)
    derived=[]
    for p in sorted((ROOT/'derived').glob('*')):
        if p.is_file() and not p.name.endswith('.part'):
            derived.append(dict(path=str(p),bytes=p.stat().st_size,sha256=sha(p)))
    reused_paths=[ROOT.parent/'免费数据缺口攻关_第3轮/evidence/Apple_split_release.html',
                  ROOT.parent/'多源组合核查_2026-11-30/derived/case_join_results.json',
                  ROOT.parent/'免费获取试验_2026-11-30/derived/ff49_ranges.csv',
                  ROOT.parent.parent/'核查/OSAP_High52_2026-11-30/manifest.json',
                  ROOT.parent.parent/'核查/OSAP_High52_2026-11-30/AAPL_daily.csv']
    reused=[dict(path=str(p),bytes=p.stat().st_size,sha256=sha(p),status='READ_ONLY_REUSE_NOT_NEW_DOWNLOAD') for p in reused_paths]
    known={Path(r['path']) for r in records}
    orphans=[str(p) for p in (ROOT/'raw').rglob('*') if p.is_file() and p not in known and not p.name.endswith(('.json','.part'))]
    result=dict(snapshot_at_utc=now(),source_files=len(records),source_bytes=sum(r['bytes'] for r in records),
                hash_or_size_failures=bad,source_records=records,derived_artifacts=derived,
                reused_artifacts=reused,failed_attempts_retained=attempts,
                unmanifested_nonaccepted_paths=orphans,
                scope='Completed files only; rows across price modes are not independent securities; no historical Nasdaq full-pool qualification claim',
                partial_files_counted=False)
    part=ROOT/'manifest.json.part';part.write_text(json.dumps(result,ensure_ascii=False,indent=2));part.replace(ROOT/'manifest.json')
    print({k:v for k,v in result.items() if k not in ['source_records','derived_artifacts','reused_artifacts','failed_attempts_retained']},flush=True)


if __name__=='__main__':run()
