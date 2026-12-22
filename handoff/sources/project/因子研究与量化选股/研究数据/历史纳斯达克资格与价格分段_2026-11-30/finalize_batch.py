"""Freeze a single data-only delivery. Refuses to overwrite an existing manifest."""
import csv,gzip,hashlib,json
from datetime import datetime,timezone
from pathlib import Path
ROOT=Path(__file__).resolve().parent
MANIFEST=ROOT/'fixed_delivery_v1_manifest.json'

def digest(p):return hashlib.sha256(p.read_bytes()).hexdigest()

def describe(p):
    r=dict(path=str(p.resolve()),relative_path=str(p.relative_to(ROOT)),bytes=p.stat().st_size,sha256=digest(p))
    if p.name.endswith(('.csv','.csv.gz')):
        opener=gzip.open if p.suffix=='.gz' else open
        with opener(p,'rt',newline='') as f:
            rd=csv.DictReader(f);r['fields']=rd.fieldnames;n=0;dates=[]
            for row in rd:
                n+=1
                if row.get('date'):dates.append(row['date'])
            r['data_rows']=n
            if dates:r['date_field_min']=min(dates);r['date_field_max']=max(dates)
    elif p.suffix=='.jsonl':
        rows=[json.loads(x) for x in p.read_text().splitlines()];r['records']=len(rows)
    elif p.suffix=='.json':
        obj=json.loads(p.read_text());r['top_level_type']=type(obj).__name__
        if isinstance(obj,list):r['records']=len(obj)
    return r

def main():
    if MANIFEST.exists():raise SystemExit('Fixed manifest exists; verify it instead of overwriting.')
    registry=json.loads((ROOT/'derived/source_registry.json').read_text())
    for r in registry:
        p=Path(r['path']);assert p.stat().st_size==r['bytes'] and digest(p)==r['sha256']
    files=[p for p in ROOT.rglob('*') if p.is_file() and '__pycache__' not in p.parts and p.name not in ['fixed_delivery_v1_receipt.json']]
    records=[describe(p) for p in sorted(files)]
    ledger=[json.loads(x) for x in (ROOT/'requests.jsonl').read_text().splitlines()]
    downloaded=[x for x in ledger if x['status']=='downloaded']
    summary=json.loads((ROOT/'derived/quality_summary.json').read_text())
    manifest=dict(schema='identity-price-segments-delivery-v1',frozen_at_utc=datetime.now(timezone.utc).isoformat(),
      scope='Data acquisition/configuration/verification only; formal factor experiments not authorized or run',
      old_tree_policy='read_only',artifacts=records,source_bindings=registry,
      counts=dict(own_files_before_manifest=len(records),downloaded_originals=len(downloaded),
                  downloaded_original_bytes=sum(x['bytes'] for x in downloaded),failed_requests=len(ledger)-len(downloaded),
                  reused_source_bindings=sum(not str(Path(x['path'])).startswith(str(ROOT)) for x in registry),
                  requested_codes=summary['coverage_codes'],case_codes=len(summary['case_codes']),
                  observations=summary['observations'],segments=summary['price_segments'],mode_date_routes=sum(summary['close_date_route_counts'].values())),
      unresolved='Complete historical common-equity membership, remaining issuer episodes/actions, source close/volume conventions, share-market-cap/class mapping and permitted continuity assumptions remain unresolved. No positive whole-market research certification.')
    MANIFEST.write_text(json.dumps(manifest,ensure_ascii=False,indent=2)+'\n')
    # Read back the actual delivered bytes after writing.
    back=json.loads(MANIFEST.read_text())
    for r in back['artifacts']:
        p=Path(r['path']);assert p.stat().st_size==r['bytes'] and digest(p)==r['sha256']
    receipt=dict(manifest=str(MANIFEST),manifest_sha256=digest(MANIFEST),
                 verified_artifacts=len(records),verified_source_bindings=len(registry),mismatches=0,
                 verification_scope='bytes/hash/parse/count and local gate tests only;controller independent acceptance pending',
                 counts=manifest['counts'])
    (ROOT/'fixed_delivery_v1_receipt.json').write_text(json.dumps(receipt,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(receipt,ensure_ascii=False,indent=2))

if __name__=='__main__':main()
