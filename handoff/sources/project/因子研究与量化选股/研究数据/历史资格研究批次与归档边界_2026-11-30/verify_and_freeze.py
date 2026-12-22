"""Verify current bounded outputs and freeze a one-shot F3 delivery; no F1 rehash."""
import csv,hashlib,json,re
from datetime import datetime,timezone
from pathlib import Path
from bs4 import BeautifulSoup
ROOT=Path(__file__).resolve().parent
MANIFEST=ROOT/'F3_fixed_manifest.json'

def digest(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def rows(p):
    with p.open() as f:return list(csv.DictReader(f))

def main():
    if MANIFEST.exists():raise SystemExit('F3 already frozen;do not overwrite.')
    claims=json.loads((ROOT/'derived/issuer_reported_intervals.json').read_text())
    sources=json.loads((ROOT/'derived/source_registry.json').read_text())
    assert len(claims)==8 and len(sources)==7 and sum(r['bytes'] for r in sources)==17623392
    for s in sources:
        p=Path(s['source_path']);assert digest(p)==s['source_sha256'] and p.stat().st_size==s['bytes']
    for c in claims:
        text=re.sub(r'\s+',' ',BeautifulSoup(Path(c['source_path']).read_bytes(),'html.parser').get_text(' ',strip=True)).replace('\xa0',' ')
        i=c['source_character_offset'];assert text[i:i+len(c['exact_source_sentence'])]==c['exact_source_sentence']
        assert c['claimed_start']<=c['data_preparation_end_cap']<=c['report_date']
        assert not c['independently_complete_daily_eligibility']
    cr=rows(ROOT/'derived/claimed_interval_price_rows.csv');ci={c['claim_id']:c for c in claims}
    assert len(cr)==29229 and len({(r['claim_id'],r['date'],r['mode']) for r in cr})==29229
    for r in cr:
        c=ci[r['claim_id']];assert c['claimed_start']<=r['date']<=c['data_preparation_end_cap']
        assert r['source_filing_sha256']==c['source_sha256'] and len(r['price_source_sha256'])==64
    cov=rows(ROOT/'derived/all_4315_coverage_overlay.csv')
    assert len(cov)==len({r['ticker_request'] for r in cov})==4315
    assert sum(int(r['affirmative_interval_claims']) for r in cov)==8
    assert all(r['complete_historical_qualification']=='False' for r in cov)
    objs=rows(ROOT/'derived/archive_unique_objects.csv');aliases=rows(ROOT/'derived/archive_path_aliases.csv')
    summary=json.loads((ROOT/'derived/archive_inventory_summary.json').read_text())
    assert len(objs)==summary['unique_content_objects']==13624
    assert len(aliases)==summary['unique_local_paths']==19350
    assert sum(int(r['bytes']) for r in objs)==summary['deduplicated_bytes']==17045834025
    assert sum(int(r['bytes']) for r in aliases)==summary['path_bytes']==24450338870
    oi={(r['sha256'],r['bytes']):r for r in objs};assert len(oi)==len(objs)
    for r in aliases:assert oi[(r['sha256'],r['bytes'])]['proposed_archive_path']==r['proposed_archive_path']
    review=json.loads((ROOT/'evidence/Gemini_mapping_archive_review.json').read_text())
    assert review['status']=='completed' and review['exit_code']==0 and review['authenticated_account']=='contact.invalid'
    assert review['result']['text'].strip() and len(review['result']['tool_trace'])==5
    assert all(x['completed'] and not x['is_error'] for x in review['result']['tool_trace'])
    checks=dict(status='PASS_LOCAL_DATA_BINDING_AND_BOUNDARIES',source_files=7,claims=8,price_mode_date_rows=len(cr),
                coverage_codes=4315,archive_aliases=len(aliases),archive_objects=len(objs),archive_bytes=summary['deduplicated_bytes'],
                no_f1_content_rehash=True,no_upload_performed=True,no_factor_experiment_performed=True,
                scope='Original extraction,source binding,range limits,coverage and archive object mapping;not full eligibility or independent daily price truth.')
    (ROOT/'evidence/local_verification.json').write_text(json.dumps(checks,ensure_ascii=False,indent=2)+'\n')
    records=[]
    for p in sorted(ROOT.rglob('*')):
        if not p.is_file() or '__pycache__' in p.parts:continue
        r=dict(path=str(p.resolve()),relative_path=str(p.relative_to(ROOT)),bytes=p.stat().st_size,sha256=digest(p))
        if p.suffix=='.csv':
            rs=rows(p);r['data_rows']=len(rs);r['fields']=list(rs[0]) if rs else []
        records.append(r)
    manifest=dict(schema='F3-data-only-v1',frozen_at_utc=datetime.now(timezone.utc).isoformat(),artifacts=records,
                  source_registry=sources,checks=checks,
                  archival_scope_note='Inventory includes F3 originals;F3 metadata and this manifest form a separate small supplement,not self-recursively included.',
                  controller_acceptance='PENDING_FINAL_FIXED_DELIVERY_REVIEW')
    MANIFEST.write_text(json.dumps(manifest,ensure_ascii=False,indent=2)+'\n')
    for r in records:assert digest(Path(r['path']))==r['sha256']
    receipt=dict(manifest=str(MANIFEST),sha256=digest(MANIFEST),artifacts=len(records),artifact_bytes=sum(r['bytes'] for r in records),local_verification=checks)
    (ROOT/'F3_fixed_receipt.json').write_text(json.dumps(receipt,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(receipt,ensure_ascii=False,indent=2))

if __name__=='__main__':main()
