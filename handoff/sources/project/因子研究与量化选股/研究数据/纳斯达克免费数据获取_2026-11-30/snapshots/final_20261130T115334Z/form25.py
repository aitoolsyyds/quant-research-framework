"""Acquire the Nasdaq exchange's complete indexed Form25 series, no inferred dates."""
import concurrent.futures
import json
from pathlib import Path
import threading
import time
import xml.etree.ElementTree as ET

import requests
from acquire import ROOT, UA, log, now, sha, network_failure


def run(retry_network=False):
    rows = json.loads((ROOT / 'derived/nasdaq_form25_index.json').read_text())
    previous = {}
    attempts = {}
    ledger = ROOT / 'form25_manifest.jsonl'
    if ledger.exists():
        for line in ledger.read_text().splitlines():
            r = json.loads(line)
            previous[r['accession']] = r
            attempts[r['accession']]=attempts.get(r['accession'],0)+1
    gate = threading.Lock()
    last = [0.0]
    local = threading.local()
    stop=threading.Event()

    def fetch(row):
        acc = row['accessionNumber']
        if stop.is_set(): return None
        dest = ROOT / 'raw/form25' / (acc + '.xml')
        old = previous.get(acc)
        if old and ((old['status']=='failed' and not (retry_network and network_failure(old) and attempts[acc]<2)) or
                    (old['status']=='downloaded' and Path(old['path']).exists() and sha(Path(old['path'])) == old.get('sha256'))):
            return None
        url = f"https://www.sec.gov/Archives/edgar/data/1354457/{acc.replace('-', '')}/primary_doc.xml"
        rec = dict(accession=acc, url=url, path=str(dest), attempted_at_utc=now(),
                   filing_date=row['filingDate'], acceptance_at_utc=row.get('acceptanceDateTime'),
                   source_member=row['source_member'], license_status='SEC_public_information_with_attribution')
        try:
            with gate:
                time.sleep(max(0, .4-(time.monotonic()-last[0])))
                last[0] = time.monotonic()
            if not hasattr(local, 'client'):
                local.client = requests.Session()
            response = local.client.get(url, headers={'User-Agent': UA}, timeout=(20, 45))
            response.raise_for_status()
            if len(response.content) > 1_000_000:
                raise ValueError('XML cap exceeded')
            xml = ET.fromstring(response.content)
            if xml.tag != 'notificationOfRemoval':
                raise ValueError('unexpected XML root ' + xml.tag)
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(response.content)
            fields = {k: xml.findtext(k) for k in [
                'exchange/cik', 'exchange/entityName', 'issuer/cik', 'issuer/entityName',
                'issuer/fileNumber', 'descriptionClassSecurity', 'ruleProvision',
                'signatureData/signatureDate', 'signatureData/signatureName']}
            rec.update(status='downloaded', bytes=len(response.content), sha256=sha(dest),
                       downloaded_at_utc=now(), fields=fields,
                       effective_delisting_date=None, terminal_cashflow=None,
                       security_identity_status='ISSUER_AND_CLASS_TEXT_NO_LIFETIME_SECURITY_BRIDGE')
        except Exception as e:
            rec.update(status='failed', error=repr(e))
            if 'response' in locals() and response.status_code in [401,403,429]:rec['source_halt']=True
        return rec

    done = 0
    consecutive_network_failures=0
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        for rec in pool.map(fetch, rows):
            if rec:
                log('form25_manifest', rec)
                done += 1
                consecutive_network_failures=consecutive_network_failures+1 if rec['status']=='failed' and network_failure(rec) else 0
                if consecutive_network_failures>=10:
                    stop.set()
                    print('STOP: ten consecutive network failures; remaining queued requests skipped',flush=True)
                if rec.get('source_halt'):
                    stop.set()
                    print('STOP: authorization/rate refusal; remaining queued requests skipped',flush=True)
                if done % 100 == 0:
                    print(done, 'new Form25 requests of',len(rows), flush=True)
    print('Form25 request loop ended','circuit_stop',stop.is_set(),flush=True)


if __name__ == '__main__':
    import argparse
    p=argparse.ArgumentParser();p.add_argument('--retry-network',action='store_true')
    run(p.parse_args().retry_network)
