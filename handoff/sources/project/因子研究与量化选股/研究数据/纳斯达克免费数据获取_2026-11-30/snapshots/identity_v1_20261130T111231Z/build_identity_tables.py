"""Current-directory joins and historical removal observations, never interval fiction."""
from collections import defaultdict,Counter
import csv
import json
import re
from acquire import ROOT,sha,now


def class_hint(text):
    s=text.lower()
    for token,label in [('depositary','depositary_security'),('warrant','warrant'),
                        ('preferred','preferred'),('senior note','debt'),('debenture','debt'),
                        ('bond','debt'),('unit','unit_or_package'),('right','right'),
                        ('common stock','common_text_candidate'),('ordinary share','ordinary_text_candidate'),
                        ('common share','common_text_candidate')]:
        if token in s:return label
    return 'unclassified'


def run():
    directory=ROOT/'raw/nasdaqlisted.txt';lines=directory.read_text().splitlines()
    rows=list(csv.DictReader(lines[:-1],delimiter='|'))
    sec=json.loads((ROOT/'raw/company_tickers_exchange.json').read_text())
    lookup=defaultdict(list)
    for values in sec['data']:
        row=dict(zip(sec['fields'],values));lookup[row['ticker']].append(row)
    fields=list(rows[0])+['current_source_row_key','security_id','security_type_text_hint',
                        'candidate_nonETF_nonTest','SEC_current_ciks','SEC_current_names','SEC_current_exchanges',
                        'current_mapping_status','historical_eligibility_status']
    q=Counter()
    with (ROOT/'derived/current_master_candidates.csv').open('w') as f:
        writer=csv.DictWriter(f,fields);writer.writeheader()
        for row in rows:
            matches=lookup[row['Symbol']];ciks=sorted({str(x['cik']).zfill(10) for x in matches})
            status='NO_EXACT_TICKER_MATCH' if not matches else 'MULTIPLE_ENTITY_CANDIDATES' if len(ciks)>1 else 'CURRENT_EXACT_TICKER_ENTITY_CANDIDATE'
            q[status]+=1
            hint=class_hint(row['Security Name']);q[hint]+=1
            writer.writerow(dict(row,current_source_row_key='NasdaqCurrent:'+row['Symbol']+':'+sha(directory)[:16],
                security_id='',security_type_text_hint=hint,
                candidate_nonETF_nonTest=int(row['Test Issue']=='N' and row['ETF']=='N'),
                SEC_current_ciks='|'.join(ciks),SEC_current_names='|'.join(sorted({str(x['name']) for x in matches})),
                SEC_current_exchanges='|'.join(sorted({str(x['exchange']) for x in matches})),
                current_mapping_status=status,historical_eligibility_status='CURRENT_ONLY_NO_BACKFILL'))
    form={}
    for line in (ROOT/'form25_manifest.jsonl').read_text().splitlines():
        r=json.loads(line);form[r['accession']]=r
    histfields=['event_local_class_key','accession','issuer_cik','issuer_name','class_text','class_text_hint',
                'exchange_cik','exchange_name','filing_date','acceptance_at_utc','signature_date','rule_provision',
                'effective_listing_start','effective_delisting_date','ticker','terminal_cashflow',
                'source_path','source_sha256','history_status']
    count=0;issuers=set();histcounts=Counter()
    with (ROOT/'derived/historical_removal_observations.csv').open('w') as f:
        writer=csv.DictWriter(f,histfields);writer.writeheader()
        for r in form.values():
            if r['status']!='downloaded':continue
            x=r['fields'];text=x.get('descriptionClassSecurity') or '';hint=class_hint(text)
            issuers.add(x.get('issuer/cik'));histcounts[hint]+=1;count+=1
            writer.writerow(dict(event_local_class_key='SEC_FORM25_CLASS:'+r['accession'],accession=r['accession'],
                issuer_cik=x.get('issuer/cik'),issuer_name=x.get('issuer/entityName'),class_text=text,class_text_hint=hint,
                exchange_cik=x.get('exchange/cik'),exchange_name=x.get('exchange/entityName'),
                filing_date=r['filing_date'],acceptance_at_utc=r.get('acceptance_at_utc'),
                signature_date=x.get('signatureData/signatureDate'),rule_provision=x.get('ruleProvision'),
                effective_listing_start='',effective_delisting_date='',ticker='',terminal_cashflow='',
                source_path=r['path'],source_sha256=r['sha256'],history_status='REMOVAL_NOTIFICATION_OBSERVATION_NOT_QUALIFICATION_INTERVAL'))
    result=dict(as_of_utc=now(),directory_rows=len(rows),directory_footer=lines[-1],
                current_join_and_text_hint_counts=dict(q),historical_removal_documents=count,
                historical_removal_distinct_issuer_ciks=len(issuers),historical_class_text_hint_counts=dict(histcounts),
                accepted_historical_membership_intervals=0,
                warning='Text hints are neither certified common-stock type nor continuous historical listing; no issuer/name fuzzy matching, no current-map historical backfill.')
    (ROOT/'derived/identity_quality.json').write_text(json.dumps(result,indent=2))
    print(result,flush=True)


if __name__=='__main__':run()
