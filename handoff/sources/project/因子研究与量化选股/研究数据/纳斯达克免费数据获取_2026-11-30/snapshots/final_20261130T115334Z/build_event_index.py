"""Index already-downloaded filing metadata for listing and reliability follow-up.

No event terms, share type or effective intervals are inferred from form/items.
"""
import csv
import gzip
import json
import zipfile
from collections import Counter
from acquire import ROOT,now


def run():
    counts=Counter();missing=[];seen=set()
    fields=['issuer_cik','current_entity_name','accession','form','filing_date','report_date',
            'acceptance_at_utc','items','candidate_kind','primary_document','original_url_candidate',
            'metadata_source_member','source_status']
    path=ROOT/'derived/listing_reliability_filing_index.csv.gz'
    with zipfile.ZipFile(ROOT/'raw/companyfacts.zip') as facts, zipfile.ZipFile(ROOT/'raw/submissions.zip') as sub, \
         gzip.open(path,'wt',newline='') as out:
        writer=csv.DictWriter(out,fields);writer.writeheader()
        for name in facts.namelist():
            if not name.endswith('.json'):continue
            cik=name[3:13]
            if name not in sub.NameToInfo:missing.append(name);continue
            entity=json.loads(sub.read(name));counts['entity_profiles']+=1
            pieces=[(name,entity['filings']['recent'])]
            pieces.extend((x['name'],json.loads(sub.read(x['name']))) for x in entity['filings']['files'] if x['name'] in sub.NameToInfo)
            for member,data in pieces:
                for i,form in enumerate(data.get('form',[])):
                    items=(data.get('items') or ['']*len(data['form']))[i]
                    tokens={x.strip() for x in items.split(',')};kinds=[]
                    if form in ['8-K','8-K/A']:
                        if '3.01' in tokens:kinds.append('LISTING_OR_STANDARDS_NOTICE_CANDIDATE')
                        if '4.02' in tokens:kinds.append('NONRELIANCE_NOTICE_CANDIDATE')
                    elif form in ['8-A12B','8-A12B/A','CERTNAS']:
                        kinds.append('REGISTRATION_OR_NASDAQ_CERTIFICATE_CANDIDATE_NO_TYPE_INFERENCE')
                    if not kinds:continue
                    acc=data['accessionNumber'][i];key=(cik,acc)
                    if key in seen:continue
                    seen.add(key)
                    primary=data['primaryDocument'][i]
                    writer.writerow(dict(issuer_cik=cik,current_entity_name=entity.get('name'),accession=acc,
                        form=form,filing_date=data['filingDate'][i],report_date=data['reportDate'][i],
                        acceptance_at_utc=data['acceptanceDateTime'][i],items=items,candidate_kind=';'.join(kinds),
                        primary_document=primary,
                        original_url_candidate=f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc.replace('-','')}/{primary}",
                        metadata_source_member=member,source_status='ACTUAL_METADATA_ORIGINAL_BODY_NOT_ACQUIRED_BY_THIS_INDEX'))
                    counts['issuer_accession_records']+=1
                    for kind in kinds:counts[kind]+=1
            if counts['entity_profiles']%5000==0:print('indexed entity profiles',counts['entity_profiles'],flush=True)
    result=dict(as_of_utc=now(),counts=dict(counts),missing_profile_members=missing,
                seed_scope='All companyfacts archive entity filenames, including inactive issuers; not just current Nasdaq directory',
                source_status='Actual filing metadata from retained submissions archive; URLs are candidates, not claimed downloaded bodies',
                restrictions='Item3.01 is not a complete delisting record. Item4.02 needs original affected-period/estimate review, no blanket company freeze. 8-A/CERTNAS does not certify common shares or continuous Nasdaq membership.')
    (ROOT/'derived/listing_reliability_index_quality.json').write_text(json.dumps(result,indent=2))
    print(result,flush=True)


if __name__=='__main__':run()
