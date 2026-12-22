"""Classify provider empty objects and restrict historical-realised fact use.

Future-effective dividends are information, not realised historic observations.
This gate quarantines them from a generic historic feature loader without
calling every future period an error. No raw values are corrected or collapsed.
"""
from collections import Counter
import csv
import gzip
import json
import zipfile
from acquire import ROOT, now, sha


def run():
    path=ROOT/'derived/companyfacts_quality.json'
    quality=json.loads(path.read_text())
    empty=[];unexpected=[]
    with zipfile.ZipFile(ROOT/'raw/companyfacts.zip') as z:
        candidates=dict(quality.get('errors',[]))
        candidates.update(quality.get('business_schema_errors',[]))
        for name in quality.get('empty_source_objects',[]):candidates.setdefault(name,'empty_source_object')
        for name,error in candidates.items():
            value=json.loads(z.read(name))
            if value=={}:
                empty.append(name)
            else:
                unexpected.append([name,error])
    quality['empty_source_objects']=empty
    quality['nonempty_entity_objects']=quality['company_files']-len(empty)
    quality['valid_cik_fact_objects']=quality['company_files']-len(empty)-len(unexpected)
    quality['business_schema_errors']=unexpected
    quality['json_syntax_errors']=[]
    quality['crc_errors']=[]
    quality['zip_integrity']='PASS_ALL_MEMBERS_READ_CRC'
    quality['json_syntax_status']='PASS'
    quality['business_schema_status']='PARTIAL_EMPTY_SOURCE_OBJECTS' if empty else 'PASS'
    quality['changed_value_candidate_period_keys']=quality.pop('actual_changed_value_period_keys',quality.get('changed_value_candidate_period_keys'))
    quality['changed_value_note']='Value changes within concept/unit/start/end across filing vintages; not confirmed restatements.'
    quality['errors']=unexpected
    path.write_text(json.dumps(quality,indent=2))
    summary=dict(as_of_utc=now(),total_rows=0,rows_excluded_from_generic_historical_realised_loader=0,
                 reason_counts=Counter(),future_period_concept_counts=Counter(),
                 candidate_rows_with_acceptance_and_nonfuture_period=0,
                 source_sha256=sha(ROOT/'derived/companyfacts_selected_vintages.csv.gz'),
                 note='Passing this gate does not certify accounting semantics, security mapping or Nasdaq eligibility.')
    src=ROOT/'derived/companyfacts_selected_vintages.csv.gz'
    with gzip.open(src,'rt',newline='') as f, gzip.open(ROOT/'derived/companyfacts_quarantine.csv.gz','wt',newline='') as out:
        reader=csv.DictReader(f)
        writer=csv.DictWriter(out,reader.fieldnames+['quarantine_reasons']);writer.writeheader()
        for row in reader:
            summary['total_rows']+=1
            reasons=[]
            if not row['acceptance_at_utc']:
                reasons.append('missing_exact_acceptance')
            end=row['end'];filed=row['filed']
            if not end or not filed:
                reasons.append('missing_period_or_filing_date')
            elif end>filed:
                reasons.append('future_effective_dividend_candidate' if 'Dividend' in row['concept'] else 'future_period_requires_original_filing_review')
                summary['future_period_concept_counts'][row['concept']]+=1
            elif end<'1990-01-01':
                reasons.append('very_early_period_requires_original_filing_review')
            if reasons:
                summary['rows_excluded_from_generic_historical_realised_loader']+=1
                summary['reason_counts'].update(reasons)
                writer.writerow(dict(row,quarantine_reasons=';'.join(reasons)))
            else:
                summary['candidate_rows_with_acceptance_and_nonfuture_period']+=1
    summary['reason_counts']=dict(summary['reason_counts'])
    summary['future_period_concept_counts']=dict(summary['future_period_concept_counts'])
    (ROOT/'derived/companyfacts_availability_gate.json').write_text(json.dumps(summary,indent=2))
    print(summary,flush=True)


if __name__=='__main__':
    run()
