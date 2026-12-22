"""Class-specific nonnumeric SEC observations;no interval or ticker-only joins."""
import csv,hashlib,io,json,re,zipfile
from collections import Counter,defaultdict
from pathlib import Path
ROOT=Path(__file__).resolve().parent
OLD=ROOT.parent/'纳斯达克免费数据获取_2026-11-30'
TAGS=['TradingSymbol','SecurityExchangeName','Security12bTitle']

def hint(title):
    t=title.lower()
    for pattern,value in [(r'\b(?:depositary|depository)\b|\bads\b|\badr\b','DEPOSITARY_EXCLUDE'),
                          (r'\bpreferred\b|\bpreference\b','PREFERRED_EXCLUDE'),
                          (r'\bwarrants?\b','WARRANT_EXCLUDE'),(r'\brights?\b','RIGHT_EXCLUDE'),
                          (r'\bunits?\b','UNIT_EXCLUDE'),(r'\bnotes?\b|\bdebentures?\b|\bbonds?\b','DEBT_EXCLUDE')]:
        if re.search(pattern,t):return value
    if re.search(r'\bcommon\b|\bordinary\b',t):return 'COMMON_OR_ORDINARY_TEXT_CANDIDATE'
    return 'UNKNOWN_CLASS'

def main():
    path=ROOT/'raw/2025_12_notes.zip';ledger=[json.loads(x) for x in (ROOT/'requests.jsonl').read_text().splitlines()]
    source=next(r for r in ledger if r['name']==path.name and r['status']=='downloaded')
    csv.field_size_limit(128*1024*1024);facts=[]
    with zipfile.ZipFile(path) as z:
        def table(n):
            with z.open(n) as f:yield from csv.DictReader(io.TextIOWrapper(f,encoding='utf-8-sig'),delimiter='\t')
        subs={r['adsh']:r for r in table('sub.tsv')}
        dims={r['dimhash']:r for r in table('dim.tsv')}
        groups=defaultdict(list)
        for r in table('txt.tsv'):
            if r['tag'] in TAGS:
                facts.append(r);groups[(r['adsh'],r['dimh'],r['coreg'])].append(r)
    observations=[]
    for (acc,dimh,coreg),rs in sorted(groups.items()):
        vals={tag:sorted({r['value'] for r in rs if r['tag']==tag}) for tag in TAGS}
        s=subs[acc];complete=all(len(vals[t])==1 for t in TAGS)
        title=vals['Security12bTitle'][0] if len(vals['Security12bTitle'])==1 else ''
        ticker=vals['TradingSymbol'][0] if len(vals['TradingSymbol'])==1 else ''
        exchange=vals['SecurityExchangeName'][0] if len(vals['SecurityExchangeName'])==1 else ''
        multi_issuer=int(s['nciks'] or 0)>1 or bool(s['aciks'])
        unambiguous=complete and not coreg and not multi_issuer
        observations.append(dict(observation_class_key='SEC_NONNUM_CLASS:'+acc+':'+dimh+':'+coreg,
            accession=acc,issuer_cik=s['cik'],issuer_name=s['name'],sic_as_of_filing=s['sic'],
            fact_dimension_hash=dimh,fact_dimension_segments=dims.get(dimh,{}).get('segments',''),coreg=coreg,
            filing_number_of_ciks=s['nciks'],additional_filing_ciks=s['aciks'],multi_issuer_filing=multi_issuer,
            class_title=title,ticker=ticker,exchange_text=exchange,
            candidate_type_hint=hint(title) if unambiguous else 'AMBIGUOUS_OR_INCOMPLETE_CLASS_GROUP',
            values_by_tag=vals,triplet_values_unique=complete,unambiguous_triplet=unambiguous,
            nasdaq_text_observed='nasdaq' in exchange.lower(),
            REIT_screen='SIC6798_EXCLUDE_CANDIDATE' if s['sic']=='6798' else 'NOT_CLEARED_BY_NON6798_SIC',
            form=s['form'],filing_date=s['filed'],accepted_source_raw=s['accepted'],
            acceptance_utc=None,acceptance_status='NOT_YET_JOINED_TO_SUBMISSIONS',
            fact_time_metadata=[{k:r[k] for k in ['tag','ddate','datp','durp','iprx','context','dimh','version']} for r in rs],
            source_zip_sha256=source['sha256'],source_member='txt.tsv',source_format='SEC_FSDN_CURRENT_REPROCESSED_SNAPSHOT',
            interpretation='Class registration/filing observation only;multi-issuer filings require original entity-class allocation,no automatic primary-CIK assignment;no continuous membership,actual trading permission or permanent ID inferred.'))
    # Read only issuers with an actual Nasdaq-text observation,never the whole27m index.
    targets=defaultdict(set)
    for r in observations:
        if r['nasdaq_text_observed'] and r['unambiguous_triplet']:targets[r['issuer_cik']].add(r['accession'])
    acceptance={};provenance=[];errors=[]
    with zipfile.ZipFile(OLD/'raw/submissions.zip') as z:
        for cik,accessions in sorted(targets.items()):
            member=f'CIK{int(cik):010d}.json'
            try:
                j=json.loads(z.read(member));sets=[(member,j['filings']['recent'])]
                for x in j['filings'].get('files',[]):
                    if x['filingFrom']<='2025-12-31' and x['filingTo']>='2025-12-01':sets.append((x['name'],json.loads(z.read(x['name']))))
                for name,f in sets:
                    for i,a in enumerate(f['accessionNumber']):
                        if a in accessions:
                            acceptance[a]=f['acceptanceDateTime'][i]
                            provenance.append(dict(accession=a,issuer_cik=cik,submissions_member=name,acceptance_at_utc=f['acceptanceDateTime'][i],
                              primary_document=f['primaryDocument'][i],form=f['form'][i],filing_date=f['filingDate'][i]))
            except Exception as e:errors.append(dict(cik=cik,error=repr(e)))
    for r in observations:
        if r['accession'] in acceptance:r['acceptance_utc']=acceptance[r['accession']];r['acceptance_status']='EXACT_SUBMISSIONS_ACCESSION_MATCH'
    with (ROOT/'derived/fsdn_class_observations.jsonl').open('w') as f:
        for r in observations:f.write(json.dumps(r,ensure_ascii=False)+'\n')
    (ROOT/'derived/fsdn_acceptance_provenance.json').write_text(json.dumps(provenance,ensure_ascii=False,indent=2)+'\n')
    summary=dict(source_fact_rows=len(facts),observation_groups=len(observations),
       unique_filing_accessions=len({r['accession'] for r in observations}),
       unambiguous_triplets=sum(r['unambiguous_triplet'] for r in observations),
       multi_issuer_groups_quarantined=sum(r['multi_issuer_filing'] for r in observations),
       nasdaq_unambiguous=sum(r['nasdaq_text_observed'] and r['unambiguous_triplet'] for r in observations),
       nasdaq_class_hints=dict(Counter(r['candidate_type_hint'] for r in observations if r['nasdaq_text_observed'] and r['unambiguous_triplet'])),
       targeted_ciks=len(targets),exact_acceptance_accessions=len(acceptance),submissions_errors=errors,
       continuous_eligibility_intervals_produced=0,permno_bridges_produced=0,
       boundary='Ticker/title/exchange grouping preserves source dimensions and rejects ambiguous crossproducts;Nasdaq common-text is not REIT/eligibility clearance.')
    (ROOT/'derived/fsdn_class_observation_summary.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(summary,ensure_ascii=False,indent=2))

if __name__=='__main__':main()
