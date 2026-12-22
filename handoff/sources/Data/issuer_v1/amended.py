"""Supplement missing XBRL cover labels from issuer disclosures, retaining the first observations and all gaps."""
from issuer_v1.flag_covers import *
RAW='43fa0ce29a9b40650ace15391678d3cfe1d78137feffccc144ed95e0fad1e26f'
FIELDS='ee2e055a471658d0e7d5a306d0a2078e741da268d751e9f56702256fef00b8fb'
KIND='anomaly_v1'
INTENT=('historical_volume_exceptions','filing_class_observation')
require(SCOPES.setdefault(KIND,INTENT)==INTENT,'purpose collision')
def registry(src,first,web):
    base=SEC/'信息披露时间/20261213-r1/submissions-20261212'
    ready=src.read(base/'已核下载.json','6441b7d0422e65d9120f18cf5187cadd6a00d4a2db09054db3c6ce2cc5c975ef')
    config=src.read(base/'来源.json',ready['source'])
    path=src.pin(base/'submissions.zip',ready['digest'])
    require(config['url']=='https://www.sec.gov/Archives/edgar/daily-index/bulkdata/submissions.zip' and ready['crc'] and
           path.stat().st_size==config['release']['bytes'] and ready['digest']=='6afb3649c235d1d68e58e407c8221dd935b0c01888b09cb743f3281409195f31','SEC submission version')
    requested={a:v['public_filing_index'].split('/data/')[1].split('/')[0].zfill(10) for a,v in first['filings'].items()}
    aux=web['extra']
    for item in ('announcement','supplemental_cover'):
        requested[aux[item]['accession']]=aux['cik']
    result={}
    with zipfile.ZipFile(path) as z:
        require(len(z.filelist)==ready['entries'],'SEC ZIP file count')
        for cik in sorted(set(requested.values())):
            member='CIK'+cik+'.json'
            doc=json.loads(z.read(member))
            require(int(doc['cik'])==int(cik),'SEC submissions owner')
            f=doc['filings']['recent']
            for a,c in requested.items():
                if c!=cik:continue
                require(f['accessionNumber'].count(a)==1,'SEC accession')
                ix=f['accessionNumber'].index(a)
                body=f['primaryDocument'][ix]
                require(Path(body).name==body and body.endswith('.htm'),'primary report')
                url='https://www.sec.gov/Archives/edgar/data/'+str(int(cik))+'/'+a.replace('-','')+'/'+body
                at=datetime.fromisoformat(f['acceptanceDateTime'][ix].replace('Z','+00:00'))
                require(at.year in (2019,2020) and at.tzinfo is not None,'development segment')
                row=dict(member=member,form=f['form'][ix],accession=a,filed=f['filingDate'][ix],period_end=f['reportDate'][ix],
                    accepted_utc=at.astimezone(timezone.utc).isoformat(),primary_uri=url,source_received=ready['at'],historical_received_at=None,
                    xbrl=bool(int(f['isXBRL'][ix])),inline=bool(int(f['isInlineXBRL'][ix])))
                if a in first['filings']:
                    v=first['filings'][a]
                    require(v['cik_sha256']==sha(cik.encode()) and v['acceptance_utc']==row['accepted_utc'] and
                            all(v[k]==row[k] for k in ('form','filed','period_end','accession')),'SEC filing time')
                else:
                    doc=only((aux[k] for k in ('announcement','supplemental_cover') if aux[k]['accession']==a),'8-K')
                    require(doc['uri']==url and row['form']=='8-K','other filings')
                result[a]=row
    require(len(result)==23 and sum(x['inline'] for x in result.values() if x['accession'] in first['filings'])==5,'registry size')
    return result
def reconcile(first,web,records):
    lookup={v['accession']:v for v in web['covers']}
    needs={a for a,v in first['filings'].items() if v['alignment']!='aligned_filing_labels_only'}
    require(set(lookup)==needs and len(lookup)==len(web['covers'])==13,'targeted cover set')
    for a,h in lookup.items():
        require(records[a]['primary_uri']==h['uri'],'source conflict')
        if records[a]['form']=='10-K/A':
            require(not records[a]['xbrl'] and first['filings'][a]['amended'] and records[a]['filed']=='2020-09-08','amendment version')
        else:require(records[a]['xbrl'],'unflagged non-XBRL')
    extra=web['extra']
    announcement=extra['announcement']
    later=extra['subsequent_statement']
    second=extra['supplemental_cover']
    notice=extra['exchange_notice']
    require(later['uri']==records[later['accession']]['primary_uri'] and announcement['ratio_new_per_old']==later['ratio_new_per_old']==notice['ratio_new_per_old']==[1,40],'split ratio')
    require(records[announcement['accession']]['filed']=='2019-12-12'<notice['day']<notice['market_effective_date']==announcement['market_open']=='2019-12-16'
           and later['described_implementation']=='2019-12-17' and notice['identifier_changed'],'market and implementation dates')
    require(records[second['accession']]['filed']=='2020-02-12' and second['venue']=='NASDAQ' and second['type']=='common stock','supplemental cover')
    cells=[]
    for original in first['cells']:
        row=original.copy()
        a=row['prior_filing']
        issued=records[a]
        doc=first['filings'][a]
        require(issued['filed']<row['day'] and doc['acceptance_ny'][:10]<row['day'] and doc['cik_sha256']==row['cik_sha256'],'crossed day or owner')
        row.update(primary_document=issued['primary_uri'],common_class=None,same_day_public_time_unproven=row['other_filings_dated_same_day']>0,
            additional_source=None,continuous_membership=None,actual_unadjusted_volume=None,signal_available_at=None,qualified_for_use=False)
        if a not in lookup:
            row['corroboration']='prior_sec_labels'
        else:
            h=lookup[a]
            matches=[q for q in h['common_classes'] if sha(q['symbol'].encode())==row['symbol_sha256']]
            if len(matches)==1 and h['venue_reported']=='NASDAQ' and h['equity_title_seen']:
                row['corroboration']='prior_rendered_cover'
                row['common_class']=matches[0]['series']
                if len(h['common_classes'])>1:require(row['securities_for_cik']>1 and matches[0]['series'] in ('Class A','Class B'),'multiple classes')
            elif row['cik_sha256']==sha(extra['cik'].encode()) and row['symbol_sha256']==sha(extra['symbol'].encode()):
                if records[second['accession']]['filed']<row['day']:
                    row['corroboration']='separate_8k_cover'
                    row['additional_source']=second['uri']
                elif notice['day']<row['day'] and notice['market_effective_date']<row['day']:
                    row['corroboration']='exchange_announcement_only'
                    row['additional_source']=notice['url']
                else:row['corroboration']='unresolved'
            else:row['corroboration']='unresolved'
        cells.append(row)
    require(len(cells)==84 and all(c['tradeability'] is None and c['correction'] is None and not c['eligible_for_scoring'] and
        c['signal_available_at'] is None and c['eligibility'] is False for c in cells),'no signal or fills')
    return cells
def material_extra():
    personal_checks()
    src=Sources()
    fixed(src)
    for q in ('issuer_v1/amended.py','issuer_v1/anomaly_days.py','issuer_v1/flag_covers.py','issuer_v1/receipt.py','issuer_v1/pair.py','issuer_v1/basis.py'):
        src.code(q)
    first=src.read(BASE/'flag-corroboration.json',RAW)
    web=src.read(BASE/'supplemental-fields.json',FIELDS)
    verify_sources(first['sources'])
    for k,v in first['sources'].items():
        require(src.pins.setdefault(k,v)==v,'original source rebinding')
    dm,dp=get_parent(src,'diagnostics',DKEY)
    pm,pp=get_parent(src,'personal',PKEY)
    policy=rights(src,src.read(DATA/'personal-scope.json',PLAN),dm)
    require(pm['summary'] and not any(pm['permissions'].values()),'personal scope')
    records=registry(src,first,web)
    cells=reconcile(first,web,records)
    require(all(v['finra_status']==('no_symbol_row' if v['flag']=='zero' else 'positive_off_exchange') for v in cells),'off-exchange mismatch')
    counts={}
    for lane in ('long','short'):
        group=[v for v in cells if v['lane']==lane]
        counts[lane]=dict(cells=len(group),security_keys=len({v['id_sha256'] for v in group}),flags=dict(Counter(r['flag'] for r in group)),
           cover_basis=dict(Counter(r['corroboration'] for r in group)),same_day_filing=sum(r['same_day_public_time_unproven'] for r in group),
           multiple_securities=sum(r['securities_for_cik']>1 for r in group),positive_off_exchange=sum(r['finra_status']=='positive_off_exchange' for r in group),
           qualified=0,consolidated_volume_verified=0)
    results=dict(schema='02-volume-exceptions/1',scope=policy,definitions=dict(denominator='84 zero or positive below-one cells in the 02 volume archive, not the entire population',
        close_clock='use prior-day filing points for label corroboration only, separately flag same-day filings',
        finra='off-exchange public reporting is not consolidated volume. A missing symbol does not show a halt or zero trading.',
        revisions='No price or volume substitutions. Keep all original entries. Keep amended and prior dates distinct.'),
        counts=counts,regulator=first['regulator'],filing_evidence_sha256=RAW,registry=records,additional_public_facts_sha256=FIELDS,
        cells=cells,limits=LIMITS,not_yet_proven=['daily eligibility','historical first receipt','independent tape volume','trading capacity','exit or halt treatment'])
    summary=dict(version='02-flag-volume-20261222-v1',scope='Local personal research only during active subscription. Historical coverage only.',
        parent_volume=WIREPIN,personal=PKEY,diagnostics=DKEY,rights=RIGHTS,counts=counts,off_exchange_dates=15,correction_count=0,limits=LIMITS)
    return src,{'checks.json':encode(results)},summary
if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--publish',action='store_true')
    args=parser.parse_args()
    src,files,summary=material_extra()
    print('crosscheck',summary['counts'],len(src.pins))
    if args.publish:print(release(KIND,src,files,summary))
