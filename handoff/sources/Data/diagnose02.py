"""One monthly and one daily historical diagnostic. No return columns and no rank or action decisions."""
import copy
from source02 import *
from windows02 import bars,actions
from fiscal02 import fiscal
from versions02 import audit_versions
from leaf02 import release,checked
from refresh02 import save_evidence
from verify_01 import verify
import argparse
RULES_SHA='79c740d8b9090cc9ad6ed6d9fee373ee79c112ede4dd52f1c4127f4856786cdd'
def field_map(primary,rows):
    mapping={}
    for name,source,unit,basis,date,usage in [
        ('permaticker','tickers','vendor id','master plus half-open period [from,to), class unresolved','observation and plan lock','identity'),
        ('ticker','tickers','code','historical hint, never a join key alone','observation and plan lock','locator'),
        ('class_venue','tickers','category','current class and venue do not establish eligibility','observation and plan lock','warning'),
        ('open_high_low_close','stocks','USD/share','split and stock dividend adjusted, excludes cash dividend and spinoff adjustments','required sessions','short close and bar checks'),
        ('volume','stocks','split-adjusted volume','same split basis as OHLC, quantity as supplied, not a trade amount','required sessions','liquidity check'),
        ('closeadj','stocks','USD/share','splits, dividends and spinoffs adjusted, snapshot only','twelve prior consecutive month ends','long input verification'),
        ('closeunadj','stocks','USD/share','not adjusted, never substitute for adjusted series','required sessions','count only'),
        ('lastupdated','stocks','date','late marker, not receipt or automatic evidence of a changed value','required sessions','warning'),
        ('events','actions','event-specific','cash dividend, split, transfer, spin, exit or rights, direct and counterparty kept separate','lookback through plan lock','presence only'),
        ('financials','fundamentals','report currency','ARY original annual and ARQ separate, same report period and version required, no FX imputation','2020-10-30','references only'),
        ('regulator_acceptance','fundamentals','ISO 8601 America/New_York','EDGAR filing reference, original and amendment not combined','filing acceptance only','time verification'),
        ('natr14','stocks','percent','seed 2018-01-02, formula check only, not released','observation','unknown risk'),
        ('MOM12_1','stocks','ratio','closeadj[-1m] / closeadj[-12m] - 1','long window','numeric verification'),
        ('ROC10','stocks','ratio','split-adjusted close[t] / close[t-10] - 1, prior stored percent divided by 100','short window','numeric verification')]:
        md=rows[source]
        mapping[name]=dict(table=source,snapshot=SNAP,snapshot_sha256=md['sha256'],snapshot_obtained_at=md['fetched'],
          field_unit=unit,basis=basis,observation=date,first_public_at=None,first_received_at=None,available_at=None,
          originally_observable_version=None,archive_status='observed historical archive only',quality='C',use=usage,
          permitted='isolated diagnostics only',valid_from=None,valid_until=None,raw_values_released=False)
    return dict(schema='02-field-dictionary/1',upstream=primary,snapshot=SNAP,columns=mapping,
        times='Dates are NY trading dates. Planned locks do not create data availability. UTC offsets explicit when known.',
        identity='SHA256(UTF8(security_id)) joined to frozen keys for each lane/day. No ticker-only reassignment.',
        sources='Manifest lists SHA-256 of source archives, field definitions, version comparison and partitions. Mixed archives hashed as opaque bytes only.',
        attribution='Use individual reference hashes to disambiguate filings and share classes. A conflict stays unresolved.',
        restrictions=['no ranking or current display','first receipt missing','point-in-time identity and action coverage unresolved','license not cleared for selection'],
        publication='Internal data quality and clock diagnosis only. Neither absence nor an empty issue list certifies eligibility.')
def collect():
    stages={}
    documents={}
    sources=[]
    with locked(MVP,False):
        known=verify()
        primary=json.loads((DATA/'current.json').read_bytes())
    def enrich(src,db,y,v,lane,day,times,sessions,ids,result,payload):
        if not sources:
            src.pin(DATA/'reference-01-79c740d8.md',RULES_SHA)
            gate=src.read(MVP/'Framework/02-receipt-5804cb30af7f1ed5.json','e895bdbb56563a8a7c654c1f4f06a819c510212c4d3c9f38397b83bf18988f9f')
            require(gate['program']['rules-v3.md']==RULES_SHA and gate['sha256']==EXPECTED,'versioned rule binding')
            sources.append(approved_inputs(src,y,v))
        tables=sources[0]
        records={r['id_sha256']:copy.deepcopy(r) for r in ids}
        all_ids=ident(db,src,tables,v,times,records)
        observed={sid for sid in all_ids if records[sha(sid.encode())]['scope']=='observation'}
        frozen=rawpanel(db,src,y,lane,times,observed,records)
        risk(db,src,y,lane,times,observed,records)
        prices=bars(db,src,tables,v,lane,times,sessions,records,observed,frozen)
        events=actions(db,src,tables,v,times,records,observed)
        changes=audit_versions(db,src,lane,times,observed,records)
        extra={}
        if lane=='short':extra['additional_exclusions']=exclusions(db,src,day,records)
        else:extra['financials']=fiscal(db,src,y,tables,day,times,observed,records)
        lines=[r for r in records.values() if r['scope']=='observation']
        require(len(lines)==result['counts']['observed'] and len(records)-len(lines)==result['counts']['outside'],'attribution loss')
        require(all(not t['eligible'] and not t['identity']['verified_for_ranking'] for t in records.values()),'scope')
        identity={name:sum(bool(row['identity'][name]) for row in lines) for name in [
          'stable_id_crosscheck','mapped_issuer','class_unique_in_snapshot','issuer_key_collision_risk','symbol_hint_differs','known_time',
          'initial_start_after_window','lock_segment_changed','source_issue','symbol_gap','venue_gap','verified_for_ranking']}
        identity['observation_interval_ends_by_lock']=db.execute("select count(*) from periods p join details d using(sid) where p.valid_from<=? and p.valid_to>? and p.valid_to<=?",[day,day,times['cutoff'][:10]]).fetchone()[0]
        identity['venue_hint']=dict(Counter(t['identity']['venue_hint'] for t in lines))
        identity['exchange_evidence']=dict(Counter(t['identity']['exchange_evidence'] for t in lines))
        identity['segment_changes']=sum(t['identity']['change_boundaries']>0 for t in lines)
        diagnostics=dict(missing_inputs=dict(Counter(t['reason'] or 'numeric_diagnostic_only' for t in lines)),
             price_difference_reasons=dict(Counter(t['reason'] or 'screened' for t in lines if t['prices']['reconciled'].get('different'))),
             complete_positive_ohlcv_no_direct_action_revision=sum(t['prices']['valid_adjusted_ohlcv']==len(times['input_sessions'])
                    and t['prices']['formula_fields_match'] and t['input_screen'] and
                    not any(t['archive_delta']['actions'].get(s) for s in ['OLD_ONLY','NEW_ONLY','CHANGED']) for t in lines))
        natr={name:sum(bool(row['risk'].get(name)) for row in lines) for name in ['numeric','present','cutoff_after_lock','available']}
        natr['source_cutoff']=dict(Counter(t['risk'].get('source_cutoff','unknown') for t in lines))
        natr['reasons']=dict(Counter(t['risk']['reason'] for t in lines))
        natr['versions']=dict(Counter(t['risk'].get('version','unavailable') for t in lines))
        require(result['gaps']==diagnostics['missing_inputs'] and times['signal_available_at'] is None,'summary')
        require(prices['old_screen_zero_volume_keys']==(0 if lane=='long' else 4) and prices['old_screen_zero_volume_bars']==(0 if lane=='long' else 6),'zero-volume regression')
        require(natr['available']==0 and natr['cutoff_after_lock']==(len(lines) if lane=='long' else 0),'risk veto')
        stages[lane]=dict(clock=times,rule=result['rule'],definition=result['definition'],counts=result['counts'],id_set_sha256=result['id_set_sha256'],
          identity=identity,prices=prices,events=events,delta=changes,risk=natr,diagnostics=diagnostics,
          scope='fixed snapshot only, unresolved keys remain in denominator',selection='blocked',candidate_count=None,
          known_qualified_for_rank=0,**extra)
        documents[lane+'.json']=encode(dict(lane=lane,observation=day,keys=list(records.values())))
    src,body,summary=build(enrich)
    # Verify byte-for-byte equivalence of all original keys without reusing any diagnostic output as a judgment.
    with locked(MVP,False):
        earlier=check_current(DATA,EXPECTED)
        require(primary==json.loads((DATA/'current.json').read_bytes()) and primary['sha256']==known['manifest_sha256'],'base release drift')
        require(earlier['lines']==summary and all(sha(v)==earlier['files'][k] for k,v in body.items()),'primary mismatch')
        require(all(src.pins[k]==v for k,v in earlier['sources'].items()),'primary source mismatch')
        src.pin(DATA/'current.json',known['entry'])
        src.pin(DATA/primary['manifest'],EXPECTED)
        for k,h in earlier['files'].items():src.pin((DATA/primary['manifest']).parent/k,h)
    for k in ['source02.py','windows02.py','versions02.py','fiscal02.py','verify_01.py','diagnose02.py','refresh02.py']:src.code(k)
    documents['fields.json']=encode(field_map(primary,sources[0]))
    overview=dict(version='20261222-dev-02-1',scope='2015-2020 development; no prices past observation, no events past lock',
       primary=primary,original_receiver_sha=known['receipt'],rule_snapshot=RULES_SHA,access='diagnostic_only',lines=stages,hold='unknown',exit='unknown',
       prediction_status='unvalidated',exceptions_preserved=['VMD','EQ','FLL'],businessquant='0 accepted, 51 pending in last verdict; no import',
       limitations=['archives are not proof of historical receipt','latest ticker, issuer and security class are not interchangeable',
         'signal_available_at is null','actions not certified exhaustive','risk numeric does not mean available','no rights grant'])
    documents['coverage.json']=encode(overview)
    return src,documents,overview
def compare_current(h,values):
    src,docs,summary=values
    src.code('leaf02.py')
    src.code('handoff.py')
    with locked(MVP,False):
        m=checked('diagnostics',h,False)
        require(m['summary']==summary and m['files']=={k:sha(v) for k,v in docs.items()} and src.pins==m['sources'],'non-reproducible')
        require(sha(docs['coverage.json'])==m['files']['coverage.json'],'overview')
    verify_sources(src.pins)
    with locked(MVP,False):
        require(m==checked('diagnostics',h,False),'changed during audit')
    print('same inputs and reconstructed payload',len(src.pins),len(docs),m['batch_id'])
if __name__=='__main__':
    p=argparse.ArgumentParser()
    g=p.add_mutually_exclusive_group(required=True)
    g.add_argument('--publish-initial',action='store_true')
    g.add_argument('--verify')
    g.add_argument('--check',action='store_true')
    args=p.parse_args()
    values=collect()
    if args.publish_initial:print(release('diagnostics',*values))
    elif args.verify:compare_current(args.verify,values)
    else:
        for k,x in values[2]['lines'].items():
            print(k,x['identity'],x['risk'],x['diagnostics'],x['events']['any_link'])
        print('bytes',{k:len(v) for k,v in values[1].items()})
