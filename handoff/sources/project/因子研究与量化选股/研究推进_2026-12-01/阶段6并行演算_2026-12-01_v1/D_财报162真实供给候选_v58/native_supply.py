"""D58 candidate raw-native supply boundary. No file reads and no formula calls."""
from bisect import bisect_right
from collections import defaultdict
from datetime import date, datetime
from decimal import Decimal
import re

ORD = 'parquet_physical_ordinal'
DECIMAL_BASIS = 'NATIVE_REPORTING_CURRENCY_NOT_ROW_CERTIFIED'
ENTITY_SCOPE = 'NATIVE_REPORTED_ENTITY_NO_CROSS_CLASS_BRIDGE'
DIRECT = 'DIRECT_NATIVE_MATCH_SNAPSHOT_ENTITY_CURRENCY_ONLY'
ASOF_MODEL = 'AR_FILING_DAY_STRICT_NEXT_NASDAQ_CLOSE_ASSUMPTION'

def utc(text):
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        raise ValueError('EXPLICIT_TIMEZONE_REQUIRED')
    return parsed

def require(ok, reason):
    if not ok:
        raise ValueError(reason)

def native_code(raw):
    return f'SHARADAR:{raw}' if type(raw) is int and raw>0 else None

def validity(fact, q, field, unit):
    # Same source meanings as A45. Distinguish a proved missing slot from a
    # field that was never supplied, and never carry a bad token into an operator.
    if (unit != dict(normalized_unit='currency',consumer_scale_power10=0,currency_basis=DECIMAL_BASIS)
        or type(unit.get('consumer_scale_power10')) is not int):
        return 'REJECTED_QUALITY','FIELD_UNIT_OR_ROLE_MISMATCH',None
    if field not in fact or field not in q or 'domain__'+field not in q:
        return 'CACHE_GAP','UNPROVED_FIELD_CACHE_GAP',None
    value, code, domain = fact[field],q[field],q['domain__'+field]
    if type(code) is not int or type(domain) is not int or code<0 or domain<0:
        return 'HELD_UNKNOWN','UNPROVED_PARSE_OR_DOMAIN',None
    if domain or code>=4:
        return 'REJECTED_QUALITY','FIELD_PARSE_OR_DOMAIN_REJECTION',None
    if code in (1,2,3):
        return ('SOURCE_MISSING','EXPLICIT_SOURCE_NULL',None) if value is None else (
            'HELD_UNKNOWN','FIELD_VALUE_PARSE_CONTRADICTION',None)
    if not isinstance(value,Decimal) or not value.is_finite():
        return 'HELD_UNKNOWN','VALID_FIELD_LACKS_FINITE_DECIMAL',None
    return 'VALID','DECIMAL256_SOURCE_VALUE',value

def model_close(sessions, filing):
    days,clocks=sessions
    idx=bisect_right(days,filing)
    return clocks[idx] if idx<len(days) else None

def bind_tables(facts, quality, clocks, evidence, sessions, *, origin):
    """Join materialized ordinals once. ARTIFICIAL fixtures use native-shaped IDs.

    Origin is supplied by the explicit separate caller boundary. It is not
    inferred from identifier strings and does not grant access to any real files.
    """
    require(origin in ('ARTIFICIAL','REAL'),'UNKNOWN_INPUT_ORIGIN')
    tables=(facts,quality,clocks)
    axes=[t[ORD].to_pylist() for t in tables]
    axis=axes[0]
    require(axis==axes[1]==axes[2] and len(axis)==len(set(axis)),'FACT_QUALITY_CLOCK_ORDINAL_MISMATCH')
    by_ordinal={r[ORD]:r for r in evidence}
    require(len(by_ordinal)==len(evidence) and set(by_ordinal)==set(axis),'CANDIDATE_EVIDENCE_ORDINAL_MISMATCH')
    days,times=sessions
    require(days and len(days)==len(times) and all(t.date()==d and t.tzinfo for d,t in zip(days,times,strict=True))
            and all(x<y for x,y in zip(days,days[1:])),'SORTED_SESSION_CLOCKS_REQUIRED')
    indexed=defaultdict(list)
    diagnostic=[]
    for f,q,c in zip(*(t.to_pylist() for t in tables),strict=True):
        evidence_row=by_ordinal[f[ORD]]
        dec=native_code(f['native_security_id'])
        require(evidence_row['decoded_native_id']==dec,'DECODED_NATIVE_EVIDENCE_MISMATCH')
        require(c['actual_published_at'] is None and c['actual_available_at'] is None,
                'TRUE_PUBLICATION_IS_NOT_SUPPLIED')
        rp,dim,filing=f['reportperiod'],f['dimension'],f['date']
        public=f['public_date']
        ctime=c['research_assumed_available_at']
        same_key=bool(evidence_row['source_key_context_equal'])
        valid_period=(isinstance(rp,date) and isinstance(filing,date) and public==filing and rp<=filing)
        good_context=(valid_period and dim in ('ARY','ARQ') and f['revision_state']=='AR'
                      and f['history_use_restriction']==0 and type(f['row_issue_mask']) is int
                      and f['row_issue_mask']&768==0 and
                      all(q.get(k)==q.get('domain__'+k)==0 for k in ('ticker','dimension','date','reportperiod','fiscalperiod'))
                      and re.fullmatch(r'\d{4}-FY' if dim=='ARY' else r'\d{4}-Q[1-4]',f.get('fiscalperiod') or ''))
        good_clock=(good_context and ctime is not None and c['availability_model_status']==ASOF_MODEL
                    and ctime==model_close(sessions,filing))
        for r in evidence_row['candidate_native_states']:
            target=r['requested_native_id']
            currency=r['snapshot_currency']
            if not same_key:
                state='HELD_FACT_AND_KEY_LEXEME_CONFLICT'
            elif dec!=target or dec is None:
                state='HELD_DECODED_NATIVE_DIFFERS_OR_UNRESOLVED'
            elif (r['relation_state']!=DIRECT or not r['current_snapshot_ticker_match']
                  or f['native_key_state']!='EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME'):
                state='HELD_NATIVE_REPORT_ENTITY_SCOPE'
            elif not currency or not re.fullmatch(r'[A-Z]{3}',currency):
                state='HELD_SNAPSHOT_CURRENCY_UNBOUND'
            else:
                state='BOUND_CANDIDATE_CLOCKED' if good_clock else 'HELD_REPORT_CONTEXT_OR_CLOCK'
            rec=dict(ordinal=f[ORD],origin=origin,target=target,decoded_native_id=dec,dim=dim,
                rp=rp,filing=filing,clock=ctime if good_clock else None,state=state,fact=f,quality=q,
                currency=currency,entity_boundary=dict(scope=ENTITY_SCOPE,
                   application_identity=target,cik_snapshot_candidate=r.get('snapshot_cik_candidate'),
                   currency_basis=DECIMAL_BASIS,historical_entity_claim=False,historical_currency_claim=False),
                source_evidence=evidence_row)
            diagnostic.append(rec)
            # Cross-native facts remain evidence and never enter the target's own report index.
            if state in ('BOUND_CANDIDATE_CLOCKED','HELD_REPORT_CONTEXT_OR_CLOCK'):
                indexed[(target,dim,rp)].append(rec)
    return indexed,diagnostic

def visible_field(rows, field, unit, signal, selector, exact_notices=(), scope_notices=()):
    """Adapt one native report-field to the frozen D51 selector, with local holds."""
    if not rows:
        return dict(value=None,state='CACHE_GAP',reason='REPORT_OR_NATIVE_BINDING_NOT_PROVED',
                    field=field,version_ordinals=[],actual_published_at=None,actual_available_at=None)
    first=rows[0]
    require(all((r['target'],r['dim'],r['rp'])==(first['target'],first['dim'],first['rp']) for r in rows),
            'CROSS_REPORT_CELL_INPUT')
    known=[]
    untimed=[]
    for row in rows:
        if row['clock'] is None:
            if row['filing'] is None or row['filing']<=signal.date():
                untimed.append(row['ordinal'])
            continue
        if row['clock']>signal:
            continue
        state,why,value=validity(row['fact'],row['quality'],field,unit)
        known.append(dict(locator=f'D57:{row["ordinal"]}:{field}',ordinal=row['ordinal'],
            filing_day=row['filing'].isoformat(),available_at=row['clock'].isoformat(),
            known_at=row['clock'].isoformat(),quality=state,quality_reason=why,value=value))
    report_key=(first['target'],first['dim'],first['rp'],field)
    applies=[n for n in exact_notices if n['report_field_key']==report_key and utc(n['available_at'])<=signal]
    notices=[]
    for n in applies:
        resolution=n.get('resolution_locator')
        at=None
        if resolution is not None:
            correction=next((r for r in known if r['locator']==resolution),None)
            if (correction is not None and correction['quality']=='VALID'
                and utc(correction['available_at'])>utc(n['available_at'])):
                at=correction['available_at']
        notices.append(dict(locator=n['locator'],available_at=n['available_at'],
                            resolution_locator=resolution if at else None,resolution_at=at))
    result=selector(known,notices,signal)
    if result is None:
        state,reason,val,refs,nloc,at='CACHE_GAP','NO_VISIBLE_NATIVE_FIELD_VINTAGE',None,[],[],None
    else:
        state,reason,val=result['quality'],result['selection_reason'],result['value']
        refs=[r['ordinal'] for r in result['references']]
        nloc=[n['locator'] for n in result['notices']]
        at=result['knowledge_at']
    vintages_in_use=[r for r in rows if r['ordinal'] in refs]
    if untimed:
        state,reason,val='HELD_UNKNOWN','UNRESOLVED_NATIVE_REPORT_CONTEXT_OR_CLOCK',None
        refs=sorted(set(refs)|set(untimed))
    elif len({r['currency'] for r in rows if r['clock'] is not None and r['clock']<=signal})>1:
        state,reason,val='HELD_UNKNOWN','CROSS_VINTAGE_SNAPSHOT_CURRENCY_CONFLICT',None
    elif len({r['fact']['fiscalperiod'] for r in rows if r['clock'] is not None and r['clock']<=signal})>1:
        state,reason,val='HELD_UNKNOWN','VISIBLE_FISCAL_PERIOD_LABEL_CONFLICT',None
    elif val is not None:
        # D5 adopted scope review concerns a selected filing strictly predating a
        # known notice for this native ID. Unknown scope is never an exact D51
        # clearance, and unrelated/post-event filings remain independent.
        scoped=[n for n in scope_notices if n['native_id']==first['target']
                and utc(n['available_at'])<=signal
                and any(r['filing']<n['filing_day'] for r in vintages_in_use)]
        if scoped:
            state,reason,val='HELD_UNKNOWN','DEPENDENT_NONRELIANCE_SCOPE_REVIEW',None
            nloc.extend(n['locator'] for n in scoped)
            at=max([utc(at),*(utc(n['available_at']) for n in scoped)]).isoformat()
    return dict(value=val,state=state,reason=reason,field=field,version_ordinals=refs,notice_locators=sorted(set(nloc)),
                selection_clock=at,actual_published_at=None,actual_available_at=None)
