"""D60 candidate raw-native supply boundary. No file reads and no formula calls."""
from bisect import bisect_right
from collections import defaultdict
from datetime import date, datetime
from decimal import Decimal
import re

import pyarrow as pa

ORD = 'parquet_physical_ordinal'
DECIMAL_BASIS = 'NATIVE_REPORTING_CURRENCY_NOT_ROW_CERTIFIED'
ENTITY_SCOPE = 'NATIVE_REPORTED_ENTITY_NO_CROSS_CLASS_BRIDGE'
DIRECT = 'DIRECT_NATIVE_MATCH_SNAPSHOT_ENTITY_CURRENCY_ONLY'
ASOF_MODEL = 'AR_FILING_DAY_STRICT_NEXT_NASDAQ_CLOSE_ASSUMPTION'
BOUND = 'BOUND_CANDIDATE_CLOCKED'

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

def physical_ordinal(v):
    return type(v) is int and 0<=v<1<<63

def report_keys(dim,rp,row,context_equal):
    # A conflict holds its plausible report keys, never the full native.
    keys=set()
    if dim in ('ARY','ARQ') and type(rp) is date:
        keys.add((dim,rp))
    if not context_equal:
        loc=row.get('source_key_locator') or {}
        key_dim,key_rp=loc.get('k1'),loc.get('k3')
        if key_dim in ('ARY','ARQ') and type(key_rp) is str:
            try:
                keys.add((key_dim,date.fromisoformat(key_rp)))
            except ValueError:
                pass
    return sorted(keys)

def bind_tables(facts, quality, clocks, evidence, sessions, *, origin):
    """Join materialized ordinals once. ARTIFICIAL fixtures use native-shaped IDs.

    Origin is supplied by the explicit separate caller boundary. It is not
    inferred from identifier strings and does not grant access to any real files.
    """
    require(origin in ('ARTIFICIAL','REAL'),'UNKNOWN_INPUT_ORIGIN')
    tables=(facts,quality,clocks)
    require(all(ORD in t.column_names and t.schema.field(ORD).type==pa.int64() for t in tables),
            'FACT_QUALITY_CLOCK_ORDINAL_REQUIRES_INT64')
    axes=[t[ORD].to_pylist() for t in tables]
    axis=axes[0]
    require(all(physical_ordinal(v) for data in axes for v in data),'INVALID_FACT_QUALITY_CLOCK_ORDINAL')
    require(axis==axes[1]==axes[2] and len(axis)==len(set(axis)),'FACT_QUALITY_CLOCK_ORDINAL_MISMATCH')
    require(all(physical_ordinal(r.get(ORD)) for r in evidence),'INVALID_CANDIDATE_EVIDENCE_ORDINAL')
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
        # A filed version can have a verified research clock while its value,
        # identity, or report membership remains unusable.
        good_clock=(type(filing) is date and public==filing and q.get('date')==q.get('domain__date')==0
                    and ctime is not None and c['availability_model_status']==ASOF_MODEL
                    and ctime==model_close(sessions,filing))
        require(evidence_row.get('origin',origin)==origin,'MIXED_CANDIDATE_INPUT_ORIGIN')
        candidates=evidence_row['candidate_native_states']
        targets=[r['requested_native_id'] for r in candidates]
        require(all(isinstance(t,str) and re.fullmatch(r'SHARADAR:[1-9]\d*',t) for t in targets),
                'INVALID_NESTED_NATIVE_TARGET')
        require(len(set(targets))==len(targets),'DUPLICATE_NESTED_NATIVE_TARGET')
        for r in candidates:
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
                state=BOUND if good_clock and good_context else 'HELD_REPORT_CONTEXT_OR_CLOCK'
            rec=dict(ordinal=f[ORD],origin=origin,target=target,decoded_native_id=dec,dim=dim,
                rp=rp,filing=filing,clock=ctime if good_clock else None,state=state,fact=f,quality=q,
                currency=currency,entity_boundary=dict(scope=ENTITY_SCOPE,
                   application_identity=target,cik_snapshot_candidate=r.get('snapshot_cik_candidate'),
                   currency_basis=DECIMAL_BASIS,historical_entity_claim=False,historical_currency_claim=False),
                source_evidence=evidence_row)
            diagnostic.append(rec)
            # A decoded different native is diagnostic-only. An unresolved
            # decoded native can contribute only uncertainty when uniquely scoped
            # by the current-ticker candidate.
            possible_target=(dec==target or (dec is None and len(targets)==1
                             and r['current_snapshot_ticker_match'] is True))
            if possible_target:
                for scoped_dim,scoped_rp in report_keys(dim,rp,evidence_row,same_key):
                    indexed[(target,scoped_dim,scoped_rp)].append(dict(rec,dim=scoped_dim,rp=scoped_rp))
    return indexed,diagnostic

def visible_field(rows, field, unit, signal, selector, exact_notices=(), scope_notices=()):
    """Adapt one native report-field to the frozen D51 selector, with local holds."""
    if not rows:
        return dict(value=None,state='CACHE_GAP',reason='REPORT_OR_NATIVE_BINDING_NOT_PROVED',
                    field=field,version_ordinals=[],actual_published_at=None,actual_available_at=None,
                    origin=None,currency=None,entity_boundary=None,version_evidence=[])
    first=rows[0]
    origin=first.get('origin')
    require(origin in ('ARTIFICIAL','REAL') and all(r.get('origin')==origin for r in rows),
            'MIXED_FIELD_INPUT_ORIGIN')
    ordinals=[r.get('ordinal') for r in rows]
    require(all(physical_ordinal(v) for v in ordinals) and len(set(ordinals))==len(ordinals),
            'INVALID_OR_DUPLICATE_FIELD_VERSION_ORDINAL')
    require(all(r.get('decoded_native_id') in (None,r['target']) for r in rows),
            'CROSS_NATIVE_FIELD_VERSION_INPUT')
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
        if row['state']==BOUND:
            state,why,value=validity(row['fact'],row['quality'],field,unit)
        else:
            state,why,value='HELD_UNKNOWN',row['state'],None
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
    by_ordinal={r['ordinal']:r for r in rows}
    vintages_in_use=[by_ordinal[o] for o in refs]
    bound_visible=[r for r in rows if r['state']==BOUND and r['clock'] is not None and r['clock']<=signal]
    if (state=='HELD_UNKNOWN' and reason=='LATEST_FILING' and len(vintages_in_use)==1
        and vintages_in_use[0]['state']!=BOUND):
        reason=vintages_in_use[0]['state']
    if untimed:
        state,reason,val='HELD_UNKNOWN','UNRESOLVED_NATIVE_REPORT_CONTEXT_OR_CLOCK',None
        refs=sorted(set(refs)|set(untimed))
    elif len({r['currency'] for r in bound_visible})>1:
        state,reason,val='HELD_UNKNOWN','CROSS_VINTAGE_SNAPSHOT_CURRENCY_CONFLICT',None
    elif len({r['fact']['fiscalperiod'] for r in bound_visible})>1:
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
    used=[by_ordinal[o] for o in refs]
    currencies={r['currency'] for r in used}
    versions=[dict(ordinal=r['ordinal'],locator=f'D57:{r["ordinal"]}:{field}',origin=origin,
        decoded_native_id=r['decoded_native_id'],candidate_native_id=r['target'],binding_state=r['state'],
        model_clock=r['clock'].isoformat() if r['clock'] is not None else None,currency=r['currency'],
        entity_boundary=r['entity_boundary']) for r in used]
    return dict(value=val,state=state,reason=reason,field=field,version_ordinals=refs,notice_locators=sorted(set(nloc)),
                selection_clock=at,actual_published_at=None,actual_available_at=None,origin=origin,
                currency=next(iter(currencies)) if len(currencies)==1 else None,
                entity_boundary=used[0]['entity_boundary'] if len(used)==1 else None,version_evidence=versions)
