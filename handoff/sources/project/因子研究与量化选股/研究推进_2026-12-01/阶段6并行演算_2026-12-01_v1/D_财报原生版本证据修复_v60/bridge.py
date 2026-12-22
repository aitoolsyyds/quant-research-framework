"""Native report supply for D49/D51. This module opens no inputs."""
from collections import defaultdict
from copy import deepcopy
from fractions import Fraction
from types import SimpleNamespace

VERSION='D60_FISCAL162_NATIVE_VERSION_CONTEXT_V1'
DIRECT='BOUND_CANDIDATE_CLOCKED'
UNKNOWN_REPORT_REASONS={'NO_ACTIVE_DECLARED_REPORT','SOURCE_NO_ACTIVE_AUTHOR_MODEL_REPORT'}

def grouped_index(native, tables, evidence, sessions, origin):
    indexed, diagnostics=native.bind_tables(*tables,evidence,sessions,origin=origin)
    by_native=defaultdict(list)
    for row in diagnostics:
        by_native[row['target']].append(row)
    by_report=defaultdict(dict)
    for (sid,dim,rp),rows in indexed.items():
        by_report[sid][dim,rp]=rows
    return by_report,by_native

def context_class(native,d51):
    base=d51.base
    class NativeContext(base.Context):
        def __init__(self,sid,signal,by_report,sessions,units,origin,scope_notices,exact_notices):
            self.origin=origin
            self.sid=sid
            self.signal=signal
            self.fields=base.FIELD_UNION
            self.units=units
            self._prepared=SimpleNamespace(sessions=tuple(zip(*sessions,strict=True)))
            self._days=tuple(sessions[0])
            self._models={}
            self._selected={}
            self._cell_memo={}
            self._native_rows={}
            self._scope_notices=scope_notices
            self._exact_notices=exact_notices
            self.catalog=[]
            self.catalog_keys={}
            self.context_issue=None
            self._report_axis(by_report)

        def _report_axis(self,groups):
            month_keys=set()
            for (dim,rp),rows in sorted(groups.items(),key=lambda x:(str(x[0][0]),str(x[0][1]))):
                visible=[r for r in rows if r['clock'] is not None and r['clock']<=self.signal]
                possible_unknown=[r for r in rows if r['clock'] is None and
                                  (r['filing'] is None or r['filing']<=self.signal.date())]
                if not visible and not possible_unknown:
                    continue
                if not isinstance(rp,base.date) or dim not in base.ACCOUNTING:
                    self.context_issue='NATIVE_REPORT_AXIS_UNBOUND'
                    continue
                month=(dim,rp.year,rp.month)
                if month in month_keys:
                    self.context_issue='CONFLICT_MULTIPLE_NATIVE_REPORTS_IN_FISCAL_MONTH'
                    continue
                month_keys.add(month)
                eligible=[r for r in visible if r['state']==DIRECT]
                visible_labels={r['fact']['fiscalperiod'] for r in eligible}
                if len(visible_labels)>1:
                    self.context_issue='CONFLICT_VISIBLE_FISCAL_PERIOD_LABELS'
                    continue
                label=next(iter(visible_labels),None)
                if label is None:
                    labels={r['fact'].get('fiscalperiod') for r in (*visible,*possible_unknown)}
                    if len(labels)!=1 or not next(iter(labels)):
                        self.context_issue='NATIVE_REPORT_AXIS_UNBOUND'
                        continue
                    label=next(iter(labels))
                unique=tuple(sorted(r['ordinal'] for r in (*visible,*possible_unknown)))
                membership=min((r['clock'] for r in eligible),default=None)
                row=dict(dimension=dim,reportperiod=rp.isoformat(),fiscalperiod=label,
                         known_at=membership.isoformat() if membership else None,
                         clock_bound=membership is not None,
                         locator='D59:REPORT:'+self.sid+':'+dim+':'+rp.isoformat(),
                         report_evidence_ordinals=unique)
                self.catalog.append(row)
                self.catalog_keys[dim,rp.isoformat()]=row
                self._native_rows[dim,rp.isoformat()]=rows

        def _cell(self,dim,rp,field):
            key=(dim,rp,field)
            if key not in self._cell_memo:
                rows=self._native_rows[dim,rp]
                result=native.visible_field(rows,field,self.units.get(field),self.signal,
                     d51.select_with_clearance,self._exact_notices,self._scope_notices)
                if result['origin']!=self.origin:
                    raise ValueError('D60_CONTEXT_FIELD_ORIGIN_DRIFT')
                used=set(result['version_ordinals'])
                refs=[r for r in rows if r['ordinal'] in used]
                clocks=[r for r in refs if r['clock'] is not None]
                days=sorted({r['filing'] for r in clocks if r['filing'] is not None})
                # The OSAP quarterly proxy requires the selected filing day.
                # A latest-day tie or an unclocked contender must carry uncertainty.
                latest=[r for r in clocks if days and r['filing']==days[-1]]
                filing=(days[-1].isoformat() if len(latest)==1 and len(clocks)==len(refs) else None)
                self._cell_memo[key]=dict(result,filing_date=filing,source_rows=refs)
            return self._cell_memo[key]

        def select(self,fields):
            fields=tuple(sorted(fields))
            if fields not in self._selected:
                prepared={}
                for dim,rp in self.catalog_keys:
                    cells={f:self._cell(dim,rp,f) for f in fields}
                    prepared[dim,rp]=dict(field_cells=cells,
                        values={f:str(c['value']) if c['state']=='VALID' else None for f,c in cells.items()})
                self._selected[fields]=prepared
            return self._selected[fields]

        def cells(self,row,dim,rp,fields,*,anchor=None,policy='MONTH_START'):
            out={}
            report=self.catalog_keys[dim,rp]
            for field in fields:
                c=row['field_cells'][field]
                src=[]
                for r in c['source_rows']:
                    fact=r['fact'];quality=r['quality']
                    src.append(dict(parquet_physical_ordinal=r['ordinal'],raw_source_row_group=fact.get('source_row_group'),
                      raw_source_row_offset=fact.get('source_row_offset'),decoded_native_id=r['decoded_native_id'],
                      issuer_currency_basis=r['entity_boundary'],filing_day=r['filing'].isoformat() if r['filing'] else None,
                      reporting_currency_snapshot=r['currency'],vintage_binding_state=r['state'],
                      modeled_version_clock=r['clock'].isoformat() if r['clock'] is not None else None,
                      parse=quality.get(field),domain=quality.get('domain__'+field),
                      source_key_locator=r['source_evidence'].get('source_key_locator'),
                      revision_state=fact.get('revision_state'),history_use_restriction=fact.get('history_use_restriction')))
                model=self.model(anchor,policy) if anchor is not None else None
                ref=dict(dimension=dim,reportperiod=rp,field=field,source_ref=dict(
                     namespace='D59_NATIVE_FIELD',input_origin=self.origin,locator=report['locator'],
                     selected_filing_day=c['filing_date'],selection_reason=c['reason'],cell_state=c['state'],
                     used_versions=src,notice_locators=c.get('notice_locators',[])),
                     native_assumed_available_at=c.get('selection_clock'),model_anchor_next_session_close=model)
                out[field]=dict(value=base.D31.number(str(c['value'])) if c['state']=='VALID' else None,
                                state=c['state'],refs=(ref,))
            return out

        def membership(self,dim,rp,anchor):
            row=self.catalog_keys[dim,rp]
            return [dict(source_ref=dict(namespace='D59_NATIVE_REPORT_CATALOG',input_origin=self.origin,
                  locator=row['locator'],version_ordinals=row['report_evidence_ordinals'],
                  clock_bound=row['clock_bound']),dimension=dim,reportperiod=rp,field=None,
                  requested_field='ROW_MEMBERSHIP_ONLY',native_assumed_available_at=row['known_at'],
                  model_anchor_next_session_close=self.model(anchor,'MONTH_END'))]
    return NativeContext

def calculate(native,d51,tables,evidence,sessions,requests,units,*,origin,
              complete_native_catalogs=(),scope_notices=(),exact_notices=()):
    """One memoized native report supply per security and score clock."""
    base=d51.base
    reports,diagnostics=grouped_index(native,tables,evidence,sessions,origin)
    NativeContext=context_class(native,d51)
    ctxs={}
    result=[]
    seen=set()
    complete=set(complete_native_catalogs)
    for q in requests:
        base._keys(q,'source_id security_id period_id signal_at')
        name,sid,period=q['source_id'],q['security_id'],q['period_id']
        key=name,period,sid
        if key in seen or name not in base.SOURCES or sid not in diagnostics and sid not in complete:
            raise ValueError('D59_EXACT_UNIQUE_REQUEST_KEY')
        seen.add(key)
        t=base.D31.target_month(period)
        signal=base.D31.aware(q['signal_at'])
        if signal.year*12+signal.month-1<t:
            raise ValueError('FUTURE_TARGET_PERIOD')
        spec,output_unit=base.B36.SPECS[name],base.UNITS[name]
        reason=None
        ck=(sid,signal)
        if ck not in ctxs:
            ctxs[ck]=NativeContext(sid,signal,reports.get(sid,{}),sessions,units,origin,scope_notices,exact_notices)
        ctx=ctxs[ck]
        case_diag=diagnostics.get(sid,())
        counts=sorted({r['currency'] for r in case_diag if r['state']==DIRECT and r['clock']<=signal})
        actual_currencies=tuple(counts)
        local_scope=[r['ordinal'] for r in case_diag if r['state'].startswith('HELD') and
                     (r['clock'] is None or r['clock']<=signal)]
        if not ctx.catalog and sid not in complete:
            reason=('NATIVE_REPORT_IDENTITY_OR_CONTEXT_NOT_PROVED'
                    if local_scope else 'NATIVE_REPORT_CATALOG_COVERAGE_NOT_PROVED')
        elif ctx.context_issue:
            reason=ctx.context_issue
        elif len(actual_currencies)>1:
            reason='NATIVE_SNAPSHOT_CURRENCY_CONFLICT'
        elif any(units.get(f)!=base.UNIT_FIELDS or
                 type(units[f]['consumer_scale_power10']) is not int for f in base.EFFECTIVE[name]):
            reason='FIELD_UNIT_OR_ROLE_MISMATCH'
        raw=None; state='HELD'; used=[];details={}
        if reason is None and not ctx.catalog:
            reason,state='SOURCE_NO_REPORTS_IN_PROVEN_NATIVE_CATALOG','SOURCE_NULL'
        elif reason is None:
            fields=(spec.get('source_entry') or {}).get('numeric_fields',['assets'])
            selected=ctx.select(fields)
            mod,op=base.D31.components(spec)
            if spec['kind']=='finance':
                value,state,reason,used,details=ctx._jkp(spec,mod,op,spec['source_entry'],selected,sid,t,signal)
            elif spec['kind']=='osap_finance':
                value,state,reason,used,details=ctx._osap(spec,mod,op,spec['source_entry'],selected,sid,t)
            else:
                exact=ctx._asset(spec,op,selected,sid,period,t,q['signal_at'])
                value=Fraction(exact['raw_exact']) if exact['raw_exact'] is not None else None
                state,reason,used,details=(exact[k] for k in ('state','reason','used','details'))
            raw=Fraction(value) if value is not None else None
        # A coverage gap is not a proved absent report. Explicit field NULL/zero
        # formula results keep their own frozen state and reasons.
        no_report=any(x in reason for x in UNKNOWN_REPORT_REASONS) if reason else False
        if state=='SOURCE_NULL' and sid not in complete and (no_report or not used):
            state,reason,raw='HELD','NATIVE_REPORT_CATALOG_COVERAGE_NOT_PROVED:'+reason,None
        clock=[base.D31.aware(ref[k]) for ref in used
            for k in ('native_assumed_available_at','model_anchor_next_session_close') if ref.get(k)]
        if any(v>signal for v in clock):
            state,reason,raw='HELD','REQUIRED_EFFECTIVE_CLOCK_AFTER_SIGNAL',None
        result.append(dict(source_id=name,period_id=period,security_id=sid,
            component_id=output_unit['components'][0],source_version=output_unit['source_version'],
            project_version=output_unit['project_version'],parameters=deepcopy(output_unit['parameters']),
            context_version=VERSION,origin=origin,signal_available_at=signal.isoformat(),raw_kind='rational_exact',
            raw_value=raw,raw_exact=str(raw) if raw is not None else None,
            raw_numerator=str(raw.numerator) if raw is not None else None,
            raw_denominator=str(raw.denominator) if raw is not None else None,
            state=state,reason=reason,latest_input_available_at=max(clock).isoformat() if clock else None,
            actual_published_at=None,actual_available_at=None,unit_basis=output_unit['output_unit'],
            native_reporting_currency_snapshot=actual_currencies[0] if len(actual_currencies)==1 else None,
            historical_currency_or_entity_proven=False,used=used,details=details,
            native_held_candidate_ordinals=local_scope if not ctx.catalog else []))
    return result,dict(contexts=len(ctxs),keys=len(seen),candidate_diagnostic_pairs=len(evidence),
        cell_memos=sum(len(x._cell_memo) for x in ctxs.values()),origin=origin)
