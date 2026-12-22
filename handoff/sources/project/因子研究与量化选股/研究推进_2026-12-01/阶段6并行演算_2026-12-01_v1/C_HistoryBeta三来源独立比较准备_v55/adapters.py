"""Compare-only old wire projections. No files, mathematical kernels or readers.
History metadata comes from frozen D43->D42->D38/source contract, not invented
fields claimed as observed in the thin accepted Parquet.
"""
HISTORY_UNITS={
 'OSAP:2026.10:MeanRankRevGrowth':'weightedordinalrank',
 'OSAP:2026.10:RDAbility':'log-sales-growth perlogRDintensity slope'}
BETA_UNIT='PRICE_INDEX_RETURN_PER_TAIL_EXPOSURE'

def history_old(row,record,core):
    sid=row.get('source_id')
    if sid!=record['source_id']or sid not in HISTORY_UNITS:raise ValueError('EXACT_HISTORY_SOURCE')
    required={'source_id','security_id','period_id','origin','raw_decimal80_text','value_status','reason','signal_available_at','latest_input_available_at'}
    if not required<=set(row):raise ValueError('THIN_HISTORY_REQUIRED_COLUMNS')
    if row['origin']!='REAL':raise ValueError('HISTORY_REAL_ORIGIN')
    if record['kind']!='decimal80_text'or record['parameters']!={}or record['components']!=['raw_value']:raise ValueError('EXACT_HISTORY_DEFAULT_BINDING')
    r=dict(row)
    # D46 normalize defines empty scalar reason as an empty reason list.
    if r['reason']is None:r['reason']=[]
    elif isinstance(r['reason'],str):r['reason']=[r['reason']]if r['reason']else[]
    if 'unit_basis'in r and r['unit_basis']!=HISTORY_UNITS[sid]:raise ValueError('HISTORY_WIRE_UNIT_CONFLICT')
    r['unit_basis']=HISTORY_UNITS[sid]
    binding=dict(record,raw_kind='decimal80_text',component_id='raw_value',period_id='202012',metadata_bound_fields=['source_version','project_version','parameters','raw_kind','component_id'],origin_bound_by_pin=False)
    out=core.project_old(r,'HISTORY2',binding)
    if out['state']=='FINITE'and out['latest_input_available_at']is None:raise ValueError('HISTORY_FINITE_CLOCK_MISSING')
    out['projection_proof']={'wire_columns_observed':sorted(row),'metadata_bound_not_wire_observed':out['bound_fields']+(['unit_basis']if 'unit_basis'not in row else[]),'unit_source':'D43 outrow -> D42 real_context.SPECS -> frozen D38 SPECS','unit_not_generic_alias':True}
    return out

def beta_old(row,record,core):
    sid=row.get('source_id')
    if sid!=record['source_id']or sid!='OSAP:2026.10:BetaTailRisk':raise ValueError('EXACT_BETA_SOURCE')
    if record['kind']!='float64'or record['parameters']!={}or record['components']!=['value']:raise ValueError('EXACT_BETA_DEFAULT_BINDING')
    security=row.get('security_id');native=row.get('permaticker')
    if native is not None:
        if type(native)is int:expected='SHARADAR:'+str(native)
        elif type(native)is str and native.isascii()and native.isdigit():expected='SHARADAR:'+native
        else:raise ValueError('ASCII_NATIVE_ID')
        if security!=expected:raise ValueError('BETA_STABLE_ID_CONFLICT')
    if row.get('origin')!='REAL':raise ValueError('BETA_REAL_ORIGIN')
    if row.get('unit')!=BETA_UNIT:raise ValueError('BETA_OLD_DECLARED_UNIT_CONFLICT')
    binding=dict(record,raw_kind='float64',component_id='value',period_id='202012',metadata_bound_fields=['parameters','raw_kind','component_id'],origin_bound_by_pin=False)
    out=core.project_old(row,'BETA1',binding)
    if out['state']=='FINITE'and out['latest_input_available_at']is None:raise ValueError('BETA_FINITE_CLOCK_MISSING')
    out['projection_proof']={'metadata_bound_not_wire_observed':out['bound_fields'],'unit_source':'A47 native compact output literal unit, exact project/source version','NULL_semantics':'NATIVE_LT72_VALID_PAIRS stays NULL, never zero','reason_limit':'old compact wire omits reason; native-state fallback explicitly bound, not observed' ,'no_implicit_clock_fallback':True}
    return out

def compare_supplied(history_reference,beta_reference,new_decoded,records,core):
    """Supplied rows only. Actual reads need forthcoming exact commits/pins/scope.
    Future runner additionally validates all 3*2590 expected keys against records.
    """
    expected=[history_old(r,dict(records[r['source_id']],source_id=r['source_id']),core)for r in history_reference]
    expected += [beta_old(r,dict(records[r['source_id']],source_id=r['source_id']),core)for r in beta_reference]
    actual=[core.normalize_new(r)for r in new_decoded]
    result=core.compare_rows(expected,actual)
    for row in expected+actual:
        r=records.get(row['source_id'])
        if not r or row['security_id']not in r['scope_output_ids']or row['component_id']not in r['components']or row['period_id']!='202012'or row['parameters']!=r['parameters']:
            result['differences'].append({'kind':'OUTSIDE_EXACT_SOURCE_NATIVE_COMPONENT_PERIOD_PARAMETERS','source_id':row['source_id']})
    expectedkeys={(sid,p,c,'202012')for sid,r in records.items()for p in r['scope_output_ids']for c in r['components']}
    for name,rows in [('old',expected),('new',actual)]:
        if {(r['source_id'],r['security_id'],r['component_id'],r['period_id'])for r in rows}!=expectedkeys:result['differences'].append({'kind':'COMPLETE_EXPECTED_KEYS','side':name})
    from collections import Counter
    result['counts']=dict(Counter(x['kind']for x in result['differences']))
    result['status']='MATCH'if not result['differences']else'ISSUES'
    return result
