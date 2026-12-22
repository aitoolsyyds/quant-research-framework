"""PROPOSED domain specification, public fixtures only; not a production reader.

No provider SOURCE_NULL claims, no zero fill, no change to tail/OLS equations.
"""
import math
from datetime import datetime,timezone

DAILY={0:'VALID_PRICEINDEX_RETURN',1:'FIRST_OBSERVATION_OR_NO_PREVIOUS_CLASS_ROW',2:'NOT_CONSECUTIVE_XNAS_SESSION',3:'CURRENT_CLOSEADJ_QUALITY',4:'PREVIOUS_CLOSEADJ_QUALITY',5:'ASSUMED_CLOCK_NOT_READY',6:'INVALID_PRICEINDEX_ENDPOINT',7:'NON_XNAS_DATE'}
MONTHLY={0:'VALID_CONSECUTIVE_MONTH_LAST_OBSERVED_PRICEINDEX_RETURN',1:'NO_PREVIOUS_OBSERVED_CLASS_MONTH',2:'CALENDAR_MONTH_GAP',3:'CURRENT_ENDPOINT_QUALITY',4:'PREVIOUS_ENDPOINT_QUALITY',5:'ENDPOINT_TIME_NOT_READY',6:'INVALID_ENDPOINT'}
VERSION='PROJECT_SHARADAR_QUALITY_CONDITIONED_NATIVE_PRICEINDEX_TAIL_BETA120ROWS_v2'


def classify(value,status,mask,assumed_at,reference_at,*,daily=True,accepted_v16_rules=False):
    if reference_at.tzinfo is None:raise ValueError('aware reference clock required')
    codes=DAILY if daily else MONTHLY
    if not accepted_v16_rules:
        return 'HELD','NO_ACCEPTED_V16_ENDPOINT_RULE_PROVENANCE'
    if isinstance(status,bool)or not isinstance(status,int)or status not in codes:
        return 'HELD','UNKNOWN_RETURN_ENUM'
    if status:
        if value is not None:return 'HELD','REJECTED_ENUM_HAS_NON_NULL_VALUE'
        return 'KNOWN_EXCLUDED',codes[status]
    if value is None or not math.isfinite(float(value)):
        return 'HELD','VALID_ENUM_MISSING_OR_NONFINITE'
    if isinstance(mask,bool)or not isinstance(mask,int)or mask<0:
        return 'HELD','UNKNOWN_FIELD_MASK'
    if mask&800:return 'HELD','VALID_ENUM_CLOSEADJ_QUALITY_CONTRADICTION'
    if float(value)<-1:return 'HELD','POSITIVE_ENDPOINT_RETURN_CONTRADICTION'
    if assumed_at is None or assumed_at.tzinfo is None:
        return 'HELD','UNKNOWN_ASSUMED_CLOCK'
    if assumed_at>reference_at:return 'KNOWN_EXCLUDED','NOT_YET_AT_REFERENCE_CLOCK'
    return 'VALID',codes[0]


def reference_domain(rows,clock):
    out=[];valid=[]
    for r in rows:
        state,reason=classify(r['value'],r['status'],r['mask'],r['at'],clock,accepted_v16_rules=True)
        out.append({'locator':r['locator'],'state':state,'reason':reason})
        if state=='VALID':valid.append(r['value'])
    if any(r['state']=='HELD'for r in out):return 'HELD_REFERENCE_MONTH',[],out
    return ('FINITE_REFERENCE_DOMAIN'if valid else'NATIVE_EMPTY_AFTER_QUALITY_FILTER'),valid,out


def window_domain(rows):
    last=rows[-120:] # Never delete a row before this truncation.
    if any(r['y_state']=='HELD'or r['x_state']=='HELD'for r in last):
        return {'state':'HELD_REQUIRED_OBSERVED_WINDOW_INPUT','observed_rows':len(last),'pairs':None}
    pairs=[(r['x'],r['y'])for r in last if r['x_state']=='VALID'and r['y_state']=='VALID']
    return {'state':'READY_FINITE_NONSINGULAR_MATH_CHECK'if len(pairs)>=72 else'NATIVE_LT72_VALID_PAIRS','observed_rows':len(last),'pairs':len(pairs)}


if __name__=='__main__':
    import json
    from datetime import timedelta
    clock=datetime(2021,1,4,21,tzinfo=timezone.utc)
    checks={}
    rows=[dict(value=.1,status=0,mask=0,at=clock,locator='ARTIFICIAL:valid')]+[dict(value=None,status=i,mask=0,at=clock,locator='ARTIFICIAL:'+str(i))for i in range(1,8)]
    state,values,details=reference_domain(rows,clock)
    checks['all_candidates_accounted']=len(details)==8 and len(values)==1
    checks['first_gap_quality_exclude_not_wholemarket_hold']=state=='FINITE_REFERENCE_DOMAIN'and all(r['state']=='KNOWN_EXCLUDED'for r in details[1:])
    checks['no_provider_SOURCE_NULL']=all('SOURCE_NULL'not in r['state']and'SOURCE_NULL'not in r['reason']for r in details)
    checks['unknown_enum_holds_month']=reference_domain(rows+[dict(rows[0],status=99)],clock)[0]=='HELD_REFERENCE_MONTH'
    checks['nonnull_rejected_enum_holds']=classify(.1,2,0,clock,clock,accepted_v16_rules=True)[0]=='HELD'
    checks['missing_valid_enum_holds']=classify(None,0,0,clock,clock,accepted_v16_rules=True)[0]=='HELD'
    checks['NaN_valid_enum_holds']=classify(float('nan'),0,0,clock,clock,accepted_v16_rules=True)[0]=='HELD'
    checks['quality_valid_enum_contradiction']=classify(.1,0,800,clock,clock,accepted_v16_rules=True)[0]=='HELD'
    checks['unrelated_mask_not_blanket_deny']=classify(.1,0,1,clock,clock,accepted_v16_rules=True)[0]=='VALID'
    checks['positive_price_domain']=classify(-1.1,0,0,clock,clock,accepted_v16_rules=True)[0]=='HELD'
    checks['provenance_required']=classify(.1,0,0,clock,clock)[0]=='HELD'
    checks['late_clock_excluded_no_futurevalue']=classify(.1,0,0,clock+timedelta(seconds=1),clock,accepted_v16_rules=True)[0]=='KNOWN_EXCLUDED'
    r=[dict(x=.1,y=.2,x_state='VALID',y_state='VALID')for i in range(140)]
    for i in range(20,69):r[i]['y_state']='KNOWN_EXCLUDED';r[i]['y']=None
    result=window_domain(r)
    checks['120positions_before_pairdrop']=result['observed_rows']==120 and result['pairs']==71
    checks['normal_gap_insufficient_not_held']=result['state']=='NATIVE_LT72_VALID_PAIRS'
    r[68].update(y_state='VALID',y=.2)
    checks['72pairs_ready']=window_domain(r)['state']=='READY_FINITE_NONSINGULAR_MATH_CHECK'
    r[-1]['x_state']='HELD'
    checks['held_not_silently_pairdrop']=window_domain(r)['state']=='HELD_REQUIRED_OBSERVED_WINDOW_INPUT'
    print(json.dumps({'status':'PUBLIC_PROPOSAL_ONLY_NOT_ADOPTED','checks':checks,'passed':all(checks.values()),'paid_payload_reads':0}),flush=True)
    assert all(checks.values())
