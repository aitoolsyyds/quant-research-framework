"""Isolated local manual review. Never change the publisher's release."""
from unittest.mock import patch
from pathlib import Path
import pair_review as p
import receipt as r
cache={}
def change(c):
    left,right=c['records']
    lines=left['lanes']
    if case=='equal_totals':
        left['daily_basis'],right['daily_basis']=right['daily_basis'],left['daily_basis']
    if case=='swapped_keys':
        for k in ('id_sha256','permanent_vendor_key_sha256'):
            a,b=left['identity'],right['identity']
            a[k],b[k]=b[k],a[k]
    if case=='wrong_basis':lines['long']['input_field']='close'
    if case=='imputation':left['daily_basis'][0]['actual_unadjusted_volume']='1'
    if case=='wrong_event':
        a,b=left['actions'][0],right['actions'][0]
        a['source_row_sha256'],b['source_row_sha256']=b['source_row_sha256'],a['source_row_sha256']
    if case=='payment_as_ex':
        x=lines['short']['issuer_calendar_diagnostics'][0]['date_roles']
        x['issuer_ex_date']=x['payable']
    if case=='swap_lane':
        a,b=lines['short'],lines['long']
        a['archive_input_hash'],b['archive_input_hash']=b['archive_input_hash'],a['archive_input_hash']
    if case=='first_available':lines['long']['actual_availability']=lines['long']['lock_plan']
    if case=='renew':c['access']['renewal_assumed']=True
    if case=='expired':c['access']['paid_through']='2020-01-01T00:00:00Z'
    if case=='rights':c['limits']['holdings']=True
    if case=='zero_residual':
        next(x for x in left['daily_basis'] if not x['exact_scaling'])['residual_in_unadjusted_usd_per_share']='0'
def reject(mutate=None):
    try:p.audit(cache,mutate)
    except ValueError as e:print(case,'rejected',str(e));return
    raise AssertionError(case)
for case in ['equal_totals','swapped_keys','wrong_basis','imputation','wrong_event','payment_as_ex','swap_lane','first_available','renew','expired','rights','zero_residual']:
    reject(change)
real=r.raw_file
for case in ['issuer_v1','personal','sec','diagnostics','issuer_pair_v1','confirmation','late_withdrawal']:
    matches=[]
    def changed(root,name,*args):
        data=real(root,name,*args)
        target='Data/'+case+'/current.json'
        if case=='late_withdrawal':target='Data/issuer_pair_v1/current.json'
        if case=='confirmation':target='Data/entitlement-personal.json'
        if name==target:
            matches.append(name)
            if len(matches)==(2 if case=='late_withdrawal' else 1):return data+b' '
        return data
    with patch.object(r,'raw_file',changed):reject()
    assert matches
proof=Path('01-issuer-pair-receipt-c01bfbcca7fdba18.json').read_bytes()
assert r.sha(proof)=='c01bfbcca7fdba18d40dd423d7adb3d65bd49698acc12886fcf25723478699b0'
doc=r.parse(proof)
assert p.audit(cache)==doc['review']
assert all(r.sha(Path(name).read_bytes())==v for name,v in doc['program'].items())
assert doc['task']==r.sha(p.versions.encode([doc['program'],doc['review']]))
print('19 isolated counterexamples, restored release, program and task verified')
