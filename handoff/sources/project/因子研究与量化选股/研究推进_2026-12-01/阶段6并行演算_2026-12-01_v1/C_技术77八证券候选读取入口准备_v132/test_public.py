"""Scope validation and actual checkpoint reconstruction with artificial Parquet."""
from datetime import date, datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
import json
import os

import entry as e

plan=e.public(e.PUBLIC_PLAN,'2f607ebe12412ed2e4240faf5228d61489003893026bb2daf4ea32fa0c8ad5d0')
scope=e.public(e.ORACLE_SCOPE,'067bd97cb257597b16ee4d7550f19b94d3f3b9d623ea59539340c2f17b814efc')
ck=e.code(plan['upstream_code']['checkpoint'],'_c132_test_ck')
hits=[]
def ckx(name,b):
    assert b,name
    hits.append(name)
def reject(name,fn,expected):
    try:fn()
    except ValueError as err:
        assert expected in str(err),(name,str(err))
    else:raise AssertionError(name)
    hits.append(name)

inputs=[]
for a in scope['samples']:
    p=e.RUN/f"bucket_{a['bucket']}"/'native_checkpoints'/str(a['native'])
    inputs.append(a|{'left_boundary_status':'UNPROVED_LEFT_PREFIX','body':{'path':str(p/'window.parquet'),'bytes':20,'sha256':'c'*64},
                     'manifest':{'path':str(p/'window_manifest.json'),'bytes':10,'sha256':'d'*64}})
authority={'selected_checkpoints':inputs}
paths={p['body']['path'] for p in inputs}
def public_audit(event,args):
    if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)):
        p=os.fsdecode(args[0])
        if p in paths or (str(e.RUN) in p and (p.endswith('.parquet') or p.endswith('.json'))):
            raise AssertionError('actual C127 artifacts cannot be opened in public tests')
e.sys.addaudithook(public_audit)
accepted=e.manifest_authority(authority,scope,plan,e.RUN)
ckx('8_natives_24_eligible_dates',len(accepted)==8 and sum(len(r['observation_days']) for _,r in accepted)==24)
reject('reject_missing_candidate',lambda:e.manifest_authority({'selected_checkpoints':inputs[:-1]},scope,plan,e.RUN),'COMPLETE_8')
reject('reject_duplicate_candidate',lambda:e.manifest_authority({'selected_checkpoints':inputs+[inputs[0]]},scope,plan,e.RUN),'NON_DUPLICATE')
bad=inputs[0]|{'observation_days':['2020-12-31']*3}
reject('reject_wrong_dates',lambda:e.manifest_authority({'selected_checkpoints':[bad,*inputs[1:]]},scope,plan,e.RUN),'NON_DUPLICATE')
bad=inputs[0]|{'body':dict(inputs[0]['body'],path='/elsewhere/window.parquet')}
reject('reject_arbitrary_source_path',lambda:e.manifest_authority({'selected_checkpoints':[bad,*inputs[1:]]},scope,plan,e.RUN),'NO_ARBITRARY')
bad=inputs[0]|{'body':dict(inputs[0]['body'],bytes=13<<20)}
reject('single_body_max',lambda:e.manifest_authority({'selected_checkpoints':[bad,*inputs[1:]]},scope,plan,e.RUN),'MAX_BYTES')
reject('combined_checkpoint_cap',lambda:e.manifest_authority({'selected_checkpoints':[r|{'body':dict(r['body'],bytes=10<<20)}
 for r in inputs]},scope,plan,e.RUN),'DATE_SCOPE_OR_CAP')

with TemporaryDirectory(dir=e.HERE) as tmp:
    p=Path(tmp)
    dates=['1997-12-31','1998-01-02','1998-01-05']
    native=19043
    dt=date.fromisoformat(dates[0])
    nums={f:100. for f in ck.FIELDS}
    r=dict(native_security_id=native,date=dt,source_namespace_id=1,source_row_id=95,original_row_group=0,
          original_row_offset=95,field_issue_mask=0,assumed_available_at=datetime(1998,1,2,21,tzinfo=timezone.utc),
          published_at=None,available_at=None,**nums,**{k+s:True for k in ck.FIELDS for s in
          ('_purpose_quality_ready','_domain_ready')})
    original_part={'path':str(p/'synthetic_parent'),'bytes':2,'sha256':'a'*64}
    bind={'bucket':35,'inputs':[original_part],'release':{'artificial':True},'readset':{'artificial':True}}
    m=ck.save(p,{native:[r]},bind)
    data=(p/'window.parquet').read_bytes()
    own=e.pin(p/'window.parquet',data)
    ledger_row=dict(bucket=35,native=native,observation_days=dates[1:],body=own)
    fixture={'expected_bucket_bounds':[dict(bucket=35,parts=[{'pin':original_part}],
          targets=[dict(native=native,start=dates[0],end=dates[-1],dates=dates[1:])])]}
    calendar=[dict(date=d) for d in dates]
    px,axis=e.input_slice(ledger_row,fixture,bind,m,calendar,ck,e.read_exact(own,p/'window.parquet'))
    ckx('real_C94_decoder_on_artificial_parquet_and_complete_dates',px==[r] and axis==calendar)
    reject('wrong_parent_binding',lambda:e.input_slice(ledger_row,fixture,bind|{'bucket':44},m,calendar,ck,data),'EXACT_C127')
    reject('wrong_calendar_missing_checkpoint_left',lambda:e.input_slice(ledger_row,fixture,bind,m,calendar[1:],ck,data),'CALENDAR_PREFIX')
    reject('bad_body_digest',lambda:e.read_exact(own|{'sha256':'d'*64}),'SHA_OR_BYTES')
    reject('wrong_body_path',lambda:e.read_exact(own,p/'other.parquet'),'EXACT_BOUND_PATH')
    trace=[]
    reject('hash_failure_actual_bytes_recorded',lambda:e.read_exact(own|{'sha256':'d'*64},ledger=trace),'SHA_OR_BYTES')
    ckx('failed_read_receipt_has_actual_returned_bytes_not_validated',trace==[
        {'pin':own|{'sha256':'d'*64},'returned_encoded_bytes':own['bytes'],'validated':False}])
    reject('failed_once_only_checker_wont_reopen',lambda:e.read_exact(own,ledger=trace),'NO_REPEAT')

    using_bad_row=[r|{'source_namespace_id':2}]
    with patch.object(ck,'verify',lambda *_:{native:using_bad_row}):
        reject('foreign_namespace_even_after_decode',lambda:e.input_slice(ledger_row,fixture,bind,m,calendar,ck,data),
               'PHYSICAL_ROWS')
report=dict(status='C132_PUBLIC_ARTIFICIAL_READER_CONTRACT_PASS',checks=hits,pid=os.getpid(),
            artificial_checkpoints=1,actual_candidate_values=0,real_checkpoint_body_opens=0,effects=False)
(e.HERE/'artificial_result.json').write_text(json.dumps(report,indent=2)+'\n')
print(f'C132_PUBLIC_PASS pid={os.getpid()} checks={len(hits)}',flush=True)
