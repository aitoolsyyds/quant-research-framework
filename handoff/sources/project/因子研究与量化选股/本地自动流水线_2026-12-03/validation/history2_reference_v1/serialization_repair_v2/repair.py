"""Bind the frozen calculation to the missing serializer import; disabled for real reads."""
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import sys
from types import ModuleType

HERE=Path(__file__).resolve().parent
OLD=HERE.parent
sys.path.insert(0,str(OLD))
from prespec import need,pin,read,wire


def bootstrap():
    record=json.loads((HERE/'first_attempt_receipt.json').read_bytes())
    source=record['source_run']
    raw=read(source)
    module=ModuleType('_history2_frozen_with_decimal_serializer')
    module.__file__=source['path']
    module.Decimal=Decimal
    exec(compile(raw,source['path'],'exec'),vars(module))
    module.OUT=HERE/'actual_201001_serialization_retry_v1'
    return module,record


def proof():
    from datetime import date, datetime, timezone
    m,record=bootstrap()
    obj=dict(amount=Decimal('1.1234567891234567890123456789'),dates=[date(2010,1,29),None],
             ts=datetime(2010,2,1,21,tzinfo=timezone.utc),
             nested=[{'coef':Decimal('-0.0'),'state':'FINITE'},'SOURCE_NULL','HELD'])
    check=m.serial(obj)
    need(json.loads(wire(check))==dict(amount='1.1234567891234567890123456789',
              dates=['2010-01-29',None],ts='2010-02-01T21:00:00+00:00',
              nested=[{'coef':'-0.0','state':'FINITE'},'SOURCE_NULL','HELD']),
         'SERIALIZATION_PREBODY_REGRESSION')
    proof=m.put(HERE/'serializer_public_fixture.json',check)
    need(json.loads(Path(proof['path']).read_bytes())==check,'ATOMIC_OWNED_TEST_PAYLOAD_READBACK')
    return dict(status='SERIALIZATION_FIX_PUBLIC_ONLY_REAL_READ_NOT_AUTHORIZED',fixture=proof,
         first_attempt=pin(HERE/'first_attempt_receipt.json'),same_frozen_calculation=record['source_run'],
         same_prespecified_sample=record['plan'],full_keys=5190,sample_keys=48,
         new_requested_shared_once_bytes=29746379,new_requested_shared_once_files=711,
         cumulative_if_retry_shared_bytes=59492758,requires_new_controller_read_approval=True,
         original_source_reads=0,effects=False)


if __name__=='__main__':
    need(sys.argv[1:]==['public'],'REAL_RECOVERY_NOT_AUTHORIZED')
    out=proof()
    with (HERE/'RETRY_CANDIDATE_READY.json').open('xb') as f:f.write(wire(out))
    print(json.dumps(out),flush=True)
