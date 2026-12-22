from unittest.mock import patch
import audit_b04 as a,receipt as r,read_guard
from pathlib import Path
from copy import deepcopy
with r.shared(),read_guard.capture():
    proof=a.audit()
    assert proof==r.parse(Path('01-b04-6230bee1d52232dc.json').read_bytes())
    real=a.verify_volume
    for line in ('long','short'):
        def swap(files,lane,ids,report):
            if line!=lane:return real(files,lane,ids,report)
            z=deepcopy(report)
            ownership=z['diagnostic_id_keys']
            owner=next(iter(ownership))
            ownership[next(iter(ids-set(ownership)))]=ownership.pop(owner)
            return real(files,lane,ids,z)
        with patch.object(a,'verify_volume',swap):
            try:a.audit()
            except ValueError as exc:assert str(exc)=='wrong attribution'
            else:raise AssertionError('wrong owner accepted')
    print('two ownership substitutions rejected at constant totals; original 34963 cells verified')
