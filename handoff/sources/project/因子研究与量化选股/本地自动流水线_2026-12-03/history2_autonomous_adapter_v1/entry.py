"""Callable candidate entrypoints, with no automatic real calculation or scheduler registration."""
import hashlib
import importlib.util
import json
import sys

from adapter import HERE, VALIDATION, bind_provider, production_entry, ProofBook, require
from independent import ProvenPanel

LEGACY=HERE.parent/'cross26_qualification_shortcircuit_candidate'
C=VALIDATION/'history2_reference_v1'
LEGACY_MANIFEST='a1108a456ecba54ad97fb44080321573fc89908694b994ae18dec99c5779b79d'


def checked(path,pin):
    b=path.read_bytes()
    require(len(b)==pin['bytes'] and hashlib.sha256(b).hexdigest()==pin['sha256'],'PUBLIC_CODE_PIN')


def producer_runtime(book: ProofBook):
    """Return provider constructor and normal monthly entrypoint; caller supplies owned parsed input."""
    p=LEGACY/'delivery_manifest.json'
    raw=p.read_bytes()
    require(hashlib.sha256(raw).hexdigest()==LEGACY_MANIFEST,'PUBLIC_PRODUCER_MANIFEST')
    pins={m['path']:m for m in json.loads(raw)['members']}
    for name in ('history_adapter.py','history_plan.py'):
        checked(LEGACY/name,pins[str(LEGACY/name)])
    sys.path.insert(0,str(LEGACY))
    try:
        from history_adapter import engines,run_month
        calculate,math,service,legacy=engines()
    finally:
        sys.path.pop(0)
    provider=bind_provider(service.HistoryProvider,book)
    calculate=production_entry(calculate)
    def month(task, inputs, checkpoint=None):
        action=lambda p,plan,m:calculate(p,plan,m,checkpoint=checkpoint)
        return run_month(task,inputs,action,math,provider)
    return provider,month,service,legacy,math


def independent_reference(panel, book, *, snapshot, origin):
    """Use the frozen C selection/reference library, with an owned panel supplied by the caller."""
    raw=(C/'PRESPECIFIED_READY.json').read_bytes()
    expected='37142d543148ec91f34f563592ede2a6281b8a0b20442e08805ddaf5ecbaf85c'
    require(hashlib.sha256(raw).hexdigest()==expected,
            'FROZEN_INDEPENDENT_SCOPE')
    spec=json.loads(raw)
    for fn in ('oracle.py','prespec.py'):
        checked(C/fn,spec['code'][fn])
    sys.path.insert(0,str(C))
    try:
        obj=importlib.util.spec_from_file_location('_history2_independent_verified',C/'oracle.py')
        independent=importlib.util.module_from_spec(obj)
        obj.loader.exec_module(independent)
    finally:
        sys.path.pop(0)
    return ProvenPanel(panel,book,independent,snapshot=snapshot,origin=origin)
