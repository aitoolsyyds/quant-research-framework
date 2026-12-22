"""D51 extends only the D49 notice-to-selected-vintage boundary."""
from pathlib import Path
from types import MappingProxyType
import hashlib
import importlib.util
import sys

H = Path(__file__).resolve().parent
D49 = H.parent/'D_财报162跨日期人工输入适配_v49'
BASE_SHA = '355de1f9b00d575198498d73c26651c7249cbf89c2dd0649aaa83f24bdc872bd'
VERSION = 'D51_ARTIFICIAL_FISCAL162_NOTICE_CLEARANCE_V1'

def _load():
    import json
    manifest = (D49/'delivery_manifest.json').read_bytes()
    if hashlib.sha256(manifest).hexdigest() != BASE_SHA:
        raise ValueError('FROZEN_D49_MANIFEST_DRIFT')
    path = D49/'adapter.py'
    pin = next(x for x in json.loads(manifest)['files'] if x['path']==str(path))
    raw = path.read_bytes()
    if len(raw)!=pin['bytes'] or hashlib.sha256(raw).hexdigest()!=pin['sha256']:
        raise ValueError('FROZEN_D49_ADAPTER_DRIFT')
    spec = importlib.util.spec_from_file_location('_d51_isolated_d49', path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    exec(compile(raw, str(path), 'exec'), module.__dict__)
    return module

base = _load()
original_select = base._visible_cell
aware = base.D31.aware

def select_with_clearance(vintages, notices, signal):
    """Clear a notice only when its named correction wins at its own effective clock."""
    if not notices:
        return original_select(vintages, notices, signal)
    effective = []
    checked = []
    for n in sorted(notices, key=lambda row: row['locator']):
        candidate_clock = aware(n['resolution_at']) if n['resolution_at'] else None
        if candidate_clock is None or candidate_clock > signal:
            effective.append(n)
            continue
        at_resolution = original_select(vintages, (), candidate_clock)
        refs = at_resolution['references'] if at_resolution else ()
        passed = (at_resolution is not None and at_resolution['quality']=='VALID'
                  and len(refs)==1 and refs[0]['locator']==n['resolution_locator'])
        # Failed candidate remains an active notice. Re-evaluating at a later
        # decision cannot retrospectively make it win at the clearance clock.
        effective.append(n if passed else dict(n,resolution_at=None))
        checked.append((n, candidate_clock, passed))
    cell = original_select(vintages, effective, signal)
    if not checked or cell is None:
        return cell
    refs_by_locator = {r['locator']:r for r in cell['references']}
    for n,_,passed in checked:
        if not passed:
            failing = next(r for r in vintages if r['locator']==n['resolution_locator'])
            refs_by_locator[failing['locator']] = failing
    notices_by_locator = {n['locator']:n for n in cell['notices']}
    notices_by_locator.update({n['locator']:n for n,_,_ in checked})
    reason = cell['selection_reason']
    if any(not ok for _,_,ok in checked):
        reason = 'NOTICE_CLEARANCE_CANDIDATE_NOT_SELECTED_AT_OWN_CLOCK'
    elif cell['quality']=='VALID':
        reason = 'LATEST_FILING_AFTER_VERIFIED_NOTICE_CLEARANCE'
    return MappingProxyType(dict(cell,
        knowledge_at=max(aware(cell['knowledge_at']),*(at for _,at,_ in checked)).isoformat(),
        references=tuple(refs_by_locator.values()), notices=tuple(notices_by_locator.values()),
        selection_reason=reason))

base._visible_cell = select_with_clearance
base.VERSION = VERSION
calculate = base.calculate
