"""Recheck host-pinned test receipts and bind the Portal's technical status only."""
from pathlib import Path
import argparse
from hashlib import sha256
import json
import os
import sys
import tempfile

HERE = Path(__file__).resolve()
sys.path.insert(0, str(HERE.parent))
import 主台复验 as runner
from domains.acceptance import delivery
from domains.control.storage import guard, PORTAL

ROOT = runner.ROOT
OUT = runner.old.OUTPUT
check = runner.check


def verify(path, expected):
    guard.require_external_output(path)
    check(path.parent == OUT and path.resolve(strict=True) == path, 'wrong receipt directory')
    data = path.read_bytes()
    check(sha256(data).hexdigest() == expected, 'receipt hash mismatch')
    r = json.loads(data)
    matrix, prior, version, _ = runner.preflight()
    check(r['passed'] is True and r['business'] == 'unverified' and r['execution_eligible'] is False,
          'incomplete or wrong scope')
    check(r['version'] == runner.digest(version) and all(r[k] == v for k, v in version.items()), 'version mismatch')
    check(r['before'] == r['after'] and r['portal']['read_only'] is True
          and set(r['portal']['pages']) == set(delivery.PAGES), 'unverified Portal')
    check(r['metadata']['tests'] == len(set(r['metadata']['success'])) == 8, 'missing metadata checks')
    extra = r['extensions']
    delivery.verify_steps(extra["observations"])
    for module in delivery.COLLECTORS:
        stub = "test_portal_desk_" + module
        check(any(s.startswith(stub + ".") for s in extra["success"]), "missing isolated collector tests")
    node = extra['node']
    check(extra['tests'] == len(set(extra['success'])) and extra['watch'] == 27 and
          len(extra['scripts']) >= 7 and int(node['tests']) == int(node['pass']) > 0, 'missing extension checks')
    suite = r['suite']
    check(suite['passed'] and not suite['skipped'] and suite['success'] == prior['success']
          and suite['tests'] == len(set(suite['success'])) == 2201, 'incomplete suite')
    runner.old.verify_calls(suite)
    technical = runner.old.receive_technical(r['packets'], matrix=matrix, files=r['files'],
                                            successes=suite['success'], **r['intake'])
    check(technical == r['technical'] and technical['status'] == 'isolated_pass'
          and len(technical['accepted']) == 148 and not technical['duplicates'] and not technical['issues'],
          'incomplete observations')
    features = delivery._design(delivery.BASELINE.mapping_sha256)
    last, stage = delivery._isolation(features)
    delivery._business(delivery.BASELINE,features,last,stage)
    _, paths, observed = delivery._drift(features,last)
    files = r['files'] | {str(runner.BASE.relative_to(ROOT)):r['original_tool']}
    check(set().union(*paths.values()) == observed.keys() and all(files.get(k)==v for k,v in observed.items()),
          'unverified or changed sources')
    items = {}
    for packet in r['packets']:
        key = packet['feature']
        cases = []
        for design, case in zip(features[key]['testDesign'], packet['cases'], strict=True):
            check(design == {'name':case['name'],'expected':case['expected']}, 'changed case design')
            cases.append(dict(design,passed=case['before']['ok'] and case['cut']['interrupted'] and
                              case['restored']['ok'] and key in technical['accepted']))
        check(len(cases)==3 and all(x['passed'] is True for x in cases),'incomplete cases')
        items[key] = cases
    check(items.keys()==features.keys(), 'missing features')
    return dict(schema='delivery-recheck-v1', stage_sha256=stage,
                checklist_sha256=delivery.BASELINE.checklist_sha256, completed=r['ended'],
                run_file=path.name,run_sha256=expected,files=files,items=items,
                observations=extra["observations"],
                program_checks=delivery.program_checks(extra['success'], r['portal']['pages'], r['portal']['rejected']))


def register(path, expected):
    result = verify(path,expected)
    payload = json.dumps(result,ensure_ascii=False,sort_keys=True,indent=2).encode()
    pin = sha256(payload).hexdigest()
    target = OUT / ('主Portal逐项技术复验-' + pin + '.json')
    guard.require_external_output(target)
    if not target.exists():
        with target.open('xb') as file:
            file.write(payload)
    check(target.resolve() == target and target.read_bytes()==payload, 'receipt did not round-trip')
    status=delivery.summary(hooks=(lambda:(target.name,pin),))
    check(status['counts']['independent']==148 and not status['issues'] and
          all(r['recheck_receipt']['sha256']==pin for r in status['items']), 'projection rejected')
    check({r["id"] for r in status["items"] if r.get("observations")} == delivery.OBSERVED_KEYS,
          "missing cross-module observations")
    check({r["id"] for r in status["items"] if "program_evidence" in r} == delivery.FOLLOW_UP.keys(),
          "unverified control logic")
    config = PORTAL / 'configs/portal-recheck.json'
    check(config.resolve()==config and config.parent.is_dir(), 'invalid config')
    ref = json.dumps(dict(receipt=target.name,sha256=pin),ensure_ascii=False,indent=2)+'\n'
    if not config.exists() or config.read_text()!=ref:
        with tempfile.NamedTemporaryFile(mode='w',dir=config.parent,delete=False) as tmp:
            tmp.write(ref)
        os.replace(tmp.name,config)
    check(config.read_text()==ref,'config changed')
    print(target, status['counts'])


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('receipt',type=Path)
    parser.add_argument('sha256')
    args=parser.parse_args()
    register(args.receipt,args.sha256)
