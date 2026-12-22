"""Run the pinned B127 result verifier for the B131 output location."""
import sys
from hashlib import sha256
from types import ModuleType

from run import HERE, INDEX, INDEX_SHA, ORIGINAL, ORIGINAL_PIN

FREEZE_SOURCE = ORIGINAL.with_name('freeze_delivery.py')
FREEZE_PIN = (8227, '9bbb8c38ceb5f36b704784bc9d5a6b343014268481b62b890197d7fc979c25be')


def verified_module(name, path, expected):
    raw = path.read_bytes()
    if (len(raw), sha256(raw).hexdigest()) != expected:
        raise SystemExit('B131_FROZEN_SOURCE_CHANGED: ' + path.name)
    module = ModuleType(name)
    module.__file__ = str(path)
    exec(compile(raw, str(path), 'exec'), vars(module))
    return module


def main():
    runner = verified_module('run_expectations', ORIGINAL, ORIGINAL_PIN)
    runner.HERE = HERE
    sys.modules['run_expectations'] = runner
    freeze = verified_module('b127_frozen_result_verifier', FREEZE_SOURCE, FREEZE_PIN)
    save_original = freeze.save

    def save(name, data):
        if name in ('expectation_summary.json', 'delivery_manifest.json'):
            data = data | dict(status=data['status'].replace('B127_', 'B131_', 1),
                               frozen_B127_runner=dict(path=str(ORIGINAL), bytes=ORIGINAL_PIN[0], sha256=ORIGINAL_PIN[1]),
                               frozen_B127_verifier=dict(path=str(FREEZE_SOURCE), bytes=FREEZE_PIN[0], sha256=FREEZE_PIN[1]))
        return save_original(name, data)

    freeze.save = save
    freeze.main(str(INDEX), INDEX_SHA)


if __name__ == '__main__':
    main()
