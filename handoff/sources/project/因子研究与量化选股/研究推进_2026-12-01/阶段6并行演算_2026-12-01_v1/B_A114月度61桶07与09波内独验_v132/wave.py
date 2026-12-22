"""Bind the two frozen B128 tools to the exact A114 v2 comparison wave."""
from hashlib import sha256
from pathlib import Path
import sys
from types import ModuleType

HERE = Path(__file__).resolve().parent
BASE = HERE.parent / 'B_A110月度61桶05与06波内独验_v128'
INDEX = Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/中控/新中控接手_2026-12-01/A114月度61桶07与09全16年实际演算放行索引_v2.json')
INDEX_SHA = '85727433e26a8ee454fd53c6520c7a85cb215f75581d36388a1a8d461124493f'
POLICY_SHA = '73c5c58f7ff112d78ecfc97a34d20929dfcc9d8a39b3b8380700e00f1acfdf4c'
MONITOR_PIN = (6491, '86215b53bc360043961406d5a5bbe26200bc91335d88658f9cebcb11d6a95731')
FREEZE_PIN = (7260, 'd8a47e504b24a5e6b468525370a8cfc78bcb87c729d3c3c8c88b9eeb4e8e02ca')


def load(name, filename, expected, bindings):
    path = BASE / filename
    raw = path.read_bytes()
    if (len(raw), sha256(raw).hexdigest()) != expected:
        raise SystemExit('B132_EXACT_FROZEN_B128_SOURCE')
    source = raw.decode()
    for before, after, count in bindings:
        if source.count(before) != count:
            raise SystemExit('B132_EXACT_SCOPE_ANCHOR: ' + before)
        source = source.replace(before, after)
    module = ModuleType(name)
    module.__file__ = str(HERE / filename)
    exec(compile(source, str(path) + ':B132_EXACT_SCOPE_BINDING', 'exec'), vars(module))
    return module


def monitor():
    instance = load('monitor_wave', 'monitor_wave.py', MONITOR_PIN, [
        ('A110月度61桶05与06全16年实际演算放行索引_v1.json', INDEX.name, 1),
        ('55a28888aa4ead5fca35eb5f72aea2450053bf9ff0c79dbc2d7cdad52afe9c8b', INDEX_SHA, 1),
        ('b654d4bbe0a151256e41fccb43af013d787a77856ae7e4dc8ede2f5496eab73e', POLICY_SHA, 1),
        ('a110_b05_b06_2010_2025', 'a114_b07_b09_2010_2025', 1),
        ('834785', '892186', 2),
        ('for b in (5,6)', 'for b in (7,9)', 1),
        ("pref['bytes']==3145", "pref['bytes']==3138", 1),
        ("policy['buckets']==[5,6]", "policy['buckets']==[7,9]", 1),
        ('B128_', 'B132_', 2),
    ])
    if instance.A110 != INDEX or instance.HERE != HERE:
        raise SystemExit('B132_EXACT_INDEX_AND_OUTPUT_PATH')
    return instance


def main():
    instance = monitor()
    if sys.argv[1:] == ['--watch', str(INDEX), INDEX_SHA]:
        return instance.main()
    if len(sys.argv) == 3 and sys.argv[1] == '--freeze':
        sys.modules['monitor_wave'] = instance
        assembly = load('b128_frozen_wave_verifier', 'freeze_wave.py', FREEZE_PIN, [
            ('834785', '892186', 1),
            ("CTL.glob('A110*.json')", "CTL.glob('A114*.json')", 1),
            ('B128_', 'B132_', 1),
        ])
        return assembly.main(int(sys.argv[2]))
    raise SystemExit('Use --watch EXACT_V2_INDEX SHA256 or --freeze EXIT')


if __name__ == '__main__':
    raise SystemExit(main())
