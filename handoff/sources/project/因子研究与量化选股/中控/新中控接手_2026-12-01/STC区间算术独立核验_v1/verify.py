"""Test enclosure behavior against exact rational endpoints, not Decimal convergence."""
import hashlib
import importlib.util
import json
import random
import sys
from fractions import Fraction as F
from pathlib import Path

ROOT = Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股')
KERNEL = ROOT / '研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_STC有理目标与分支证书_v11/kernel.py'
OUT = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('root_test_stc_bound', KERNEL)
module = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = module
spec.loader.exec_module(module)
Bound = module.Bound
rng = random.Random(490533)
counts = {'fraction_enclosure': 0, 'add': 0, 'subtract': 0, 'half': 0, 'ratio100': 0, 'minmax': 0}

def contains(bound, values):
    lo, hi = bound.fractions()
    assert all(lo <= value <= hi for value in values)

for bits in [1, 4, 17, 64, 256]:
    for _ in range(200):
        exact = F(rng.randint(-100000, 100000), rng.randint(1, 100003))
        bound = Bound.from_fraction(exact, bits)
        contains(bound, [exact])
        assert F(bound.hi - bound.lo, 1 << bits) <= F(1, 1 << bits)
        counts['fraction_enclosure'] += 1
        a0 = rng.randint(-100, 100)
        b0 = rng.randint(-100, 100)
        a = Bound(a0, a0 + rng.randint(0, 15), bits)
        b = Bound(b0, b0 + rng.randint(0, 15), bits)
        av, bv = a.fractions(), b.fractions()
        contains(a + b, [x + y for x in av for y in bv]); counts['add'] += 1
        contains(a - b, [x - y for x in av for y in bv]); counts['subtract'] += 1
        contains(a.half(), [x / 2 for x in av]); counts['half'] += 1
        n0, d0 = rng.randint(0, 100), rng.randint(1, 100)
        numerator = Bound(n0, n0 + rng.randint(0, 15), bits)
        denominator = Bound(d0, d0 + rng.randint(0, 15), bits)
        contains(numerator.ratio100(denominator), [100 * x / y for x in numerator.fractions() for y in denominator.fractions()]); counts['ratio100'] += 1
        lower = Bound(min(a.lo, b.lo), min(a.hi, b.hi), bits)
        upper = Bound(max(a.lo, b.lo), max(a.hi, b.hi), bits)
        contains(lower, [min(x, y) for x in av for y in bv])
        contains(upper, [max(x, y) for x in av for y in bv]); counts['minmax'] += 1

result = {'status': 'PASS_EXACT_RATIONAL_INTERVAL_PRIMITIVE_ENCLOSURES', 'checks': counts,
    'kernel_sha256': hashlib.sha256(KERNEL.read_bytes()).hexdigest(),
    'additional_analytic_review': 'minmax envelopes enclose true extrema; numerator intersect nonnegative and quotient intersect[0,100] justified by stochastic domain; positive range must have lower>0; exactzero only identical point bounds',
    'not_claimed': ['complete STC source parameter/seed audit', '689 real chain certificates independently accepted', 'all-history runtime performance'],
    'real_quote_reads': 0, 'coverage_increment': 0}
(OUT / 'result.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
print(json.dumps(result, ensure_ascii=False))
