"""Run the unchanged strict population and candidate conditional population on one supplied input."""
from pathlib import Path
from types import FunctionType
import json
from decimal import localcontext, ROUND_HALF_EVEN

from observed_v2 import calculate_observed
from provider_v2 import provider_type

HERE = Path(__file__).resolve().parent


def load_service(original_service):
    original = original_service.collect
    fixed = provider_type(original.__globals__['HistoryProvider'])
    collect = FunctionType(original.__code__, {**original.__globals__, 'HistoryProvider': fixed},
                           original.__name__, original.__defaults__, original.__closure__)
    return fixed, collect


def calculate_dual(engine, provider, required_provider, plan, math, variant_configuration, strict_refs, audit,
                   checkpoint=None, **options):
    if type(provider) is not required_provider:
        raise ValueError('BOTH_ARMS_REQUIRE_IDENTICAL_CUTOFF_PROVIDER_INSTANCE')
    versions = variant_configuration['variants']
    strict_versions = {s: d['strict_same_provider'] for s, d in versions.items()}
    conditional = {s: d['conditional_subpool'] for s, d in versions.items()}
    if (set(versions) != set(engine.SOURCES) or set(strict_versions.values()) & set(conditional.values())
            or any('CONDITIONAL_SUBPOOL' not in v for v in conditional.values())):
        raise ValueError('EXPLICIT_DISJOINT_COMPARISON_ARMS')
    def strict_attach(r):
        key = {k: r[k] for k in ('source_id', 'period_id', 'security_id', 'signal_available_at')}
        return dict(r, context_version='D87_STRICT_WITH_CUTOFF_PROVIDER_V2',
                    variant_key=strict_versions[r['source_id']],
                    strictD84result_ref=dict(strict_refs[r['period_id']], key=key))
    def commit_strict(period, rows):
        if checkpoint is not None:
            checkpoint('strict_same_provider', period, [strict_attach(r) for r in rows if r['period_id']==period])
    def commit_conditional(period, rows):
        if checkpoint is not None:
            checkpoint('conditional_subpool', period, rows)
    with localcontext() as context:
        context.prec = 80
        context.rounding = ROUND_HALF_EVEN
        strict, strict_accounting = engine.calculate(provider, plan, math, checkpoint=commit_strict, **options)
        strict = [strict_attach(r) for r in strict]
        conditioned, conditioned_accounting = calculate_observed(engine, provider, plan, math, conditional,
            strict_refs, audit, checkpoint=commit_conditional, **options)
    keys = lambda rows: {(r['source_id'],r['period_id'],r['security_id'],r['signal_available_at']) for r in rows}
    if len(strict) != len(conditioned) or keys(strict) != keys(conditioned):
        raise ValueError('COMPARISON_EXACT_IDENTICAL_PRIMARY_KEYS')
    return strict, conditioned, dict(strict_same_provider=strict_accounting, conditional_subpool=conditioned_accounting)
