"""Only SurpriseRD uses explicit source IEEE64 predicate profile; other14 Fraction."""
from fractions import Fraction
import numpy as np
from calculator import InputState, ratio, calculate as finite_calculate

def calculate(name, context):
    if name != 'SurpriseRD':
        return finite_calculate(name, context)
    # Original condition5/6 require both R&D observations, before source final0.
    rd = context.value('rnd')
    lagrd = context.value('rnd', 12)
    def value_or_source_nan(field, lag=0):
        try:
            return np.float64(float(context.value(field, lag)))
        except InputState as exc:
            if exc.code.startswith('SOURCE_MISSING'):
                return np.float64(np.nan)
            raise  # Quality/domain/nonreliance is not silently turned into zero.
    rd = np.float64(float(rd)); lagrd = np.float64(float(lagrd))
    revenue = value_or_source_nan('revenue')
    assets = value_or_source_nan('assets')
    lagassets = value_or_source_nan('assets', 12)
    # Explicit, pinned numerical branch: inputs remain exact in cache/provenance;
    # only these source comparisons adopt numpy.float64's NaN/inf/signed-zero.
    with np.errstate(divide='ignore', invalid='ignore', over='ignore'):
        c1 = rd / revenue > 0
        c2 = rd / assets > 0
        c3 = rd / lagrd > np.float64(1.05)
        c4 = (rd / assets) / (lagrd / lagassets) > np.float64(1.05)
    return Fraction(int(bool(c1 and c2 and c3 and c4)))
