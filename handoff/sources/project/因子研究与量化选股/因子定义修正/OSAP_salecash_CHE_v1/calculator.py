"""Versioned salecash correction; no implicit provider, history runner or ledger writes."""
from decimal import Decimal
from fractions import Fraction

SOURCE_ID = 'OSAP:2026.10:salecash'
VERSION = 'SHARADAR_OSAP_SALECASH_CASHNEQ_PLUS_INVESTMENTSC_V1'
FORMULA = 'revenue / (cashneq + investmentsc)'


def calculate(context):
    """Use a selected annual context: value() must enforce quality, units and as-of time.

    Both cash fields are required, including an explicitly reported zero. This is
    a Sharadar reconstruction of broad cash, not a promise of Compustat equality.
    Missing investments must never fall back to the old cash-only denominator.
    """
    revenue = context.value('revenue')
    cash = context.value('cashneq')
    investments = context.value('investmentsc')
    if any(isinstance(v, bool) or not isinstance(v, (int, Fraction, Decimal))
           for v in (revenue, cash, investments)):
        raise ValueError('EXACT_SELECTED_FINANCIAL_VALUES_REQUIRED')
    denominator = Fraction(cash) + Fraction(investments)
    if denominator == 0:
        raise ValueError('HELD_UNBOUND_SOURCE_ZERO_DIVISION')
    return Fraction(revenue) / denominator


def published_value(panel, permno, yyyymm):
    """Read the author's value on its own PERMNO key; never infer a ticker bridge.

    Result is a release-snapshot research value, not historical receipt proof or
    permission to overwrite a project/native-security production series.
    """
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    if type(permno) is not int or type(yyyymm) is not int or not 1 <= yyyymm % 100 <= 12:
        raise ValueError('EXPLICIT_PERMNO_AND_YYYYMM_REQUIRED')
    matches = []
    for batch in pq.ParquetFile(panel).iter_batches(
            columns=['permno', 'yyyymm', 'salecash'], batch_size=65536,
            use_threads=False):
        mask = pc.and_(pc.equal(batch.column(0), permno),
                       pc.equal(batch.column(1), yyyymm))
        matches.extend(pa.Table.from_batches([batch]).filter(mask).to_pylist())
    if len(matches) != 1:
        raise ValueError('MISSING_OR_DUPLICATE_AUTHOR_KEY')
    value = matches[0]['salecash']
    import math
    if value is None or not math.isfinite(value):
        raise ValueError('AUTHOR_VALUE_MISSING_OR_NONFINITE')
    return {'source_id': SOURCE_ID, 'permno': permno, 'yyyymm': yyyymm,
            'raw': value, 'value_version': 'OSAP_PUBLISHED_2026.10_RAW',
            'research_snapshot_only': True,
            'historical_receipt_proven': False,
            'native_identity_bridge_proven': False}
