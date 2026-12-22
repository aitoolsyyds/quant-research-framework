"""Literal SF1 ARY selection reference. Does not import the D68 implementation."""
from datetime import date

ORD='parquet_physical_ordinal'
NONANNUAL=frozenset(('ARQ','ART','MRY','MRQ','MRT'))
STRUCT=('ticker','dimension','date','reportperiod','fiscalperiod')
FILING_CAP=date(2026,1,2)


def lexical_date(x):
    return x.isoformat() if type(x) is date else x


def disposition(f,q,k):
    if f[ORD]!=q[ORD] or f[ORD]!=k[ORD]:
        raise ValueError('three input physical axes disagree')
    key=(f['ticker'],f['dimension'],lexical_date(f['date']),lexical_date(f['reportperiod']))
    original=(k['k0'],k['k1'],k['k2'],k['k3'])
    agree=key==original
    possible_dims={key[1],original[1]}
    known_clean=all(q[x]==0 and q['domain__'+x]==0 for x in STRUCT)
    proven_future=(agree and known_clean and type(f['date']) is date and f['date']>FILING_CAP
                  and f['public_date']==f['date'] and f['revision_state']=='AR')
    if possible_dims<=NONANNUAL:
        return 'UNRELATED_DIMENSION',agree
    if proven_future:
        return 'KNOWN_FUTURE_FILING',agree
    if any(d in ('ARY','',None) for d in possible_dims):
        if agree:
            return 'PRESERVED_ARY_INPUT',True
        return 'PRESERVED_KEY_CONFLICT',False
    return 'PRESERVED_UNKNOWN_DIMENSION',agree
