"""Keep a known-null annual asset fact distinct from an invalid DelCOA ratio."""

from che_corrections_v1 import broad_cash, exact

VERSION = 'OSAP_CHE_MAPPING_AND_FINANCIAL_NULLS_v2'
SOURCES = {'OSAP:2026.10:DelCOA'}


def calculate(source_id, context):
    if source_id not in SOURCES:
        raise ValueError('UNKNOWN_OSAP_CASH_SOURCE')
    act,previous_act = [exact(context.value('assetsc',lag)) for lag in (0,12)]
    at,previous_at = [exact(context.value('assets',lag)) for lag in (0,12)]
    if None in (act,previous_act,at,previous_at):
        raise ValueError('SOURCE_DEFINED_NULL')
    denominator = (at+previous_at)/2
    if denominator==0:
        raise ValueError('HELD_SOURCE_NONFINITE')
    return ((act-broad_cash(context,0))-(previous_act-broad_cash(context,12)))/denominator
