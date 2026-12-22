"""Exact serialization parser; no numerical tolerance or data repair."""
from fractions import Fraction
VERSION='EXACT_RATIONAL_HEX_OR_DECIMAL_INTEGER_RATIO_V1'
def parse_exact_token(token):
 if not isinstance(token,str):raise ValueError('EXACT_TOKEN_STRING_REQUIRED')
 fields=token.split('/')
 if len(fields)!=2:raise ValueError('EXACT_RATIO_TWO_INTEGERS_REQUIRED')
 def integer(s):
  t=s.strip();base=16 if t.lstrip('+-').lower().startswith('0x')else 10
  return int(t,base)
 return Fraction(integer(fields[0]),integer(fields[1]))
