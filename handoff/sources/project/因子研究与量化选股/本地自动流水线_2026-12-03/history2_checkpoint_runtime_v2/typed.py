"""Lossless narrow wire for History2's Decimal/Fraction and temporal objects."""
from datetime import date, datetime
from decimal import Decimal
from fractions import Fraction
import struct

TAG='$history2'


def pack(x):
    if isinstance(x,datetime):
        return {TAG:'datetime','value':x.isoformat(),'fold':x.fold}
    if isinstance(x,date):
        return {TAG:'date','value':x.isoformat()}
    if isinstance(x,Decimal):
        return {TAG:'decimal','value':str(x)}
    if isinstance(x,Fraction):
        return {TAG:'fraction','p':hex(x.numerator),'q':hex(x.denominator)}
    if isinstance(x,float):
        return {TAG:'float64','bits':struct.pack('>d',x).hex()}
    if isinstance(x,tuple):
        return {TAG:'tuple','items':[pack(i) for i in x]}
    if isinstance(x,list):
        return [pack(i) for i in x]
    if isinstance(x,dict):
        if TAG in x or any(not isinstance(k,str) for k in x):
            return {TAG:'map','items':[[pack(k),pack(v)] for k,v in x.items()]}
        return {k:pack(v) for k,v in x.items()}
    if x is None or type(x) in (str,int,bool):
        return x
    raise TypeError(type(x).__name__)


def unpack(x):
    if isinstance(x,list):
        return list(map(unpack,x))
    if not isinstance(x,dict):
        return x
    tag=x.get(TAG)
    if tag is None:
        return {k:unpack(v) for k,v in x.items()}
    if tag=='datetime':
        return datetime.fromisoformat(x['value']).replace(fold=x['fold'])
    if tag=='date':
        return date.fromisoformat(x['value'])
    if tag=='decimal':
        return Decimal(x['value'])
    if tag=='fraction':
        return Fraction(int(x['p'],16),int(x['q'],16))
    if tag=='float64':
        return struct.unpack('>d',bytes.fromhex(x['bits']))[0]
    if tag=='tuple':
        return tuple(map(unpack,x['items']))
    if tag=='map':
        return {unpack(k):unpack(v) for k,v in x['items']}
    raise ValueError('UNKNOWN_HISTORY2_WIRE_TAG')
