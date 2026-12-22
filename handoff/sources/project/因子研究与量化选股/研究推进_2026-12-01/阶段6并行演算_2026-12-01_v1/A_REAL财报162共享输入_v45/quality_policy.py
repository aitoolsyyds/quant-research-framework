"""Minimal prepared-input classification, not an economic formula or source replacement."""
def classify(value,parse_code,domain_code,*,control_ok=True,native_ok=True,context_bits=0):
 if not control_ok:return 'HELD_CONTROL_QUALITY'
 if not native_ok:return 'HELD_NATIVE_IDENTITY'
 if context_bits & (256|512):return 'HELD_FISCAL_OR_DATE_CONTEXT'
 if domain_code:return 'HELD_DOMAIN_QUALITY'
 if parse_code>=4:return 'HELD_PARSE_QUALITY'
 if parse_code in (1,2,3):return 'SOURCE_NULL'if value is None else'HELD_NULL_CONTRADICTION'
 return 'VALID'if value is not None else'HELD_UNEXPLAINED_NULL'

def fixture_checks():
 from decimal import Decimal
 examples=[(Decimal('0'),0,0,'VALID'),(Decimal('-12.000000000000000001'),0,0,'VALID'),(None,1,0,'SOURCE_NULL'),(None,2,0,'SOURCE_NULL'),(None,3,0,'SOURCE_NULL'),(None,4,0,'HELD_PARSE_QUALITY'),(Decimal('3'),0,2,'HELD_DOMAIN_QUALITY'),(Decimal('3'),2,0,'HELD_NULL_CONTRADICTION'),(None,0,0,'HELD_UNEXPLAINED_NULL')]
 for v,p,d,s in examples:assert classify(v,p,d)==s
 assert classify(Decimal(2),0,0,control_ok=False)=='HELD_CONTROL_QUALITY'
 assert classify(Decimal(2),0,0,native_ok=False)=='HELD_NATIVE_IDENTITY'
 assert classify(Decimal(2),0,0,context_bits=256)=='HELD_FISCAL_OR_DATE_CONTEXT'
 return {'checks':12,'status':'PASS_ARTIFICIAL_QUALITY_BOUNDARIES','no_filling_or_value_rewrite':True}
