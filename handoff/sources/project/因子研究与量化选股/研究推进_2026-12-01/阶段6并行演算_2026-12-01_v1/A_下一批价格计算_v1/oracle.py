"""Independent exact-input Fraction and Decimal80 arithmetic, no kernel imports."""
from fractions import Fraction
from decimal import Decimal,localcontext

def reference(source_id,current,lag):
 a=Fraction.from_float(float(lag));b=Fraction.from_float(float(current))
 q=b-a if source_id=='TALIB::MOM' else (100*(b-a)/a if a else Fraction(0))
 with localcontext()as c:
  c.prec=80;d=Decimal(q.numerator)/Decimal(q.denominator)
 return q,d
