from pathlib import Path
from fractions import Fraction as F
import random,json
import sys
sys.path.insert(0,'/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_STC旧区间真实重验_v23/public_parser_fix')
from exact_token import parse_exact_token
h=Path(__file__).resolve().parent;rng=random.Random(2301);n=0
for i in range(1000):
 bits=[0,1,64,256,1024][i%5];a=rng.getrandbits(bits)*(-1 if i%2 else 1);b=rng.getrandbits(max(1,bits))+1;x=F(a,b)
 for token in [hex(x.numerator)+'/'+hex(x.denominator),str(x.numerator)+'/'+str(x.denominator)]:assert parse_exact_token(token)==x;n+=1
for t in ['0x1/0x0','nan','1.5/2','0x1/2/3']:
 try:parse_exact_token(t)
 except(ValueError,ZeroDivisionError):n+=1
 else:raise AssertionError(t)
(h/'test_result.json').write_text(json.dumps(dict(status='PASS_PUBLIC_SERIALIZATION_ONLY',checks=n,real_payload_reads=0,STC_recurrence_calls=0,source_formula_change=False),indent=2)+'\n');print('PASS',n,'publicserializationchecks;0payload')
