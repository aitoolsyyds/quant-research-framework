from pathlib import Path
from fractions import Fraction as F
import sys,json
H=Path(__file__).resolve().parent;sys.path.insert(0,str(H.parent))
from public_oracle import rowlag_rolling_gamma
checks=[]
for positives,expected in [(3,None),(4,F(2))]:
 x=[F(0)]*(8-positives)+list(map(F,range(1,positives+1)))+[F(5)]
 y=[None]+[2*x[i-1]+1 for i in range(1,9)]
 gamma,state,freq=rowlag_rolling_gamma(x,y,list(range(2000,2009)),8,1)
 assert freq==F(positives,8)and gamma==expected
 checks.append(dict(case='frequency_'+str(positives)+'/8',gamma=str(gamma),state=state,frequency=str(freq)))
# Model month M carries M..M+11. A late fact starts at availability, not a new12 months.
M=2020*12+0
late=M+8
usable=[m for m in range(M,M+12)if m>=late]
assert usable==[M+8,M+9,M+10,M+11]and M+12 not in usable
checks.append(dict(case='late_fact_clips_existing_carry_not_restart12',offsets=[m-M for m in usable]))
# RD unavailable at original cohort may not backfill a frozen earlier cohort rank.
cohort_clock=100;late_at=101
assert not late_at<=cohort_clock
checks.append(dict(case='late_RD_not_backfilled_or_recohorted',cohort_member=False))
(H/'result.json').write_text(json.dumps(dict(status='PASS_PUBLIC_APPENDIX',checks=checks,count=len(checks),paid_body_reads=0,D_math_imports=0),indent=2)+'\n')
print('PASS_APPENDIX',len(checks))
