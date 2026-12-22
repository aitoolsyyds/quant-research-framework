"""Artificial component checks only. Real answers never import A code."""
from pathlib import Path
from fractions import Fraction as F
import importlib.util,json,sys
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent
path=H.parent/'A_市场66与月窗组件_v8/local_volume_HL_project_v1/components.py'
s=importlib.util.spec_from_file_location('b_artificial_A_volume_HL',path);a=importlib.util.module_from_spec(s);s.loader.exec_module(a)
checks=[]
def check(name,ok):assert ok,name;checks.append(name)
def key(m):y,n=divmod(2000*12+m,12);return f'{y:04d}-{n+1:02d}'
sparse=[(key(2*i),float(100+2*i))for i in range(61)]
r=a.volume_trend(sparse,key(120))
check('OLS60rows_calendarmean30_sparse_grids',r['ols_valid']==60 and r['calendar_mean_valid']==30 and abs(r['raw']-float(F(1,191)))<1e-14)
check('future_append_does_not_change_current',a.volume_trend(sparse+[(key(122),1e20)],key(120))==r)
check('min29_not_ready',a.volume_trend(sparse[:29],sparse[28][0])['raw']is None)
check('min30_ready',a.volume_trend([(key(i),float(i+1))for i in range(30)],key(29))['status']=='VALID')
check('all_zero_volume_mean_NULL',a.volume_trend([(key(i),0.)for i in range(30)],key(29))['raw']is None)
def row(day,h,l,c,v=1):return dict(date=f'2020-12-{day:02d}',high=h,low=l,close=c,volume=v)
z=a.clean_high_low([row(1,12,10,11),row(2,11,11,11,0),row(3,9,9,9,0),row(4,14,14,14,0)])
check('repair_within_past_anchor',(z[1]['clean_low'],z[1]['clean_high'],z[1]['hlreset'])==(10,12,1))
check('repair_below_past_anchor',(z[2]['clean_low'],z[2]['clean_high'],z[2]['hlreset'])==(9,11,2))
check('repair_above_past_anchor',(z[3]['clean_low'],z[3]['clean_high'],z[3]['hlreset'])==(12,14,3))
z=a.clean_high_low([row(1,0,0,11,0),row(2,12,10,11)])
check('no_future_anchor_backfill',z[0]['clean_high']is None and z[0]['clean_low']is None)
check('ratio_exact8_kept',a.clean_high_low([row(1,80,10,11)])[0]['clean_high']==80)
check('ratio_gt8_NULL',a.clean_high_low([row(1,81,10,11)])[0]['clean_high']is None)
r=a.cs_hl([row(1,12,10,11),row(3,14,12,13)],'2020-12')
check('overnight_below_and_observed_gap',(r['daily'][1]['low_t'],r['daily'][1]['high_t'],len(r['daily']))==(11,13,2))
r=a.cs_hl([row(1,12,10,11),row(2,10,8,9)],'2020-12')
check('overnight_above',(r['daily'][1]['low_t'],r['daily'][1]['high_t'])==(9,11))
rows=[row(i+1,12,10,11)for i in range(12)]
check('exact10spread_month_NULL',a.cs_hl(rows[:11],'2020-12')['status']=='INSUFFICIENT_SPREAD_COUNT')
check('11spread_month_valid',a.cs_hl(rows,'2020-12')['spread_count']==11 and a.cs_hl(rows,'2020-12')['status']=='VALID')
negative=[row(1,12,10,11),row(2,22,20,21)]
check('negative_spread_clipped_zero',a.cs_hl(negative,'2020-12')['daily'][1]['spread']==0)
(H/'boundary_checks.json').write_text(json.dumps({'status':'PASS_ARTIFICIAL_COMPONENT_BOUNDARIES','count':len(checks),'checks':checks,'exit':0,'real_input_reads':0},indent=2)+'\n')
print(len(checks),'PASS')
