import importlib.util,json,sys
from pathlib import Path
import pandas as pd
P=Path(__file__).resolve().parent
BASE=P.parent
sys.dont_write_bytecode=True
def load(path):
 spec=importlib.util.spec_from_file_location('tested_interface',path);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);return m

def run(path):
 m=load(path);master=pd.DataFrame([{'ticker':'X','security_id':'SHARADAR:1','currency':'USD'}]);sessions=pd.DataFrame({'session_date':['2021-02-01','2021-03-01'],'close_at':['2021-02-01T21:00:00Z','2021-03-01T21:00:00Z']});cards=[{'field':'assets','unit':'currency','description':'native assets'}];empty=pd.DataFrame();checks=[]
 def add(name,ok,evidence):checks.append({'name':name,'pass':bool(ok),'evidence':evidence})
 base={'ticker':'X','dimension':'ARQ','reportperiod':'2020-12-31','fiscalperiod':'2020-Q4','date':'2021-01-29','assets':'10'}
 rows=[base,{**base,'date':'2021-02-26','assets':'20'},{**base,'date':'2021-02-26','assets':'21'}]
 def norm(rows,clock):return m.normalize_facts(pd.DataFrame(rows),cards,master,sessions,clock,empty,None)
 new=norm(rows,'2021-03-02T21:00:00Z');selected=m.select_vintages(new)
 add('published_conflict_retains_availability',all(r['available_at']=='2021-03-01T21:00:00+00:00' for r in new[1:]),new[1:])
 add('published_conflict_never_falls_back_to_old10',len(selected)==1 and selected[0]['value'] is None and selected[0]['filing_date']=='2021-02-26',selected)
 early=m.select_vintages(norm(rows,'2021-02-15T21:00:00Z'));add('future_conflict_preserves_public_old10',len(early)==1 and early[0]['value']=='10',early)
 edge=m.select_vintages(norm(rows,'2021-03-01T20:59:59.999999999Z'));add('conflict_not_public_one_ns_before_close',len(edge)==1 and edge[0]['value']=='10',edge)
 edge=m.select_vintages(norm(rows,'2021-03-01T21:00:00Z'));add('conflict_blocks_exactly_at_available_close',len(edge)==1 and edge[0]['value'] is None,edge)
 unique=m.select_vintages(norm(rows[:2],'2021-03-02T21:00:00Z'));add('legal_new_filing_selects20',len(unique)==1 and unique[0]['value']=='20',unique)
 missing=m.select_vintages(norm([base,{**rows[1],'assets':''}],'2021-03-02T21:00:00Z'));add('latest_missing_still_no_fallback',len(missing)==1 and missing[0]['status']=='missing_source' and missing[0]['value'] is None,missing)
 q=[{'security_id':'SHARADAR:1','currency':'USD','dimension':'ARQ','fiscalperiod':f,'reportperiod':d} for f,d in [('2020-Q3','2020-09-30'),('2020-FY','2020-12-31'),('2021-Q1','2021-03-31')]]
 add('ARQ_history_rejects_FY',not m.consecutive_periods(q,'ARQ')[0],m.consecutive_periods(q,'ARQ'))
 legal=[{**r,'fiscalperiod':'2020-Q4'} if r['fiscalperiod']=='2020-FY' else r for r in q];add('ARQ_history_accepts_real_Q4',m.consecutive_periods(legal,'ARQ')[0],m.consecutive_periods(legal,'ARQ'))
 for dim,token,expected in [('ARQ','2020-FY',False),('ARQ','2020-Q4',True),('ARY','2020-FY',True),('ARY','2020-Q4',False),('ART','2020-FY',False),('ART','2020-Q4',True)]:
  out=norm([{**base,'dimension':dim,'fiscalperiod':token}],'2021-03-02T21:00:00Z')[0];add(dim+'_'+token, (out['status']=='valid_native_fact')==expected,out)
 # Bad fiscal tag at a later public filing cannot trigger an old-value fallback either.
 out=m.select_vintages(norm([base,{**rows[1],'fiscalperiod':'2020-FY'}],'2021-03-02T21:00:00Z'));add('latest_bad_quarter_tag_no_old_fallback',len(out)==1 and out[0]['value'] is None and out[0]['filing_date']=='2021-02-26',out)
 return {'module':str(path),'passed':sum(c['pass'] for c in checks),'total':len(checks),'checks':checks}
if __name__=='__main__':
 target=Path(sys.argv[1]);out=Path(sys.argv[2]);result=run(target);out.write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:result[k]for k in ['passed','total']}));raise SystemExit(0 if result['passed']==result['total'] else 1)
