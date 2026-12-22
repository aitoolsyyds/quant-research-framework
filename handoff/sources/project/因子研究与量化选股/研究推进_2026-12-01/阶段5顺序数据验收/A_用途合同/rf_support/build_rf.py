from pathlib import Path
import json,csv,zipfile,gzip,datetime,decimal,hashlib,math,collections
O=Path(__file__).resolve().parent;R=O.parents[3];P=R/'研究数据/纳斯达克免费数据获取_2026-11-30';SRC=R/'资料整理/全量因子指标目录_2026-12-01/literature/sources/jkp/src/jkp/data/aux_functions.py'
def save(n,v):(O/n).write_text(json.dumps(v,ensure_ascii=False,indent=2)+'\n')
def read(name):
 p=P/'raw/references'/name;z=zipfile.ZipFile(p);assert len(z.namelist())==1;content=z.read(z.namelist()[0]).decode('utf-8-sig');lines=content.splitlines();rows=[];annual=[]
 for n,line in enumerate(lines,1):
  a=next(csv.reader([line]));key=a[0].strip() if a else ''
  if key.isdigit() and len(key) in [4,6,8]:
   value=decimal.Decimal(a[-1].strip());row={'key':key,'rf_source_percent':str(value),'rf_decimal':str(value/100),'source_line':n}
   (annual if len(key)==4 else rows).append(row)
 meta=json.loads(Path(str(p)+'.meta.json').read_text());return p,rows,annual,{'member':z.namelist()[0],'header':lines[:6],'metadata':meta}
names=['F-F_Research_Data_Factors_daily_CSV.zip','F-F_Research_Data_5_Factors_2x3_daily_CSV.zip','F-F_Research_Data_Factors_CSV.zip'];loaded=[read(n) for n in names];daily=loaded[0][1];daily5=loaded[1][1];monthly=loaded[2][1];annual=loaded[2][2]
for rows in [daily,daily5,monthly]:
 keys=[x['key'] for x in rows];assert keys==sorted(set(keys));assert all(math.isfinite(float(x['rf_decimal'])) and decimal.Decimal(x['rf_source_percent']) not in [decimal.Decimal('-99.99'),decimal.Decimal('-999')] for x in rows)
 for x in rows:datetime.datetime.strptime(x['key'],'%Y%m%d' if len(x['key'])==8 else '%Y%m')
d={x['key']:x for x in daily};d5={x['key']:x for x in daily5};mo={x['key']:x for x in monthly};common=d.keys()&d5.keys();diff=[k for k in sorted(common) if d[k]['rf_decimal']!=d5[k]['rf_decimal']]
calpath=P/'derived/XNAS_alias_schedule_1971_2026.csv.gz';cal=list(csv.DictReader(gzip.open(calpath,'rt')));target=[z['session_date'].replace('-','') for z in cal if '1997-01-01'<=z['session_date']<='2025-12-31'];missing=[k for k in target if k not in d];extra=[k for k in d if '19970101'<=k<='20251231' and k not in set(target)]
months=[f'{y}{m:02d}' for y in range(1997,2026) for m in range(1,13)];monthly_missing=[k for k in months if k not in mo];groups=collections.defaultdict(list)
for z in daily:groups[z['key'][:6]].append(z)
comparisons=[]
for k,g in groups.items():
 if k not in mo:continue
 actual=math.prod(1+float(z['rf_decimal']) for z in g)-1;monthlyrf=float(mo[k]['rf_decimal']);N=len(g)
 # Printed RF precision .01 percentage point. Validate compatibility using rounding intervals, not guessed exact equality.
 lo=math.prod(1+float(z['rf_decimal'])-.00005 for z in g)-1;hi=math.prod(1+float(z['rf_decimal'])+.00005 for z in g)-1
 comparisons.append({'month':k,'daily_count':N,'compound_daily_decimal':actual,'monthly_decimal':monthlyrf,'difference':actual-monthlyrf,'rounding_intervals_overlap':lo<=monthlyrf+.00005 and hi>=monthlyrf-.00005})
annualqc=[]
for a in annual:
 ys=[mo.get(a['key']+f'{m:02d}') for m in range(1,13)]
 if not all(ys):continue
 annualqc.append({'year':a['key'],'monthly_compound':math.prod(1+float(z['rf_decimal']) for z in ys)-1,'annual_decimal':float(a['rf_decimal']),'rounding_intervals_overlap':math.prod(1+float(z['rf_decimal'])-.00005 for z in ys)-1<=float(a['rf_decimal'])+.00005 and math.prod(1+float(z['rf_decimal'])+.00005 for z in ys)-1>=float(a['rf_decimal'])-.00005})
for filename,rows,period in [('rf_french_daily.csv',daily,'daily'),('rf_french_monthly.csv',monthly,'monthly')]:
 with (O/filename).open('w',newline='') as f:
  w=csv.writer(f);w.writerow(['period','rf_source_percent','rf_decimal','source_line','historical_available_after','snapshot_observed_at_utc'])
  meta=loaded[0 if period=='daily' else 2][3]['metadata'];observed=meta.get('downloaded_at_utc',meta['attempted_at_utc'])
  for z in rows:w.writerow([z['key'],z['rf_source_percent'],z['rf_decimal'],z['source_line'],'',observed])
with (O/'rf_jkp_ff_monthly_div21_daily_proxy.csv').open('w',newline='') as f:
 w=csv.writer(f);w.writerow(['session_date','source_month','rf_daily_decimal','monthly_source_percent','source_line','historical_available_after','route'])
 for z in cal:
  k=z['session_date'].replace('-','');month=k[:6]
  if month in mo and '19970101'<=k<='20251231':v=mo[month];w.writerow([z['session_date'],month,str(decimal.Decimal(v['rf_decimal'])/21),v['rf_source_percent'],v['source_line'],'','FF_MONTHLY_FALLBACK_ONLY_NOT_CRSP_PRIORITY'])
source=SRC.read_text().splitlines();save('author_source_evidence.json',{'path':str(SRC),'commit':'8477adf3071e5e79bcae18d0c11e2cf2fd1f84be','sha256':hashlib.sha256(SRC.read_bytes()).hexdigest(),'ranges':{f'{a}-{b}':'\n'.join(f'{i+1}: {source[i]}' for i in range(a-1,b)) for a,b in [(483,494),(1336,1363),(2394,2414),(2604,2618),(2732,2737),(9403,9442)]},'definition':'ret_exc=ret-coalesce(t30ret,rf)/scale; daily scale=21, monthly scale=1; RF joined by calendar MMYY; rvol std(ret_exc) with raw ret near-constant guard; rmax5 top5 raw ret','missing_primary':'project filename inventory found no crsp_mcti/t30ret/ff_factors_monthly parquet; public FF monthly zip is fallback candidate, not evidence that CRSP t30ret equals FF RF'})
inputs=[SRC,calpath,P/'derived/calendar_provenance.json']+[p for p,*_ in loaded]+[Path(str(p)+'.meta.json') for p,*_ in loaded];save('input_manifest.json',[{'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()} for p in inputs]);save('public_file_headers.json',[{'path':str(p.resolve()),**h} for p,rows,a,h in loaded])
qc={'status':'PASS_LOCAL_RF_PARSE_NUMERIC_CALENDAR_QC_ONLY','series':[{'file':str(p.resolve()),'rows_before':len(rows),'rows_after':len(rows),'annual_summary_rows_excluded':len(a),'first':rows[0]['key'],'last':rows[-1]['key'],'null':0,'duplicate_periods':0,'nonfinite':0,'min_decimal':min(float(z['rf_decimal']) for z in rows),'max_decimal':max(float(z['rf_decimal']) for z in rows),'zero_observations':sum(decimal.Decimal(z['rf_decimal'])==0 for z in rows)} for p,rows,a,h in loaded],'study_plus_warmup':{'start':'1997-01-01','end':'2025-12-31','reference_calendar_sessions':len(target),'daily_missing':missing,'daily_extra':extra,'monthly_periods':len(months),'monthly_missing':monthly_missing,'calendar_limit':'exchange_calendars4.13.3 XNAS alias XNYS; engineering reference, not official Nasdaq validation'},'independent_daily_RF_3factor_vs5factor':{'overlap':len(common),'unequal_count':len(diff),'unequal_dates':diff},'daily_to_monthly_rounding_QC':{'tested_months':len(comparisons),'incompatible_months':[z for z in comparisons if not z['rounding_intervals_overlap']]},'monthly_to_annual_unit_QC':{'tested_years':len(annualqc),'incompatible_years':[z for z in annualqc if not z['rounding_intervals_overlap']]},'original_daily_vs_month_div21':'Different definitions; no equality assumption','historical_available_after':'UNKNOWN; file vintage/observation dates do not establish historical publication','no_factor_or_ret_exc_calculated':True};save('qc_report.json',qc);save('daily_monthly_rf_diagnostic.json',comparisons);save('monthly_annual_rf_diagnostic.json',annualqc);print(json.dumps(qc,ensure_ascii=False))
