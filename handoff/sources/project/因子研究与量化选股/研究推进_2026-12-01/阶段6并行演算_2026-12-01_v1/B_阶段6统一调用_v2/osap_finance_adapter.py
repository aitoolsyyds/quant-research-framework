"""NativeCache selections + frozen annual/quarter panels; no accounting formula copies."""
from pathlib import Path
from datetime import date,datetime
from fractions import Fraction
from decimal import Decimal
import sys,json,pandas as pd

def calculate(g,c,routes,*,module,read_parquet,read_json,row,checked,NUM,BOARD,RUN):
 base=NUM/'D_共享财报公式组_v2';folder=Path(g['folder']);sys.path.insert(0,str(base));sys.path.insert(0,str(folder))
 sourcecalc=module('calculator',base/'calculator.py');ctxmod=module('context',base/'context.py')
 style=g['finance_style'];panel=ctxmod if style in ['annual15','annual7']else module('source_panel'if style=='annual5'else'quarter_panel_v9_1',checked(g['context']));op=module('_OSAP_financial_kernel',checked(g['operator']))
 fields=sorted({f for rt in routes for f in rt['source_entry']['numeric_fields']})
 if style in ['annual15','annual7']:fields=sorted(set(fields)|set(json.loads((base/'field_quality_read_plan.json').read_text())['numeric_fields']))
 packet=read_parquet(c['input_cache']).to_pandas();dimensions=['ARY','ARQ']if style=='quarter8'else['ARY'];packet=packet.loc[packet.dimension.isin(dimensions)].copy()
 qp=c.get('quality_cache')or dict(path=str(base/'quality12.parquet'),sha256=c['field_quality_required']['quality_cache_sha256']);quality={x['parquet_physical_ordinal']:x for x in read_parquet(qp).to_pylist()};refs={int(x['parquet_physical_ordinal']):x for x in read_json(c['source_refs'])}
 for field in ['date','reportperiod','lastupdated']:packet[field]=packet[field].map(lambda v:pd.Timestamp(v).date().isoformat()if pd.notna(v)else'')
 for field in fields:packet[field]=packet[field].map(lambda v:str(v)if v is not None and pd.notna(v)else'')
 meta=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived';master=pd.read_csv(meta/'security_master_native.csv',dtype=str,keep_default_na=False);sessions=pd.read_csv(BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz').rename(columns={'close':'close_at'});notices=pd.read_csv(meta/'financial_nonreliance_notices.csv',dtype=str,keep_default_na=False);overlay=json.loads((meta/'KHC_Assets_original_correction_overlay.json').read_text());index=pd.read_csv(RUN/'阶段5顺序数据验收/D_财报持仓/financial_ticker_coverage.csv',dtype=str,keep_default_na=False)
 native=module('_OSAP_existing_native_cache',NUM/'D_财报真实适配_v2/real_run_v1/native_cache.py').NativeCache(packet,master,sessions,notices,overlay,index,refs)
 month=ctxmod.month;target=month(c['period'][:4]+'-'+c['period'][4:]+'-01');clock=datetime.fromisoformat(c['decision_at']);grids={}
 for pid in c['fixed_native_ids']:
  security='SHARADAR:'+str(pid);identity=master.loc[master.security_id.eq(security)];assert len(identity)==1;currency=identity.currency.iloc[0];local=packet.loc[packet.ticker.eq(identity.ticker.iloc[0])]
  requests=[dict(request_id=dim+':'+end,security_id=security,dimension=dim,decision_at=clock.isoformat(),fields=fields,history_count=1,expected_reportperiod=end,expected_currency=currency)for dim,end in sorted(set(zip(local.dimension,local.reportperiod)))]
  response={x['request_id']:x for x in native.read(requests)['results']};bydim={}
  for dim in dimensions:
   grid={}
   for end in sorted(set(local.loc[local.dimension.eq(dim),'reportperiod'])):
    facts={x['field']:x for x in response[dim+':'+end]['records']};filings=[x['filing_date']for x in facts.values()if x.get('filing_date')];filing=max(filings)if filings else local.loc[local.reportperiod.eq(end),'date'].max();start=month(end)+6 if dim=='ARY'else panel.quarter_start(end,filing)
    if start is None:continue
    y,m=divmod(start,12);at=native.model_clock(date(y,m+1,1).isoformat());cells={}
    for field in fields:
     rec=facts.get(field)
     if rec is None:cells[field]=ctxmod.Cell(None,'MISSING_NATIVE_ASOF_FACT'if style=='quarter8'else'SOURCE_NOT_AVAILABLE',());continue
     q=quality[rec['source_ref']['parquet_physical_ordinal']];code,bits=q[field],q['domain__'+field];state='REJECTED_FIELD_QUALITY_'+str(code)if code>=4 else'REJECTED_FIELD_DOMAIN_'+str(bits)if bits else'SOURCE_MISSING'if rec['status']=='missing_source'and code in [1,2,3]else'REJECTED_NATIVE_'+rec['status']if rec['status']!='valid_native_fact'else'VALID'
     provenance=dict(security_id=security,field=field,dimension=dim,reportperiod=end,filing_date=rec['filing_date'],native_assumed_available_at=rec['available_at'],model_anchor_next_session_close=at,source_ref=rec['source_ref'],quality_enum=code,domain_bits=bits,native_unit=rec['unit'])
     cells[field]=ctxmod.Cell(Fraction(Decimal(rec['value']))if state=='VALID'else None,state,(provenance,))
    for public in range(start,start+(12 if dim=='ARY'else 3)):grid[public]=cells
   bydim[dim]=grid
  grids[security]=bydim
 out=[]
 for rt in routes:
  name=rt['source_entry']['name']
  for security,bydim in grids.items():
   ctx=ctxmod.AnnualContext(bydim['ARY'],target,ffill=name=='OperProfRDLagAT')if style in ['annual15','annual7']else panel.Panel(bydim['ARY'],target,name)if style=='annual5'else panel.QuarterPanel(bydim['ARQ'],bydim['ARY'],target,name)
   value=None;state='VALID_PROJECT_VARIANT'if style=='quarter8'else'VALID_PROJECT_FINITE_BRANCH';reasons=[]
   try:value=op.calculate(name,ctx)
   except sourcecalc.InputState as exc:
    reasons=[exc.code];state='HELD_SOURCE_BRANCH'if exc.code.startswith('HELD')else'REJECTED_FIELD_INPUT'if exc.code.startswith('REJECTED')else('SOURCE_DEFINED_NULL'if exc.code.startswith('SOURCE')else'MISSING_CACHE_MODEL_DEPENDENCY')if style=='quarter8'else('SOURCE_DEFINED_NULL'if exc.code.startswith('SOURCE')else'MISSING_CACHE_DEPENDENCY')if style=='annual5'else'MISSING_SOURCE_OR_CACHE_DEPENDENCY'
   times=[datetime.fromisoformat(x[k])for x in ctx.used for k in ['native_assumed_available_at','model_anchor_next_session_close']if x.get(k)];at=max(times)if times else None
   if value is not None and at and at>clock:value=None;state='REJECTED_FUTURE_INPUT';reasons.append('COMBINED_NATIVE_MODEL_AFTER_DECISION')
   if name=='SurpriseRD'and value is not None:value=int(value)
   out.append(row(rt,c,security,value,state,reasons+ctx.branches,at,component=name,unit='source conditional indicator'if name=='SurpriseRD'else'reported sameissuer amount ratios; annual/quarter source basis explicit, noFX'))
 return out
