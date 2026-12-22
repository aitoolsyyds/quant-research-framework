"""Supplied-context orchestration extracted from D43; all arithmetic remains D24/D23/D42."""
from decimal import localcontext,ROUND_HALF_EVEN
from datetime import datetime
VERSION='D46_HISTORY2_SUPPLIED_FACADE_V1'
def at(v):return datetime.fromisoformat(v.replace('Z','+00:00'))
def latest(xs):
 vs=[str(x)for x in xs if x is not None];return max(vs,key=at)if vs else None

def clock_group(xs):
 # Speculative reduction must not change original final latest exception priority.
 # On failure keep original ordered atoms; final latest still raises its original error.
 try:return [latest(xs)]
 except Exception:return list(xs)

def calculate(source_id,objects,security_ids,period,signal,outer_origin):
 m=objects['module'];ctx=objects['context'];month=m.shared.month(period)
 if objects.get('_d46_input_origin')!=outer_origin:raise ValueError('PREPARED_HISTORY_ORIGIN')
 if getattr(ctx,'origin',None)!='REAL':raise ValueError('EXISTING_TYPED_NATIVE_CONTEXT_REQUIRED_NO_ARTIFICIAL_CONSTRUCTOR')
 pool,poolerror,poolclocks=ctx.pool(month)
 if any(s not in pool for s in security_ids):raise ValueError('OUTPUT_NOT_IN_SUPPLIED_TARGET_REFERENCE')
 cache=objects.setdefault('_d46_numeric_cache',{});ranks=[]
 if source_id.endswith('MeanRankRevGrowth'):
  key=('RANK5',month)
  if key not in cache:cache[key]=[ctx.ranks(month-12*i)for i in range(1,6)]
  ranks=cache[key]
 out=[]
 rank_clock_ready=False;rank_clock_atoms=None;rd_clock_atoms={}
 with localcontext()as dc:
  dc.prec=80;dc.rounding=ROUND_HALF_EVEN
  for sid in security_ids:
   (carrier,cs),refs=ctx.carrier(month,sid);times=list(poolclocks);raw=None;state='HELD';reason=poolerror;exact=None;detail={}
   if not poolerror and source_id.endswith('MeanRankRevGrowth'):
    raw,state,reason,carrier,refs,exact=m.weighted_result(ctx,ranks,sid,month)
    if not rank_clock_ready:
     rank_clock_atoms=clock_group([x for part,error,used,clocks in ranks for x in clocks+[r.get('clock')for r in used]+[r.get('known_at')for r in used]])
     rank_clock_ready=True
    times +=rank_clock_atoms
    detail={'reference_rank_months':[month-12*i for i in range(1,6)]}
   elif not poolerror:
    if cs!='VALID_CARRIER':state='HELD'if cs.startswith('HELD')else'SOURCE_NULL';reason=cs
    else:
     base=m.k.month(carrier['reportperiod'])+6;part,error,used,clocks=ctx.rdcohort(base)
     if base not in rd_clock_atoms:rd_clock_atoms[base]=clock_group(clocks+[r.get('clock')for r in used]+[r.get('known_at')for r in used])
     times +=rd_clock_atoms[base];reason=error;item=part.get(sid)
     if error:state='HELD'
     elif item is None:state='SOURCE_NULL';reason='ANNUAL_ROW_NOT_USABLE_IN_ORIGINAL_MODEL_COHORT_NO_LATE_RECOHORT'
     elif item['reportperiod']!=carrier['reportperiod']:state='HELD';reason='COHORT_REPORT_CARRIER_MISMATCH'
     else:
      raw=item['value'];state='FINITE'if raw is not None else'HELD'if item['state'].startswith('HELD')else'SOURCE_NULL';reason=item['reason'];detail={'annual_cohort':base}
      # The D43 carried-vintage notice check is not part of numerical OLS; preserve it explicitly.
      if raw is not None:
       notices=objects.get('notices');notice_clock=objects.get('notice_clock')
       if notices is None or notices and notice_clock is None:raw=None;state='HELD';reason='MISSING_CARRIED_NONRELIANCE_CONTROL'
       else:
        native=sid.split(':')[1];notes=[n for n in notices if str(n['permaticker'])==native];usedcells=item['current_input_cells']+[c for a in item.get('annual_inputs',[])for c in a['input_cells']]
        problem=m.k.carried_notice_reason(usedcells,notes,signal,notice_clock)if notes else None
        if problem:
         raw=None;state='HELD';reason=problem;times +=[notice_clock(n['filing_date'])for n in notes if notice_clock(n['filing_date'])and at(notice_clock(n['filing_date']))<=at(signal)]
   times +=[r.get('clock')for r in refs]+[r.get('known_at')for r in refs];clock=latest(times)
   if clock and at(clock)>at(signal):raw=None;state='HELD';reason='FUTURE_REQUIRED_CONTEXT_CLOCK'
   out.append(dict(source_id=source_id,source_version='9f053398c4995651d822e90d81526d0644c6f3e5',project_version=m.SPECS[source_id][0],origin='REAL'if outer_origin=='REAL'else'ARTIFICIAL',test_only=outer_origin!='REAL',security_id=sid,period_id=period,raw_value=raw,value_status=state,reason=reason,latest_input_available_at=clock,context_version=VERSION,raw_exact_rational_diagnostic=exact,input_locators=[r.get('typed_locator',r.get('locator'))for r in refs],detail=detail,actual_published_at=None,actual_available_at=None,unit_basis='ADOPTED_NATIVE_ARY_COHORT_SOURCE_UNIT'))
 return out
