"""One bounded source transform for auditable D30->D31 diff; never edits D30."""
from pathlib import Path
R=Path(__file__).resolve().parent
p=R/'fiscal_context.py';s=p.read_text()
assert "VERSION='D30_ARTIFICIAL_FISCAL_ASOF_CONTEXT_v1'" in s,'REQUIRES_UNMODIFIED_D30_COPY; DO_NOT_REAPPLY'
s=s.replace("VERSION='D30_ARTIFICIAL_FISCAL_ASOF_CONTEXT_v1'","VERSION='D31_ARTIFICIAL_FISCAL_ASOF_CONTEXT_MISSING_MERGE_FIX_v1'")
s=s.replace("self._jkp(spec,ctxmod,op,entry,selected,sid,t)","self._jkp(spec,ctxmod,op,entry,selected,sid,t,signal)")
s=s.replace('def _jkp(self,spec,mod,op,entry,selected,sid,t):','def _jkp(self,spec,mod,op,entry,selected,sid,t,signal):')
s=s.replace("branches={};allused=[];proof={}","branches={};proof={}")
s=s.replace("   branches[dim]=dict(value=value,dimension=dim,reportperiod=rp,state=state,reason=reason)\n   proof[dim]=dict(branches[dim],used=used,operator_branches=ctx.branches if ctx else [])\n   allused+=used\n  chosen,why=mod.merge(branches['ARY'],branches['ARQ'])\n  # Unknown branch cannot disappear merely because merge prefers a finite counterpart.\n  if any(b['state']=='HELD'for b in branches.values()):return None,'HELD','UNRESOLVED_ANNUAL_OR_QUARTER_BRANCH',allused,dict(branches=proof,merge_reason=why)\n  return chosen['value'],chosen['state'],chosen['reason'],allused,dict(branches=proof,merge_reason=why)","""   branches[dim]=qualify_branch(dict(value=value,dimension=dim,reportperiod=rp,state=state,reason=reason),used,signal)
   proof[dim]=dict(branches[dim],used=used,operator_branches=ctx.branches if ctx else [])
  chosen,why,required=resolve_merge(branches,mod.merge)
  necessary_used=[ref for dim in required for ref in proof[dim]['used']]
  return chosen['value'],chosen['state'],chosen['reason'],necessary_used,dict(branches=proof,merge_reason=why,required_branches=required)""")
s=s.replace("""     if row is None:
      # No filing day means quarterly proxy start is genuinely unknown, not invented.
      continue
     start=mod.quarter_start(rp,row['filing_day']);carry=3
     if start is None:continue
    cells=self.cells(row,dim,rp,fields,anchor=start)
    for mm in range(start,min(start+carry,t+1)):grid[mm]={f:mod.Cell(c['value'],c['state'],c['refs'])for f,c in cells.items()}""", """     if row is None:
      # filing delay<=6 -> possible start m+3..m+6; carry3 -> union m+3..m+8.
      # It may also be ineligible (delay>6). Keep uncertainty only in that union.
      # Later report rows overwrite older candidates exactly as the original grid.
      for mm in range(m+3,min(m+9,t+1)):
       refs={f:dict(source_ref={'namespace':'ARTIFICIAL_DECLARED_UNRESOLVED_REPORT','locator':'UNKNOWN_ARQ_CARRY:'+rp},reportperiod=rp,dimension=dim,field=f,native_assumed_available_at=None,model_anchor_next_session_close=None,possible_carry_month_bounds=[mlabel(m+3),mlabel(m+8)],uncertainty='NO_ASOF_FACT_OR_FILING_DAY')for f in fields}
       grid[mm]={f:mod.Cell(None,'HELD_UNKNOWN_ARQ_PROXY_CARRY',(refs[f],))for f in fields}
      continue
     start=mod.quarter_start(rp,row['filing_day']);carry=3
     if start is None:continue
    cells=self.cells(row,dim,rp,fields,anchor=start)
    for mm in range(start,min(start+carry,t+1)):grid[mm]={f:mod.Cell(c['value'],c['state'],c['refs'])for f,c in cells.items()}""")
s=s.replace("   for dim in ('ARY','ARQ'):\n    cur,rp,cs=pick(dim,t)","   branch_used={}\n   for dim in ('ARY','ARQ'):\n    used_start=len(used)\n    cur,rp,cs=pick(dim,t)")
s=s.replace("""    branches[dim]=dict(value=value,dimension=dim,reportperiod=rp,state=state,reason=reason,count=count)
   mod=components(SPEC['JKP153:cash_at'])[0];chosen,why=mod.merge(branches['ARY'],branches['ARQ']);value=chosen['value'];state=chosen['state'];reason=chosen['reason']
   if any(b['state']=='HELD'for b in branches.values()):value=None;state='HELD';reason='UNRESOLVED_ANNUAL_OR_QUARTER_BRANCH'
   details=dict(branches=branches,merge_reason=why,calendar_lag=horizon)""", """    branch_used[dim]=used[used_start:]
    branches[dim]=qualify_branch(dict(value=value,dimension=dim,reportperiod=rp,state=state,reason=reason,count=count),branch_used[dim],signal)
   mod=components(SPEC['JKP153:cash_at'])[0];chosen,why,required=resolve_merge(branches,mod.merge);value=chosen['value'];state=chosen['state'];reason=chosen['reason']
   details=dict(branches={dim:dict(b,used=branch_used[dim])for dim,b in branches.items()},merge_reason=why,required_branches=required,calendar_lag=horizon)
   used=[ref for dim in required for ref in branch_used[dim]]""")
helpers='''
def qualify_branch(branch,used,signal):
 clocks=[aware(ref[k])for ref in used for k in ('native_assumed_available_at','model_anchor_next_session_close')if ref.get(k)]
 if any(at>signal for at in clocks):
  return dict(branch,value=None,state='HELD',reason='REQUIRED_EFFECTIVE_CLOCK_AFTER_SIGNAL',unqualified_exact=str(branch['value'])if branch['value']is not None else None)
 return branch

def resolve_merge(branches,source_merge):
 """Frozen annual/quarter priority over resolved branches, with unknown dominance.
 A finite annual wins ties; any known newer finite Q wins even against unknown A.
 A SOURCE_NULL still needs proof if its newer/equal report could otherwise win.
 Catalog report dates are metadata, not a dependency on unused numeric/clock facts.
 """
 a,q=branches['ARY'],branches['ARQ'];ad,qd=a['reportperiod'],q['reportperiod']
 if a['state']=='FINITE'and ((qd is not None and ad is not None and qd<=ad)or(qd is None and q['state']=='SOURCE_NULL')):
  return a,'ANNUAL_FINITE_NOT_OLDER_THAN_QUARTER',['ARY']
 if q['state']=='FINITE'and ((ad is not None and qd is not None and qd>ad)or a['state']=='SOURCE_NULL'):
  needed=['ARQ']if ad is None or(qd is not None and qd>ad)else['ARY','ARQ']
  return q,'FRESHER_QUARTER_OR_PROVED_ANNUAL_NULL',needed
 if a['state']=='FINITE':
  if q['state']=='SOURCE_NULL':return a,'ANNUAL_FINITE_NEWER_QUARTER_PROVED_NULL',['ARY','ARQ']
  return q,'UNRESOLVED_POTENTIALLY_PREFERRED_QUARTER',['ARQ']
 if a['state']=='SOURCE_NULL':
  chosen,why=source_merge(a,q)
  needed=['ARQ']if ad is None else['ARY','ARQ']
  return chosen,why,needed
 # Unknown annual cannot be coalesced away if it can still beat the Q value.
 needed=['ARY','ARQ']if qd is not None and(ad is None or qd>ad)else['ARY']
 return a,'UNRESOLVED_POTENTIALLY_PREFERRED_ANNUAL',needed

'''
s=s.replace('\ndef classify(reason):',helpers+'def classify(reason):');p.write_text(s)
