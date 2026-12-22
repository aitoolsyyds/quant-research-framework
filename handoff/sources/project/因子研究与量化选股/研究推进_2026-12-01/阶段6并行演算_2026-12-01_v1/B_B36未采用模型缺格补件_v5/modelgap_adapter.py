"""Known field carry absence is modelNULL, not providerNULL or unknown-quality.
Factory subclass only: frozen V4 and pinned QuarterPanel are never modified.
"""
from fractions import Fraction
VERSION='B36_FIELDWISE_KNOWN_MODEL_CARRY_GAP_BOUNDARY_V5'
def context_class(v4_bridge):
 parent=v4_bridge.SelectedFiscalContext
 class ModelGapContext(parent):
  boundary_version=VERSION
  def _osap_grids(self,spec,mod,selected,sid,t):
   grids=super()._osap_grids(spec,mod,selected,sid,t)
   for grid in grids.values():
    for record in grid.values():
     for field,cell in list(record.items()):
      if cell.status=='CACHE_GAP'and any(r.get('source_ref',{}).get('namespace')=='REAL_PREPARED_FIELD_CARRY_GAP'for r in cell.refs):
       record[field]=mod.Cell(None,'KNOWN_MODEL_CARRY_GAP',cell.refs)
   return grids
  def _osap(self,spec,mod,op,entry,selected,sid,t):
   if spec['style']!='quarter8':return super()._osap(spec,mod,op,entry,selected,sid,t)
   original=mod.QuarterPanel
   class ModelGapPanel(original):
    def read(self,field,lag=0,dimension='ARQ',null_zero=False):
     key=self.target-lag;grid=self.qgrid if dimension=='ARQ'else self.ygrid
     if key in grid:
      cell=self.filled[field][key]if dimension=='ARQ'and field in self.filled else grid[key][field]
      if cell.status=='KNOWN_MODEL_CARRY_GAP':
       self.used.extend(dict(r,requested_field=field,requested_dimension=dimension,requested_calendar_lag=lag,absence_kind='KNOWN_AUTHOR_MODEL_CARRY_GAP_NOT_PROVIDER_NULL')for r in cell.refs)
       self.branches.append('DECLARED_'+dimension+'_FIELD_MODEL_CARRY_GAP_NULL:'+field+':'+str(lag))
       # Only the unchanged source caller's explicit null_zero flag may request0.
       return Fraction(0)if null_zero else None
     return super().read(field,lag,dimension,null_zero)
   class Proxy:
    QuarterPanel=ModelGapPanel
    def __getattr__(self,key):return getattr(mod,key)
   return super()._osap(spec,Proxy(),op,entry,selected,sid,t)
 return ModelGapContext
