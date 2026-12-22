"""Units of the exact registered C81 formulas, not new factor definitions."""
PRICE_FORMULAIC={'009','012','023','024','052'}
MIXED_FORMULAIC={'046','049','051'}
def c81_unit(source_id):
 if source_id.startswith('FORMULAIC101:'):
  short=source_id.split(':')[-1]
  if short in PRICE_FORMULAIC:return'USD/fixed-snapshot split-adjusted share; literal source price-difference feature'
  if short in MIXED_FORMULAIC:return'source mixed branch: dimensionless +/-1 flag or USD/fixed-snapshot split-adjusted share price difference; no rescaling'
  return'dimensionless source ratio/correlation/intrinsic rank; literal field-unit constants retained; not portfolio score'
 if source_id=='QLIB::BETA':return'normalized price slope per input-session-slot index step; no annualization'
 if source_id.startswith('QLIB::'):return'dimensionless registered Qlib normalized ratio/rank/statistic; source field-unit epsilon retained'
 raise ValueError('EXACT_C81_SOURCE_UNIT_REQUIRED')
