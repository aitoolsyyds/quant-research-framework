"""Isolated year-admission extension of the original full artifact collector."""
from pathlib import Path
import ast,importlib.util
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;SOURCE=GOAL/'technical_bucketyear_collection_v1/collect.py';YEARS=list(map(str,range(2013,2026)))
sp=importlib.util.spec_from_file_location('_future44_original_collector',SOURCE);c=importlib.util.module_from_spec(sp);sp.loader.exec_module(c);c.HERE=HERE
raw=SOURCE.read_text()
for name,old,new in [('metadata',"year in ['2011','2012']","year in FUTURE_YEARS"),('owners',"year=='2012'","year in FUTURE_YEARS"),('collect_year',"if year=='2012':phase(meta,'scope','expected')","if year in FUTURE_YEARS:phase(meta,'scope','expected')")]:
 node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name==name);code=ast.get_source_segment(raw,node);c.need(code.count(old)==1,'EXACT_YEAR_ADMISSION_SITE');code=code.replace(old,new)
 if name=='owners':
  oldpath="meta=GOAL/'technical_bucket44_remaining_years_v1/2012'";c.need(code.count(oldpath)==1,'EXACT_OWNER_YEAR_PATH_SITE');code=code.replace(oldpath,"meta=GOAL/'technical_bucket44_remaining_years_v1'/year")
 c.FUTURE_YEARS=YEARS;exec(compile(code,str(SOURCE)+':future13_admission_only','exec'),vars(c))
# Native validation/counts/phase/state are exact original; collect_year changes only expected-phase year admission.
def verify_year(year):
 c.need(year in YEARS,'ONLY_FUTURE13_YEARS');c.CACHE.clear();return c.collect_year(year)
