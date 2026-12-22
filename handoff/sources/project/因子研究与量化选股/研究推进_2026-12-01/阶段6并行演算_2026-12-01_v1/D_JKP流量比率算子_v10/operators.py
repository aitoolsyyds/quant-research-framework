"""Fourteen explicitly native income-flow project expressions."""
from flow_context import InputIssue
from operators_v5_1 import safe_div
EXPRESSIONS={
'gp_at':('gp','assets',1,0),'gp_atl1':('gp','assets',3,12),'gp_ppen':('gp','ppnenet',1,0),'gp_sale':('gp','revenue',1,0),
'ebit_sale':('ebit','revenue',1,0),'ebit_at':('ebit','assets',1,0),'ebit_int':('ebit','intexp',1,0),
'ebitda_at':('ebitda','assets',1,0),'ebitda_ppen':('ebitda','ppnenet',1,0),'ebitda_sale':('ebitda','revenue',1,0),
'pi_sale':('ebt','revenue',1,0),'tax_pi':('taxexp','ebt',3,0),'rd_sale':('rnd','revenue',1,0),'rd_at':('rnd','assets',1,0)}
def calculate(name,context,count):
    numerator,denominator,mode,lag=EXPRESSIONS[name]
    if lag and count<=lag:raise InputIssue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_'+str(lag))
    value=context.gross_profit()if numerator=='gp'else context.read(numerator)
    return safe_div(value,context.read(denominator,lag,role='at_x'if denominator=='assets'else'raw'),mode)
