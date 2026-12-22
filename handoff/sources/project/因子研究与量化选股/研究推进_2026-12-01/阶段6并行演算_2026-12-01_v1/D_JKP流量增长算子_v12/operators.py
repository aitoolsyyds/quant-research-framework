from flow_context import InputIssue
FIELDS={'sale':'revenue','cogs':'cor','sga':'sgna','dp':'depamor','tax':'taxexp','ebit':'ebit','ebitda':'ebitda','gp':'gp'}
def gross_profit(ctx,lag):
    if ctx.dimension=='ARY':
        try:return ctx.read('gp',lag)
        except InputIssue as e:
            if not e.code.startswith('SOURCE_MISSING_RAW_ROLE'):raise
            ctx.branches.append('ANNUAL_GP_TRUE_NULL_FALLBACK')
    else:ctx.branches.append('QUARTER_GP_CLEARED_REVENUE_MINUS_COR')
    return ctx.read('revenue',lag)-ctx.read('cor',lag)
def calculate(name,ctx,count):
    kind,suffix=name.split('_gr');h=36 if suffix.startswith('3')else 12
    if count<=h:raise InputIssue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_'+str(h))
    flow=FIELDS[kind]
    def read(lag):return gross_profit(ctx,lag)if kind=='gp'else ctx.read(flow,lag)
    now=read(0);old=read(h)
    if suffix.endswith('a'):
        assets=ctx.read('assets',role='at_x')
        if assets<=0:raise InputIssue('SOURCE_CURRENT_ASSET_NOT_POSITIVE')
        return (now-old)/assets
    if old<=0:raise InputIssue('SOURCE_LAG_FLOW_NOT_POSITIVE')
    return now/old-1
