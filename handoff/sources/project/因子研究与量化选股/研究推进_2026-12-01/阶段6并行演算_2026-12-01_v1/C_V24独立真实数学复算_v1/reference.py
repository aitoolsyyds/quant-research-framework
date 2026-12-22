"""Independent cohort equations. No producer predictor/index/policy imports."""
import calendar
import re
from collections import defaultdict
from datetime import date
from decimal import Decimal as D, localcontext, ROUND_HALF_EVEN
from fractions import Fraction as F
import numpy as np

FIELDS = ('revenue', 'revenueusd', 'rnd')


def mi(text):
    d = date.fromisoformat(str(text))
    return d.year * 12 + d.month - 1


def period(m):
    y, z = divmod(m, 12)
    return f'{y:04d}{z+1:02d}'


def monthend(m):
    y, z = divmod(m, 12)
    return f'{y:04d}-{z+1:02d}-{calendar.monthrange(y,z+1)[1]:02d}'


def structure(row):
    try:
        if not row['fiscalperiod'].endswith('-FY'):
            return 'HELD_INVALID_FISCAL_LABEL'
        date.fromisoformat(row['reportperiod'])
    except (TypeError, ValueError):
        return 'HELD_INVALID_REPORTPERIOD'
    for c in row['cells'].values():
        if c['assumed_available_at'] is None:
            return 'HELD_SOURCE_TIMING_UNRESOLVED'
        s = c['status']
        if s not in ('valid_native_fact', 'missing_source', 'dependent_nonreliance_scope_review') and not s.startswith(('rejected_field_quality_', 'rejected_field_domain_')):
            return 'HELD_INPUT_CONTEXT_' + s
    return 'VALID_CARRIER'


def select_at(records, at, notices=()):
    """Own asof selection; normalized records are static, never final-notice state.

    Source filing clock bounds candidacy. Unknown timing is explicit and blocks
    any older good value of that report. Latest filing is chosen before validity.
    """
    candidates = [r for r in records if r['source_filing_clock'] is None or r['source_filing_clock'] <= at]
    unknown = {r['reportperiod'] for r in candidates if r['assumed_available_at'] is None}
    groups = defaultdict(list)
    for r in candidates:
        if r['assumed_available_at'] is not None and r['assumed_available_at'] <= at:
            groups[r['reportperiod'], r['field']].append(r)
    selected = []
    for group in groups.values():
        latest = max(r['filing_date'] for r in group)
        rows = [r for r in group if r['filing_date'] == latest]
        r = rows[0].copy()
        if len(rows) != 1:
            r.update(value=None, status='ambiguous_latest_vintage')
        if r['status'] == 'valid_native_fact' and any(n['at'] is not None and n['at'] <= at and r['filing_date'] < n['filing_date'] for n in notices):
            r.update(value=None, status='dependent_nonreliance_scope_review')
        selected.append(r)
    keys = {(r['reportperiod'], r['field']) for r in selected}
    for r in selected:
        if r['reportperiod'] in unknown:
            r.update(value=None, status='unresolved_source_timing_no_old_fallback')
    for r in candidates:
        k = (r['reportperiod'], r['field'])
        if r['reportperiod'] in unknown and k not in keys:
            selected.append(dict(r, value=None, status='unresolved_source_timing_no_old_fallback'))
            keys.add(k)
    return selected


def rows_at(records, at, m, notices=()):
    groups = defaultdict(dict)
    for r in select_at(records, at, notices):
        groups[r['reportperiod']][r['field']] = r
    out = []
    for report, cells in groups.items():
        first = next(iter(cells.values()))
        try:
            ready = mi(report) + 6 <= m
        except (ValueError, TypeError):
            ready = True
        if ready:
            out.append({'security_id': first['security_id'], 'reportperiod': report, 'fiscalperiod': first['fiscalperiod'], 'dimension': 'ARY', 'cells': cells})
    return out


def carrier(rows, m):
    try:
        active = [r for r in rows if mi(r['reportperiod']) + 6 <= m <= mi(r['reportperiod']) + 17]
    except (ValueError, TypeError):
        return None, 'HELD_UNRESOLVED_REPORT_KEY'
    if not active:
        return None, 'SOURCE_NULL_NO_ANNUAL_CARRIER_6_17'
    latest = max(active, key=lambda r: r['reportperiod'])
    return latest, structure(latest)


def value(row, f):
    if f not in row['cells']:
        return None, 'HELD_UNBOUND_FIELD_' + f
    cell = row['cells'][f]
    if cell['status'] == 'missing_source':
        return None, 'SOURCE_NULL_' + f
    if cell['status'] != 'valid_native_fact':
        return None, 'HELD_INPUT_' + cell['status'] + ':' + f
    return D(cell['value']), 'VALID'


def refs(row, fields):
    if row is None:
        return []
    return [{'field': f, 'ordinal': row['cells'][f]['source_ref']['parquet_physical_ordinal'],
             'part': row['cells'][f]['source_ref']['cache_source_part_index'],
             'filing_date': row['cells'][f]['filing_date'],
             'native_assumed_at': row['cells'][f]['assumed_available_at'],
             'status': row['cells'][f]['status'], 'quality_enum': row['cells'][f]['quality_enum'],
             'domain': row['cells'][f]['quality_domain']} for f in fields if f in row['cells']]


def rank_pool(now, before, pool):
    result = {}
    sortable = []
    for sid in sorted(pool, key=lambda s: int(s.split(':')[1])):
        a, ast = now.get(sid, (None, 'SOURCE_NULL_NO_ANNUAL_CARRIER_6_17'))
        b, bst = before.get(sid, (None, 'SOURCE_NULL_NO_ANNUAL_CARRIER_6_17'))
        item = dict(security_id=sid, rank=None, ratio=None, state='SOURCE_NULL', reason='MISSING_CALENDAR_CARRIER', input_cells=[])
        if a is not None or b is not None:
            item['input_cells'] = refs(a, ['revenueusd']) + refs(b, ['revenueusd'])
            failures = [s for s in (ast, bst) if s != 'VALID_CARRIER']
            if failures:
                held = next((s for s in failures if not s.startswith('SOURCE_NULL')), None)
                item.update(state='HELD' if held else 'SOURCE_NULL', reason=held or failures[0])
            else:
                av, sa = value(a, 'revenueusd')
                bv, sb = value(b, 'revenueusd')
                held = next((s for s in (sa, sb) if s.startswith('HELD')), None)
                if held:
                    item.update(state='HELD', reason=held)
                elif av is None or bv is None or av <= 0 or bv <= 0:
                    item['reason'] = 'SOURCE_NULL_NONPOSITIVE_OR_MISSING_REVENUE'
                else:
                    ratio = F(av) / F(bv)
                    item.update(state='FINITE_RANK_INPUT', reason=None, ratio=str(ratio))
                    sortable.append((ratio, int(sid.split(':')[1]), sid))
        result[sid] = item
    for rank, (_, _, sid) in enumerate(sorted(sortable, key=lambda x: (-x[0], x[1])), 1):
        result[sid]['rank'] = rank
    return result


def annual_order(rows):
    if not rows:
        return [], 'SOURCE_NULL_EMPTY_HISTORY'
    if len({r['security_id'] for r in rows}) != 1:
        return [], 'HELD_CROSS_ENTITY'
    ordered = []
    for row in rows:
        if row.get('dimension', 'ARY') != 'ARY':
            return [], 'HELD_NON_ARY_ROW'
        match = re.fullmatch(r'([0-9]{4})-FY', str(row['fiscalperiod']))
        if not match or not 1 <= int(match[1]) <= 9999:
            return [], 'HELD_INVALID_FISCAL_YEAR_LABEL'
        try:
            if not re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}', str(row['reportperiod'])):
                raise ValueError()
            end = date.fromisoformat(row['reportperiod'])
        except (ValueError, TypeError):
            return [], 'HELD_INVALID_REPORTPERIOD'
        ordered.append(dict(row, fiscal_year=int(match[1])))
    if len({r['fiscal_year'] for r in ordered}) != len(ordered):
        return [], 'HELD_DUPLICATE_FISCAL_YEAR_AFTER_VINTAGE_SELECTION'
    ordered.sort(key=lambda r: (r['fiscal_year'], r['reportperiod']))
    if any(a['reportperiod'] >= b['reportperiod'] for a, b in zip(ordered, ordered[1:])):
        return [], 'HELD_FY_REPORT_ORDER_CONFLICT'
    return ordered, 'ORDERED'


def scalar_bins(values):
    """Independent linear float64 quantiles; matches declared qcut edge profile."""
    import bisect, math
    clean = sorted(float(x) for x in values if x is not None)
    if not clean:
        return [None] * len(values)
    edges = []
    for q in (0., 1. / 3, 2. / 3, 1.):
        h = (len(clean) - 1) * q
        lo, hi = math.floor(h), math.ceil(h)
        f = h - lo
        edge = clean[lo] + (clean[hi] - clean[lo]) * f if f < .5 else clean[hi] - (clean[hi] - clean[lo]) * (1 - f)
        if not edges or edge != edges[-1]:
            edges.append(edge)
    return [None if x is None or len(edges) < 2 else 1 if float(x) == edges[0] else bisect.bisect_left(edges, float(x)) for x in values]


def transforms(rows, precision):
    with localcontext() as ctx:
        ctx.prec = precision
        ctx.rounding = ROUND_HALF_EVEN
        xs, ys, sx, sy = [], [], [], []
        for i, row in enumerate(rows):
            rev, rs = value(row, 'revenue')
            rnd, ns = value(row, 'rnd')
            sales, ss = value(row, 'revenueusd')
            prev, ps = value(rows[i-1], 'revenueusd') if i else (None, 'SOURCE_NULL_NO_PREVIOUS_ROW')
            hx = next((s for s in (rs, ns) if s.startswith('HELD')), None)
            hy = next((s for s in (ss, ps) if s.startswith('HELD')), None)
            xs.append((1 + rnd / rev).ln() if not hx and rev is not None and rnd is not None and rev > 0 and rnd >= 0 else None)
            # Independent log-ratio expression. For profile80 audit use source
            # difference-of-logs explicitly; mathematical120 uses ratio.
            ys.append(((sales / prev).ln() if precision == 120 else sales.ln() - prev.ln()) if not hy and sales is not None and prev is not None and sales > 0 and prev > 0 else None)
            sx.append(hx)
            sy.append(hy)
        return xs, ys, sx, sy


def solve(xs, ys):
    """Pairwise exact covariance plus independent float64 reduced QR certificate."""
    pairs = [(F(x), F(y)) for x, y in zip(xs, ys) if x is not None and y is not None]
    n = len(pairs)
    if n < 6:
        return dict(state='SOURCE_NULL_LT6_VALID_PAIRS', slope=None, n=n)
    xx = sum(((a - b)**2 for i, (a, _) in enumerate(pairs) for b, _ in pairs[:i]), F())
    xy = sum(((a - b)*(y - z) for i, (a, y) in enumerate(pairs) for b, z in pairs[:i]), F())
    if not xx:
        return dict(state='HELD_EXACT_OR_PRECISION_SINGULAR', slope=None, n=n)
    scale = max(F(1), *(abs(a) for a, _ in pairs))
    disp = xx / (n*n*scale*scale)
    if disp <= F(1, 10**16):
        return dict(state='HELD_NEAR_SINGULAR_FIXED_DISPERSION', slope=None, n=n, dispersion_squared=str(disp))
    beta = xy / xx
    alpha = (sum((y for _, y in pairs), F()) - beta*sum((a for a, _ in pairs), F())) / n
    with localcontext() as ctx:
        ctx.prec = 80
        ctx.rounding = ROUND_HALF_EVEN
        b = D(beta.numerator)/D(beta.denominator)
        a = D(alpha.numerator)/D(alpha.denominator)
        dec = [(D(x.numerator)/D(x.denominator), D(y.numerator)/D(y.denominator)) for x,y in pairs]
        mx = sum(x for x,y in dec)/n
        my = sum(y for x,y in dec)/n
        sxx = sum((x-mx)**2 for x,y in dec)
        syy = sum((y-my)**2 for x,y in dec)
        residual = [y-a-b*x for x,y in dec]
        e0 = abs(sum(residual))
        e1 = abs(sum((x-mx)*r for (x,y),r in zip(dec,residual)))
        if e0 > D('1e-60')*max(D(1),sum(abs(y) for x,y in dec)) or e1 > D('1e-60')*max(D(1),(sxx*syy).sqrt()):
            return dict(state='HELD_DECIMAL_ORTHOGONALITY_FAILURE', slope=None)
        x = np.array([float(x) for x,y in pairs]);y = np.array([float(y) for x,y in pairs])
        xm,ym = x.mean(),y.mean()
        sd = np.std(x)
        if not np.isfinite(x).all() or not np.isfinite(y).all() or not np.isfinite(sd) or sd == 0:
            return dict(state='HELD_FLOAT64_REFERENCE_UNAVAILABLE',slope=None)
        q,r = np.linalg.qr(np.column_stack((np.ones(n),(x-xm)/sd)),mode='reduced')
        if sum(abs(np.diag(r))>1e-12) != 2:
            return dict(state='HELD_REFERENCE_RANK_OR_NONFINITE',slope=None)
        coef = np.linalg.solve(r,q.T@(y-ym))
        qb = float(coef[1]/sd);qa = float(ym+coef[0]-qb*xm)
        if not np.isfinite(qa) or not np.isfinite(qb):
            return dict(state='HELD_REFERENCE_RANK_OR_NONFINITE',slope=None)
        if abs(b-D(str(qb))) > D('1e-10')+D('1e-8')*abs(b) or abs(a-D(str(qa))) > D('1e-10')+D('1e-8')*abs(a):
            return dict(state='HELD_NUMERIC_CROSSCHECK_FIXED_TOLERANCE',slope=None)
        return dict(state='FINITE_DECIMAL80_PROJECT',slope=str(b),intercept=str(a),n=n,dispersion_squared=str(D(disp.numerator)/D(disp.denominator)),reference_slope=str(qb),reference_intercept=str(qa),residual_sum=str(e0),residual_x_sum=str(e1))


def gamma(xs,ys,years,sx,sy,lag):
    t = len(xs)-1
    pos = list(range(max(0,t-7),t+1))
    start = t
    while start and years[start]-years[start-1] == 1:
        start -= 1
    fp = list(range(max(start,t-7),t+1))
    required = {i-lag for i in set(pos+fp) if i >= lag}
    bad = [sx[i] for i in required if sx[i]]+[sy[i] for i in pos if sy[i]]
    if bad:
        result = dict(state='HELD_REQUIRED_RAW_WINDOW_INPUT',slope=None,input_reasons=sorted(set(bad)))
    else:
        freq = F(sum(i>=lag and xs[i-lag] is not None and xs[i-lag]>0 for i in fp),len(fp)) if len(fp)>=6 else None
        if freq is not None and freq < F(1,2):
            result = dict(state='SOURCE_NULL_FREQUENCY_LT_HALF',slope=None,frequency=str(freq))
        else:
            result = solve([xs[i-lag] if i>=lag else None for i in pos],[ys[i] for i in pos])
            result['frequency'] = str(freq) if freq is not None else None
    result.update(lag=lag,window_row_positions=pos,frequency_row_positions=fp)
    return result


def rd_case(rows,target):
    ordered,state = annual_order(rows)
    if state != 'ORDERED':
        return dict(state=state,value=None,gammas=[],annual_inputs=[])
    positions = [i for i,r in enumerate(ordered) if r['reportperiod']==target['reportperiod']]
    if len(positions) != 1:
        return dict(state='HELD_ANNUAL_TARGET_AMBIGUOUS',value=None,gammas=[],annual_inputs=[])
    ordered = ordered[:positions[0]+1]
    years = [r['fiscal_year'] for r in ordered]
    x,y,sx,sy = transforms(ordered,80)
    x120,y120,_,_ = transforms(ordered,120)
    gs = [gamma(x,y,years,sx,sy,n) for n in range(1,6)]
    gs120 = [gamma(x120,y120,years,sx,sy,n) for n in range(1,6)]
    diffs = []
    for a,b in zip(gs,gs120):
        if a['slope'] is not None and b['slope'] is not None:
            diffs.append(str(abs(D(a['slope'])-D(b['slope']))))
        elif a['state'] != b['state']:
            raise AssertionError('independent120/profile80 status discrepancy')
    finite = [D(g['slope']) for g in gs if g['slope'] is not None]
    if any(g['state'].startswith('HELD_') for g in gs):
        state,val = 'HELD_REQUIRED_GAMMA_NOT_CERTIFIED',None
    elif not finite:
        state,val = 'SOURCE_NULL_ALL_GAMMAS',None
    else:
        with localcontext() as ctx:
            ctx.prec=80;ctx.rounding=ROUND_HALF_EVEN
            state,val = 'FINITE_PROJECT',str(sum(finite)/len(finite))
    return dict(state=state,value=val,gammas=gs,annual_inputs=[{'reportperiod':r['reportperiod'],'fiscalperiod':r['fiscalperiod'],'input_cells':refs(r,FIELDS)} for r in ordered[max(0,len(ordered)-13):]],fiscal_years=years,independent120_differences=diffs)


def rd_pool(histories,pool,m):
    out=[]
    for sid in sorted(pool,key=lambda s:int(s.split(':')[1])):
        rows=histories.get(sid,[])
        current=[]
        for r in rows:
            try:
                if mi(r['reportperiod'])+6==m:current.append(r)
            except (ValueError,TypeError):pass
        if not current:continue
        item=dict(security_id=sid,cohort=period(m),reportperiod=None,ratio=None,bin=None,state='SOURCE_NULL',value=None,reason=None,gammas=[],annual_inputs=[],current_input_cells=[])
        if len(current)!=1:
            item.update(state='HELD_DUPLICATE_ANNUAL_COHORT_ROWS',reason='AMBIGUOUS_CURRENT_COHORT');out.append(item);continue
        row=current[0];item.update(reportperiod=row['reportperiod'],current_input_cells=refs(row,['revenue','rnd']))
        ss=structure(row)
        if ss!='VALID_CARRIER':item.update(state=ss,reason=ss);out.append(item);continue
        rv,rs=value(row,'revenue');nv,ns=value(row,'rnd')
        if rs.startswith('HELD') or ns.startswith('HELD'):item['reason']='HELD_CURRENT_RD_INTENSITY_INPUT'
        elif rv is None or nv is None or rv<=0 or nv<=0:item['reason']='SOURCE_NULL_NONPOSITIVE_OR_MISSING_CURRENT_RD_INTENSITY'
        else:
            with localcontext() as ctx:
                ctx.prec=80;ctx.rounding=ROUND_HALF_EVEN
                item.update(ratio=str(nv/rv),reason='VALID')
        out.append(item)
    labels=scalar_bins([None if r['ratio'] is None else D(r['ratio']) for r in out])
    for item,lab in zip(out,labels):
        if item['ratio'] is None:
            item['state']='HELD' if str(item['reason']).startswith(('HELD','AMBIGUOUS')) else 'SOURCE_NULL'
        elif lab!=3:item.update(bin=lab,state='SOURCE_NULL',reason='NOT_TOP_ANNUAL_COHORT_TERCILE')
        else:
            item['bin']=lab
            target=next(r for r in histories[item['security_id']] if r['reportperiod']==item['reportperiod'])
            item.update(rd_case(histories[item['security_id']],target))
            item['reason']=None if item['value'] is not None else item['state']
    return out
