"""Independent vectorised verification using the project qlib environment; no ranking changes."""
from pathlib import Path
import hashlib
import json
import math
import os
import sys
import tempfile

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
import selection_increment_v40 as src

EXPECTED='e0d11828b74fdfa0962370168f90dcffbfad9cb25ad5bfb2fbfc615bfb0cb458'


def close(a,b):
    np.testing.assert_allclose(a,b,rtol=0,atol=1e-10,equal_nan=False)


def verify():
    src.volume.require_external_output(src.OUT)
    src.require(Path(tempfile.gettempdir()).is_relative_to(src.volume.ROOT),'T7 required')
    path=src.OUT/('七步选股增量-'+EXPECTED[:12]+'.json')
    src.require(src.sha(path)==EXPECTED,'input changed')
    doc=json.loads(path.read_bytes())
    src.require(doc['code_sha256']==src.sha(Path(src.__file__)), 'code changed')
    p=src.inputs()
    panel=pd.read_parquet(p['逐股双时点.parquet'],filters=[('lane','=','long')],
                          columns=['d','sid','ticker','en','ex','ret','extra','cg','cm','eq'])
    ind=pd.read_parquet(p['历史行业及资产规模.parquet'])
    z=panel.merge(ind,on=['d','sid','ticker','cg','cm','eq'],validate='1:1')
    src.require(len(z)==27698 and z.d.nunique()==70 and z.ex.astype(str).max()<'2021-01-01','alignment')
    z['d']=z.d.astype(str)
    t=pd.read_csv(p['逐期权重漂移.csv'])
    t0=pd.read_csv(p['逐期时点.csv'])
    t=t.merge(t0[['method','scope','d','orig_cash','orig_px']],on=['method','scope','d'],validate='1:1')
    close(t.gross,t.orig_cash+t.orig_px)
    src.require(len(t)==6452,'cost records')
    for (m,s),f in t.groupby(['method','scope']):
        f=f.sort_values('d')
        for label,g in [('all',f),('first',f.iloc[:len(f)//2]),('second',f.iloc[len(f)//2:])]+[
                ('without_'+str(y),f[~f.d.str.startswith(str(y))]) for y in range(2015,2021)]:
            r=doc['screens'][m+'_'+s][label]
            for mode,fee in [('stress',25),('stress',50),('open',50)]:
                for i,j,k in [(0,'hi','lo'),(1,'lo','hi')]:
                    spread=(g['top_'+mode+'_'+j]-g['pool_'+mode+'_'+k])*fee/100
                    close((100*g.gross-spread).mean(),r[mode+str(fee)][i])
    out={}
    for name,rows in doc['pairs'].items():
        method,scope=name.split('_')
        a=pd.DataFrame.from_dict(rows['months'],orient='index').sort_index()
        x=z.copy()
        x['k']=20 if scope=='top20' else np.ceil(x.scored_n/5)
        x['side']=(x['eq']<=x.k).astype(int)-(x[method]<=x.k).astype(int)
        x=x[x.side!=0].copy()
        x['px']=100*x.ret*x.side/x.k
        x['cash']=100*x.extra*x.side/x.k
        grouped=x.groupby('d')
        close(grouped.px.sum(),a.price_pp)
        close(grouped.px.sum()+grouped.cash.sum(),a.gross_pp)
        close(grouped.size()/2,a.changed)
        for level,keys in [('joint',['sic2','size_band','tier']),('industry',['sic2']),
                           ('assets',['size_band']),('volume',['tier'])]:
            cells=x.groupby(['d',*keys,'side']).ret.agg(['count','size','sum']).unstack('side')
            both=cells['size'].min(axis=1,skipna=False).fillna(0)
            full=both.where((cells['size']==cells['count']).all(axis=1),0)
            effect=cells['sum'].div(cells['size']).mul(full,axis=0)
            pp=(effect[1]-effect[-1]).groupby(level=0).sum()*100/a.k
            data=np.column_stack([both.groupby(level=0).sum(),full.groupby(level=0).sum(),pp])
            close(data,np.array(a[level].tolist()))
        s=t[t.scope==scope].pivot(index='d',columns='method',values=['gross','top_stress_hi','top_stress_lo','top_open_hi','top_open_lo']).loc[a.index]
        for mode,fee in [('stress',25),('stress',50),('open',50)]:
            for idx,l,r in [(0,'hi','lo'),(1,'lo','hi')]:
                margin=s.gross*100-s['top_'+mode+'_'+l]*fee/100
                other=s.gross*100-s['top_'+mode+'_'+r]*fee/100
                close(margin['eq']-other[method],np.array(a[mode+str(fee)].tolist())[:,idx])
        jump=x[x.ret>=.50]
        by_id=x.groupby('sid').px.sum()/70
        out[name]=dict(changed=int(a.changed.sum()),known_price_pp=a.price_pp.mean(),
             jumps_in=int((jump.side==1).sum()),jumps_out=int((jump.side==-1).sum()),
             jumps_pp=jump.px.sum()/70,remaining_pp=a.price_pp.mean()-jump.px.sum()/70,
             min_without_one_id_pp=a.price_pp.mean()-by_id.max(),
             max_without_one_id_pp=a.price_pp.mean()-by_id.min(),
             same_sign_halves=bool(a.price_pp.iloc[:35].mean()*a.price_pp.iloc[35:].mean()>0))
    return dict(grade='C',formal=False,scope='2015–2020，仅已知价格贡献归因，单一证券及单月涨幅不低于50%的贡献分列，不换股、不重排、不补未核收益。',
                verified_sha256=EXPECTED,source_file=path.name,code=src.sha(Path(__file__)),
                counts=dict(months=280,cell_checks=1120,fee_endpoints=540,method_scope_dates=6452),
                summary=out)


if __name__=='__main__':
    result=verify()
    raw=(json.dumps(result,indent=1,sort_keys=True,ensure_ascii=False,allow_nan=False)+'\n').encode()
    digest=hashlib.sha256(raw).hexdigest()
    p=src.OUT/('七步组合交叉复核-'+digest[:12]+'.json')
    if not p.exists():
        with p.open('xb') as f:
            f.write(raw)
    src.require(src.sha(p)==digest,'readback')
    print(p,digest)
    print(json.dumps(result['summary'],ensure_ascii=False))

