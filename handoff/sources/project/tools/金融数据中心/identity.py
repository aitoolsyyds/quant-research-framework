from center import O,M,V,B,read,sha,guard,now,write,check,external_output_lock
from quality import Q
from normalize import connect,quote
def audit():
    guard(Q)
    ref=read(O/'05_检索与数据接口/候选目录.json')
    check(sha(__import__('pathlib').Path(ref['path']))==ref['sha256'],'catalog')
    inv=read(M/'冻结任务.json')
    res=dict(at=now(),status='REVIEW',scope='same permanent identifier across snapshots only',comparisons={})
    with connect() as d:
        q=d.execute
        q(f"""attach '{ref['path']}' as archive (read_only)""")
        q(f"""create table bridge as select p."table" dataset,p.permaticker,p.ticker prior_symbol,t.ticker current_symbol,p.category prior_category,t.category current_category,p.exchange prior_exchange,t.exchange current_exchange from '{B}/clean/tickers.parquet' p join archive.candidate.tickers t using("table",permaticker) qualify count(*) over(partition by p."table",p.permaticker)=1""")
        q(f"""copy (select * from bridge where prior_symbol<>current_symbol or prior_category<>current_category or prior_exchange<>current_exchange) to '{Q}/identity_delta.parquet' (format parquet)""")
        for t,source in [('stocks','stocks'),('funds','funds'),('fundamentals','fundamentals'),('daily','fundamentals'),('insiders','insiders')]:
            keys=[quote(k) for k in inv[t]['pk'] if k!='ticker']
            sel=','.join('x.'+k for k in keys)
            eq=' and '.join('x.'+k+'=y.'+k for k in keys)
            p=Q/(t+'_changes.parquet')
            save=Q/(t+'_alias_candidates.parquet')
            sql=f"""select b.permaticker,x.ticker prior_symbol,y.ticker current_symbol,{sel} from '{p}' x join bridge b on x.ticker=b.prior_symbol and b.dataset='{source}' join '{p}' y on b.current_symbol=y.ticker and {eq} where x.state='OLD_ONLY' and y.state='NEW_ONLY' and b.prior_symbol<>b.current_symbol"""
            q(f"copy ({sql}) to '{save}' (format parquet)")
            matched=q(f"select count(*) from '{save}'").fetchone()[0]
            n=q(f"select count(*) from '{p}' where state='OLD_ONLY'").fetchone()[0]
            res['comparisons'][t]=dict(total_old_keys=n,candidate_renamed=matched,unmatched=n-matched,sha256=sha(save))
        res['bridge']=sha(Q/'identity_delta.parquet')
    write(Q/'跨版本身份差异.json',res)
    print({t:(x['candidate_renamed'],x['unmatched']) for t,x in res['comparisons'].items()})
if __name__=='__main__':
    guard()
    with external_output_lock(M/'身份.lock'):audit()
