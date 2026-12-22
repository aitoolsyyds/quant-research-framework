"""Evidence join for alternative filings. No signal values or labels are used."""
from diagnostic_v31 import PRIOR, PINS, source, run, check
from research_gp_packages import REPORT as PK
from research_gp_clock import REPORT as CLOCK, CAL
from research_gp_forms import REPORT as FORM

PINS.update({PK:'0511fc47d2fb33314992583ce0da64831b0928583d8996fb5ea6c986fcb91d6b',
    CLOCK:'5c7aad2955e83c9ee8c942747a547e25bd7748853c0ff40f624f08ded3156ef9',
    CAL:'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14',
    FORM:'97129f92007d42ab78387720b6c9c63b71f50abc1e9bf50758315c367621179f'})


def prepare(db):
    q=db.execute
    for p,name,alias in [(PRIOR,'长线逐键','x'),(PRIOR,'同池财报引用','legs'),(CLOCK,'截止日与备选','c'),
                         (PK,'输入与季包','b'),(PK,'申报定位','pkg'),(FORM,'新旧风险','old')]:
        source(db,p,name,alias)
    q("""create temp table cal as select session_date d, "close"::timestamptz closing,
        lead(closing) over(order by d) next_close from read_csv(?,all_varchar=true)""",[str(CAL)])
    check(q("""select count(*),count(distinct(x.security_id,x.d)) from x join c using(security_id,d)
        join cal using(d) where x.phase='ANCHOR' and c.ords=x.ids and c.cutoff=x.cutoff and
        x.cutoff=cal.closing+interval '1 second' and x.cutoff<c.anchor_time and c.anchor_time=cal.next_close
        and c.modeled<=x.cutoff and date_diff('month',c.period_end::date,x.d::date)=4
        and (c.earlier_state='EARLIER_CANDIDATE')=(x.earlier_ids is not null)
        and (x.earlier_ids is null or (c.earlier_ids=x.earlier_ids and c.route=x.earlier_route))""").fetchone()
        ==(111517,111517),'anchor identity')
    q("""create temp table previous as select x.security_id,x.d,max(p.d) previous_d,
        count(*) prior_count,count(distinct p.amount_review) states,
        bool_or(p.amount_review in ('WINDOW_ALERT','SOURCE_ALERT')) any_alert
        from x join old p on x.security_id=p.security_id and x.earlier_ids=p.ids
        and x.earlier_route=p.route and p.phase='FINITE' and p.d<x.d and p.cutoff<x.cutoff group by 1,2""")
    q("""create temp table refs as with ids as (
        select security_id,d,unnest(earlier_ids) idx,generate_subscripts(earlier_ids,1) slot from x
        where earlier_ids is not null)
        select i.*,c.cik original_cik,c.route,c.cutoff,b.reportperiod,b.fiscalperiod,b.cik,b.currency,
        b.multiple_versions,b.modeled_utc::timestamptz modeled,b.dimension,b.candidates,
        b.asset_aligned,b.gp_aligned,s.acc,s.on_time,s.index_hint,p.package,p.form,p.fp,p.fy,p.asset_check,p.gp_check,
        coalesce(b.candidates=1 and p.via='SEC_ID' and p.same_cik and p.same_day and p.same_end and p.nciks='1'
            and p.issuer=c.cik and s.cik=c.cik and p.form=s.form and p.fy=left(b.fiscalperiod,4)
            and ((p.fp='FY' and p.form='10-K' and right(b.fiscalperiod,2) in ('Q4','FY'))
              or (p.form='10-Q' and p.fp=right(b.fiscalperiod,2) and p.fp in ('Q1','Q2','Q3'))),false) strict_link,
        date_diff('month',b.reportperiod::date,i.d::date) age,
        4*left(b.fiscalperiod,4)::int+try_cast(right(b.fiscalperiod,1) as int) fq
        from ids i join c using(security_id,d) join b on i.idx=b.idx and i.security_id=b.security_id
        left join legs s on i.idx=s.idx and i.security_id=s.security_id and i.d=s.d and s.phase='ALTERNATIVE'
        left join pkg p on p.idx=i.idx and p.adsh=s.acc and p.via='SEC_ID'""")
    check(q("""select count(*),count(distinct (security_id,d,idx)),countif(index_hint is not null)
        from refs""").fetchone()==(323949,323949,318944),'all source rows')
    q("""create temp table windows as select security_id,d,count(*) parts,
        bool_and(cik=original_cik and dimension=route and cik!='' and modeled<=cutoff and age between 5 and 32)
        and count(cik)=count(*) and count(distinct currency)=1 and min(currency)!=''
        and count(currency)=count(*) and min(age)<=18 and arg_min(age,-slot)=min(age)
        and ((min(route)='ARY' and count(*)=1 and right(min(fiscalperiod),2)='FY')
         or (min(route)='ARQ' and count(*)=4 and count(fq)=4 and count(distinct fq-slot)=1
          and count(distinct (age+3*slot))=1)) axis_ok,
        bool_and(not multiple_versions) single_version,bool_and(strict_link) same_filing,
        bool_and(on_time) received,bool_and(index_hint) indexed,
        arg_max(asset_aligned,slot) assets_match,
        bool_and(gp_aligned) gp_tag_match from refs group by 1,2""")
    q("""create temp table result as select x.security_id,x.d,x.cutoff,c.anchor_time,c.period_end,c.route,
        c.earlier_state,c.earlier_age,c.notice_review,c.merge,x.earlier_ids,x.earlier_form_alerts,x.venue_hold,
        x.has_momentum,x.all_indexed,w.* exclude(security_id,d),v.previous_d,v.prior_count,v.states,v.any_alert,
        p.amount_review previous_amount,p.version_test,p.last_asset,
        coalesce(x.all_indexed and w.axis_ok and w.single_version and w.same_filing and w.assets_match
           and x.earlier_form_alerts=0 and x.venue_hold is null and not c.notice_review
           and p.amount_review='WINDOW_AMOUNT_CHECKED' and v.states=1 and not v.any_alert,false) evidence_match,
        'C' timing_grade,false released
        from x join c using(security_id,d) left join windows w using(security_id,d)
        left join previous v using(security_id,d)
        left join old p on x.security_id=p.security_id and p.d=v.previous_d and p.phase='FINITE'
        where x.phase='ANCHOR'""")
    check(q("""select count(*),count(distinct(security_id,d)),count(parts),count(previous_d),countif(all_indexed),
        countif(all_indexed is distinct from indexed),countif(released)
        from result""").fetchone()==(111517,111517,100617,70529,6930,0,0),'all windows')
    rows=q("""select route,count(*),countif(axis_ok),countif(single_version),countif(same_filing),
        countif(assets_match),count(previous_d),countif(previous_amount='WINDOW_AMOUNT_CHECKED'),
        countif(any_alert),countif(evidence_match)
        from result where all_indexed group by 1 order by 1""").fetchall()
    return dict(columns=['route','indexed','axis','single_version','same_filing','last_asset','prior',
                         'prior_amount_checked','prior_alert','joint_evidence'],
                rows=[list(r) for r in rows],
                reason_counts=[list(r) for r in q("""select earlier_state,count(*),countif(has_momentum)
                    from result group by 1 order by 1""").fetchall()]),[
        ('旧锚点分流','result','security_id,d'),('早期报表引用','refs','security_id,d,slot')]


if __name__=='__main__':
    run(__file__,'同分支早期窗口核对','原规则阻塞键全量。较早分支只复用此前同 ID、同有序行号窗口的证据。毛利标签不替代季度收入成本。金额、申报和主体提示不证明公开、到达、证券沿革或使用资格。',prepare)
