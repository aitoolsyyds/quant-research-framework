"""As-of calendar metadata only. No market inputs, entitlement, rank or scheduling."""
from datetime import timedelta, timezone
import clocks,current_windows,extension_review,session_review

def unknown():
    return dict(state='calendar_unavailable',candidate_count=None,signal=None,current=False)

def plan(line,now,calendar,prior):
    try:
        if now.utcoffset() is None:raise ValueError()
        days=list(calendar)
        if not days or days!=sorted(days) or now>=calendar[days[-1]][1]:raise ValueError()
        locked=[d for d in days if calendar[d][1]+timedelta(seconds=1)<=now]
        if line=='short':
            observed=locked[-2]
        elif line=='long':
            ends={d[:7]:d for d in days}
            observed=max(d for d in locked if ends[d[:7]]==d)
        else:raise ValueError()
        win=clocks.window(line,observed,calendar)
        required=list(clocks.inputs(dict(line=line,**win),calendar))
        local={k:win[k] for k in ('cutoff','signal','action','end')}
        if not clocks.local(win['signal'])<=now<clocks.local(win['end']):raise ValueError()
        old=prior.get('observed') if prior.get('state')=='not_issued' else None
        relation='unknown'
        if old and clocks.local(prior['as_of'])<=now:
            if old==observed:relation='same_period'
            elif old<observed:relation='older_period'
        return dict(state='calendar_only',observed=observed,local=local,
                    utc={k:clocks.local(t).astimezone(timezone.utc).isoformat() for k,t in local.items()},
                    required=len(required),first=required[0],last=required[-1],
                    phase='missed_open' if now>=clocks.local(win['action']) else 'before_open',
                    receipt_relation=relation,signal=None,candidate_count=None,current=False,
                    sources=[session_review.PIN,extension_review.PIN])
    except (TypeError,ValueError,KeyError,IndexError,AttributeError,OverflowError):
        return unknown()

def read(stamp,fresh):
    try:
        calendar=current_windows.calendar()
        now=clocks.local(stamp)
    except (OSError,TypeError,ValueError,KeyError,IndexError,AttributeError,OverflowError):
        return {line:unknown() for line in ('long','short')}
    return {line:plan(line,now,calendar,fresh.get('windows',{}).get(line,{})) for line in ('long','short')}
