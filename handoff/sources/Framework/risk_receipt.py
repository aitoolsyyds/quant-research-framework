"""Reference-only checks, no risk metrics or authorizations."""
from pathlib import Path
import receipt as r,coverage02
from personal import ensure
PROOF='ae5888eaabf71f4a1aa034ee69d1150acef029e509360b0635235df8b62129bb'
EVIDENCE='Data/risk-evidence-v2.json'
HERE=Path(__file__).resolve().parent
def read(archive,cache):
    if archive.get('state')!='reconciled':return dict(state='not_applicable')
    try:
        proof_name='01-risk-check-'+PROOF[:16]+'.json'
        pin=r.raw_file(HERE,proof_name)
        ensure(r.sha(pin)==PROOF,'unreviewed audit')
        checked=r.parse(pin)
        ensure(checked['share_units']==r.sha(r.raw_file(HERE,'share_units.py')) and checked['program']==r.sha(r.raw_file(HERE,'audit_risk02.py')) and
               checked['personal_payload']==archive['payload'],'archive')
        raw=r.raw_file(r.ROOT,EVIDENCE)
        ensure(r.sha(raw)==checked['evidence'],'drift')
        doc=r.parse(raw)
        ensure(doc['contract']==checked['contract'] and doc['reference_only'] and not doc['numeric_display']
               and not doc['published_for_signal'],'scope')
        refs=[coverage02.source(k,v,cache) for k,v in doc['inputs'].items()]
        ensure(len(refs)==checked['input_count'] and all(coverage02.signature(f.stat())==sig for f,sig in refs),'sources')
        ensure(raw==r.raw_file(r.ROOT,EVIDENCE) and pin==r.raw_file(HERE,proof_name),'mid-read change')
        return dict(state='arithmetic_only',audit=PROOF,evidence=checked['evidence'],lines=checked['lines'],
            sources=len(refs),numeric_display=False,signal=False,positions=False,rank=False,current=False)
    except (OSError,KeyError,ValueError,TypeError,IndexError,AttributeError):
        return dict(state='unavailable')
