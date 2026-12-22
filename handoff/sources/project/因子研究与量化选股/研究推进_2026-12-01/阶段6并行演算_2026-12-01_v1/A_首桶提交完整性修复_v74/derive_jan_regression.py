"""Keep the separately released January comparator usable from an A74-owned run."""
from frozen_a73 import A73, HERE, THIN_SHA, checked, member_index

r=member_index('THIN_CODE_MANIFEST.json',THIN_SHA)['jan_regression.py']
p=A73/'jan_regression.py'
source=checked(p,r['sha256']).decode()
a="from prepare_bucket import A69, A71, CAP, H, P, Inputs, canonical, need, save, sha, stat\nfrom thinrunner import decoded_microbatch, comparison_projection, future_release, rows_key"
b="from thinrunner import H, COMMIT_VERSION, VERIFIER_SHA, decoded_microbatch, comparison_projection, future_release, rows_key\nfrom prepare_bucket import A69, A71, CAP, P, Inputs, canonical, need, save, sha, stat"
assert source.count(a)==1
source=source.replace(a,b)
a="        need(m['result_origin']=='REAL' and m['complete_wire_match'] is True,'ACTUAL_FIRST_YEAR_H1_REQUIRED')"
b="""        need(m['result_origin']=='REAL' and m['complete_wire_match'] is True and
             m['commit_schema_version']==COMMIT_VERSION and m['commit_verifier_sha256']==VERIFIER_SHA,
             'ACTUAL_A74_FIRST_YEAR_H1_REQUIRED')"""
assert source.count(a)==1
source=source.replace(a,b)
p=HERE/'jan_regression.py'
compile(source,str(p),'exec')
with p.open('x') as f:
    f.write(source)
