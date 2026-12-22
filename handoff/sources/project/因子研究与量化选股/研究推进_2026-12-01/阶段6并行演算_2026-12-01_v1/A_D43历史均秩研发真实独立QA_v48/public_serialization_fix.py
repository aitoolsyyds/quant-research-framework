"""Convert public counter scalars without numeric-input rereads."""
import numpy as np
def plain(x):
 if isinstance(x,dict):return {str(k):plain(v)for k,v in x.items()}
 if isinstance(x,(list,tuple)):return [plain(v)for v in x]
 if isinstance(x,np.integer):return int(x)
 if isinstance(x,np.floating):return float(x)
 return x
