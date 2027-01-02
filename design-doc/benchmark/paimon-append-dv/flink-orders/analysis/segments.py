# SPDX-License-Identifier: Apache-2.0
from collections import Counter,defaultdict
import csv,sys
from pathlib import Path
for tag in sys.argv[1:] or ['B']:
 d=Path(tag)
 io=defaultdict(Counter)
 for r in csv.DictReader(open(d/('io.csv' if tag=='B' else 'tier/io.csv'))):
    if r['file'].endswith('.parquet'):
        io[int(r['window'])-43][r['direction']+'_'+r['operation']]+=int(r['bytes'])/2**20
 data=list(csv.DictReader(open(d/'rounds.csv')))[44:]
 with open(d/'segments.csv','w')as f:
    w=csv.writer(f);w.writerow(['start','end','cpu','append','rewrite','merge_read','lookup','wa','ra','rewrites'])
    for i,j in [(1,192),(193,384),(1,384)]+[(k,k+31) for k in range(1,385,32)]:
        p=data[i-1:j]
        m=sum((io[k]for k in range(i,j+1)),Counter())
        a=m['write_append'];b=m['write_compact'];c=m['read_compact'];l=m['read_lookup']
        row=[i,j,sum(float(x['cpu_s'])+float(x.get('tier_s',0))for x in p),a,b,c,l,1+b/a,(c+l)/a,sum(io[k]['write_compact']>0 for k in range(i,j+1))]
        w.writerow(row)
        print(*[round(x,2) for x in row])
