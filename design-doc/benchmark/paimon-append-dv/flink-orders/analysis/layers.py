# SPDX-License-Identifier: Apache-2.0
"""Compare committed files across successive B snapshots, by LSM level."""
import csv
from collections import defaultdict
from pathlib import Path
d=Path("B")
views=defaultdict(dict)
for x in csv.DictReader(open(d/"levels.csv")):
    views[x["snapshot"]][x["file"]]=(int(x["level"]),int(x["bytes"])/2**20)
r=list(csv.DictReader(open(d/"rounds.csv")))
with open(d/"layers.csv","w")as f:
    dest=csv.writer(f)
    dest.writerow(["batch","snapshot"]+[f"L{k}" for k in range(6)]+[f"retired_L{k}" for k in range(6)]+[f"new_L{k}" for k in range(6)])
    for w in range(19,428):
        a=views[r[w-1]["snapshot"]]
        b=views[r[w]["snapshot"]]
        now=[sum(v for l,v in b.values() if l==k)for k in range(6)]
        gone=[sum(v for name,(l,v) in a.items() if l==k and name not in b)for k in range(6)]
        added=[sum(v for name,(l,v) in b.items() if l==k and name not in a)for k in range(6)]
        dest.writerow([w-43,r[w]["snapshot"]]+now+gone+added)
        if w-43 in [-24,0,96,192,193,200,210,220,222,223,224,225,256,320,352,384]:
            print(w-43,'active',[round(v,1)for v in now],'retired',[round(v,1)for v in gone])
for q,end in [(1,192),(193,224),(225,256),(193,384),(1,384)]:
    seg=[x for x in csv.DictReader(open(d/'layers.csv'))if q<=int(x['batch'])<=end]
    print('retired MiB',q,end,[round(sum(float(x[f'retired_L{k}']) for x in seg),2)for k in range(6)])
