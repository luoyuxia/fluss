# SPDX-License-Identifier: Apache-2.0
"""Independent oracle on the encoded source stream, before handing rows to either writer."""
from pathlib import Path
import csv,struct,hashlib,mmap,collections
schema=list(csv.DictReader(open('schema.csv')))
assert len(schema)==len(set(c['name'] for c in schema))==256
assert collections.Counter(c['type']for c in schema)=={'BIGINT':106,'DECIMAL(18,2)':102,'STRING':48}
assert all((i>=208)==(c['type']=='STRING')for i,c in enumerate(schema))
n=819200
record=struct.Struct('>208q'+'32s'*48)
width=record.size
assert width==3200
def keep(name,value):
    dest=Path(name)
    if dest.is_file():assert dest.read_text().strip()==value,name
    dest.write_text(value+'\n')
def delta(a,b):
    return sum(map(int.__ne__,a,b))
counts=collections.Counter()
status=collections.Counter()
groups=[(0,32),(32,76),(76,120),(120,164),(164,208),(208,256)]
changed=[0]*len(groups)
ndv=[0]*256
size=0
with open('input.bin','rb')as source, mmap.mmap(source.fileno(),0,access=mmap.ACCESS_READ)as buf,open('distribution.csv','w')as stream:
    assert len(buf)==(n+408*1024)*width
    keep('base.sha256',hashlib.sha256(memoryview(buf)[:n*width]).hexdigest())
    latest=list(range(n))
    seen=collections.Counter()
    writer=csv.writer(stream)
    writer.writerow(['batch','keys','hot','ranges8192','cumulative_distinct','most'])
    for w in range(408):
        touched=set()
        batch=[]
        for p in range(n+w*1024,n+(w+1)*1024):
            row=record.unpack_from(buf,p*width)
            key,ver=row[:2]
            assert 0<=key<n and key not in touched and ver==p-n+1
            touched.add(key)
            before=record.unpack_from(buf,latest[key]*width)
            assert row[0]==before[0] and row[2:13]==before[2:13] and row[16:24]==before[16:24]
            assert row[30]>before[30] and row[31]==before[31]+1 and 0<=row[24]-before[24]<=1
            assert row[18]==row[16]*row[17] and row[21]==row[18]-row[19]+row[20]
            assert row[28]==(row[21] if row[24]==5 else 0)
            assert row[208:219]==before[208:219] and row[252]!=before[252]
            assert bool(row[219][0])==(row[24]>=1) and bool(row[222][0])==(row[24]>=3)
            assert bool(row[224][0])==(row[24]==5)
            for k in range(32,208,11):
                v=row[k:k+11]
                assert v[9]==v[5]-v[6]+v[7]-v[8] and v[10]==(0 if v[2]==0 else int(v[9]/v[2]))
                if (k-32)%44:assert all(a>=b for a,b in zip(v[:9],row[k-11:k-2]))
            latest[key]=p
            if w>=24:
                batch.append(row)
                size+=sum(s[0] for s in row[208:])
                status[before[24],row[24]]+=1
                changes=[delta(row[i:j],before[i:j])for i,j in groups[:-1]]
                changes.append(sum(map(bytes.__ne__,row[208:],before[208:])))
                counts[sum(changes)]+=1
                for i,v in enumerate(changes):changed[i]+=v
        if w>=24:
            seen.update(touched)
            for i,values in enumerate(zip(*batch)):ndv[i]+=len(set(values))
        writer.writerow([w-23,len(touched),0,len({k//8192 for k in touched}),len(seen),max(seen.values()) if w in (215,407)else None])
        if w in (215,407):
            suffix=str(w-23)
            full=hashlib.sha256()
            two=hashlib.sha256()
            for p in latest:
                full.update(buf[p*width:(p+1)*width])
                two.update(buf[p*width:p*width+16])
            digest=hashlib.sha256(memoryview(buf)[:width*(n+(w+1)*1024)]).hexdigest()
            keep('input'+suffix,digest)
            keep('full'+suffix,full.hexdigest())
            keep('two'+suffix,two.hexdigest())
            print(w-23,len(seen),digest,full.hexdigest(),flush=True)
keep('input.sha256',digest+'  input.bin')
keep('expected',full.hexdigest())
assert sum(counts.values())==393216
def percentile(q):
    total=0
    for n,c in sorted(counts.items()):
        total+=c
        if total>=q*393216:return n
with open('order-stats.csv','w')as dest:
    out=csv.writer(dest)
    out.writerow(['metric','value'])
    stats=dict(rows=393216,mean_changed_columns=sum(changed)/393216,status_changes=sum(v for (i,j),v in status.items()if i!=j),
               ndv_le_16=sum(v<=16*384 for v in ndv),ndv_ge_820=sum(v>=820*384 for v in ndv),
               payload_bytes_per_row=208*8+size/393216,mean_text_bytes=size/393216,
               p10=percentile(.1),p50=percentile(.5),p90=percentile(.9))
    print(stats)
    out.writerows(stats.items())
    out.writerows([['changed_'+g,v/393216] for g,v in zip(['order','buyer','seller','sku','category','strings'],changed)])
    out.writerows([['changed_'+str(k),v] for k,v in sorted(counts.items())])
    out.writerows([['status_%d_%d'%k,v]for k,v in sorted(status.items())])
with open('columns.csv','w')as dest:
    csv.writer(dest).writerows([['column','mean_ndv_per_batch','name','type']]+[[i,v/384,schema[i]['name'],schema[i]['type']]for i,v in enumerate(ndv)])
