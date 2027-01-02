# SPDX-License-Identifier: Apache-2.0
"""Verify lifecycle events and derive reference results from the binary stream."""
import csv,struct,hashlib,mmap,collections,os
from pathlib import Path
os.chdir(Path(__file__).resolve().parent)
init=819200
schema=list(csv.DictReader(open('schema.csv')))
assert len(schema)==len(set(c['name'] for c in schema))==256
assert collections.Counter(c['type']for c in schema)=={'BIGINT':106,'DECIMAL(18,2)':102,'STRING':48}
assert all((i>=208)==(c['type']=='STRING')for i,c in enumerate(schema))
record=struct.Struct('>208q'+'32s'*48)
width=record.size
assert width==3200
sizes=0
groups=[(0,32),(32,76),(76,120),(120,164),(164,208),(208,256)]
group_changes=[0]*len(groups)
labels=(b'CREATED',b'PAID',b'SHIPPED',b'DELIVERED',b'REFUND_REQUESTED',b'REFUNDED',b'CANCELED')
new=256
cfg={0:(0,0),1:(1,6),2:(9,24),3:(28,64),4:(72,119),5:(128,160),6:(1,6)}
next_states={0:[1,6],1:[2],2:[3],3:[4],4:[5],5:[],6:[]}
def keep(name,value):
    dest=Path(name)
    if dest.exists():assert dest.read_text().strip()==value,name
    dest.write_text(value+'\n')
assert Path('hotkeys.bin').read_bytes()==Path('events.bin').read_bytes()
changes=collections.Counter()
status=collections.Counter()
per_column=[0]*256
with open('input.bin','rb') as f, mmap.mmap(f.fileno(),0,access=mmap.ACCESS_READ) as buf, open('events.bin','rb') as ev,open('distribution.csv','w') as r:
    assert len(buf)==(init+408*1024)*width
    orig=hashlib.sha256(memoryview(buf)[:init*width]).hexdigest()
    keep('base.sha256',orig)
    print('base_sha',orig,flush=True)
    keep('input.sha256',hashlib.sha256(buf).hexdigest()+'  input.bin')
    # Cross-check all 32 base fields for every initial row and every event,
    # including timestamps and amounts, against the prior all-BIGINT generator.
    core=hashlib.sha256()
    for i in range(0,len(buf),width):core.update(buf[i:i+256])
    assert core.hexdigest()==Path('core.sha256').read_text().strip()
    print('base fields verified',core.hexdigest(),flush=True)
    last=list(range(init))
    state={}
    counts=collections.Counter()
    log=csv.writer(r)
    log.writerow(['batch','live','insert','payment','shipment','delivery','refund_request','refunded','cancel','min_id','max_id','ranges8192','on_initial_rows','same_as_previous_batch'])
    prev=set()
    for w in range(408):
        limit=len(last)
        last.extend([-1]*new)
        current=set()
        freq=collections.Counter()
        for z in range(1024):
            p=init+w*1024+z
            k,version=struct.unpack_from('>qq',buf,p*width)
            pk,stage=struct.unpack('>iB',ev.read(5))
            assert 0<=k<len(last) and k==pk and version==p-init+1 and k not in current
            age=w-(k-init)//new
            lo,hi=cfg[stage]
            assert lo<=age<=hi
            assert (stage==0)==(k>=limit)
            if k in state:
                assert stage in next_states[state[k]]
            elif k>=init:
                assert stage==0
            start=p*width
            after=record.unpack_from(buf,start)
            assert after[18]==after[16]*after[17] and after[21]==after[18]-after[19]+after[20]
            assert after[28]==(after[21] if stage==5 else 0)
            assert bool(after[219][0])==(1<=stage<=5)
            assert bool(after[222][0])==(2<=stage<=5)
            assert bool(after[224][0])==(stage==5)
            assert after[225][1:1+after[225][0]]==labels[stage]
            assert after[254][1:1+after[254][0]]==labels[stage]
            for j in range(32,208,11):
                v=after[j:j+11]
                assert v[9]==v[5]-v[6]+v[7]-v[8] and v[10]==(0 if v[2]==0 else int(v[9]/v[2]))
                if (j-32)%44:assert all(a>=b for a,b in zip(v[:9],after[j-11:j-2]))
            if w>=24:sizes+=sum(x[0] for x in after[208:])
            assert after[24]==stage and after[0]==k and after[1]==version
            assert after[30]//1800000==1767225600000//1800000+w
            if stage==0:
                assert after[23]==after[30] and after[31]==0
            else:
                prevpos=last[k]*width
                before=record.unpack_from(buf,prevpos)
                assert stage in next_states[before[24]] and after[31]==before[31]+1
                assert after[30]>before[30] and after[2:13]==before[2:13] and after[16:24]==before[16:24]
                assert after[208:219]==before[208:219] and after[252]!=before[252]
                if w>=24:
                    status[(before[24],stage)]+=1
                    delta=[sum(map(int.__ne__,after[i:j],before[i:j]))for i,j in groups[:-1]]
                    delta.append(sum(map(bytes.__ne__,after[208:],before[208:])))
                    changes[sum(delta)]+=1
                    for i,val in enumerate(delta):group_changes[i]+=val
            state[k]=stage
            freq[stage]+=1
            current.add(k)
            last[k]=p
            if w>=24:counts[k]+=1
        assert freq=={0:256,1:248,2:248,3:248,4:8,5:8,6:8}
        assert min(last[-new:])>=0
        log.writerow([w-23,len(last)]+[freq[i]for i in range(7)]+[min(current),max(current),len({k//8192 for k in current}),sum(k<init for k in current),len(current&prev)])
        prev=current
        if w>=24:
            block=memoryview(buf)[(init+w*1024)*width:(init+(w+1)*1024)*width]
            columns=list(record.iter_unpack(block))
            for col,vals in enumerate(zip(*columns)):per_column[col]+=len(set(vals))
            del block,columns
        if w+1 in (216,408):
            n=w-23
            full=hashlib.sha256()
            two=hashlib.sha256()
            for p in last:
                full.update(buf[p*width:(p+1)*width])
                two.update(buf[p*width:p*width+16])
            print(n,len(last),len(counts),max(counts.values()),full.hexdigest(),flush=True)
            keep('full'+str(n),full.hexdigest())
            keep('two'+str(n),two.hexdigest())
            keep('input'+str(n),hashlib.sha256(memoryview(buf)[:(init+(w+1)*1024)*width]).hexdigest())
    assert not ev.read(1)
    assert all(state[k] in (3,5,6) for k in range(init,init+(408-160)*new))

keep('expected',full.hexdigest())
with open('order-stats.csv','w') as f:
    metrics=csv.writer(f)
    metrics.writerow(['metric','value'])
    metrics.writerow(['updates',sum(status.values())])
    metrics.writerow(['mean_changed_columns',sum(k*v for k,v in changes.items())/sum(changes.values())])
    metrics.writerow(['status_changes',sum(v for (prev,now),v in status.items()if now!=prev)])
    metrics.writerow(['ndv_le_16',sum(i<=16*384 for i in per_column)])
    metrics.writerow(['ndv_ge_820',sum(i>=820*384 for i in per_column)])
    assert sum(changes.values())==sum(status.values())==294912
    metrics.writerow(['payload_bytes_per_row',208*8+sizes/393216])
    metrics.writerow(['mean_text_bytes',sizes/393216])
    for q in [10,50,90]:
        total=0
        for i,c in sorted(changes.items()):
            total+=c
            if total*100>=q*294912:
                metrics.writerow(['p'+str(q),i])
                break
    for label,val in zip(['order','buyer','seller','sku','category','strings'],group_changes):
        metrics.writerow(['changed_'+label,val/294912])
    for (before,after),cnt in sorted(status.items()): metrics.writerow([f'status_{before}_{after}',cnt])
    for changed,cnt in sorted(changes.items()): metrics.writerow([f'changed_{changed}',cnt])
with open('columns.csv','w') as f:
    csv.writer(f).writerows([['column','mean_ndv_per_batch','name','type']]+[[i,v/384,schema[i]['name'],schema[i]['type']] for i,v in enumerate(per_column)])
