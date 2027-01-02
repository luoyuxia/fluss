# SPDX-License-Identifier: Apache-2.0
"""Validate write/scan results, measure file turnover and summarize native-path counters."""
import os,csv,re,sys,statistics
from pathlib import Path
from collections import Counter,defaultdict

base=Path(__file__).resolve().parent
os.chdir(base)
def rows(f):
    with open(f) as inp:
        return list(csv.DictReader(inp))
def save(f,data):
    with open(f,'w',newline='') as out:
        w=csv.DictWriter(out,fieldnames=list(data[0]))
        w.writeheader()
        w.writerows(data)
def expected(w):
    return min(20,w+1)*40960 + (max(0,w-19)*256 if Path("events.bin").is_file() else 0)
def verify(tag):
    d=Path(tag)
    assert tag in ('B','C')
    java = Path('writer.txt').read_text().strip() == 'java'
    c=tag!='B'
    assert (d/'SCANNED').is_file() and (d/'VERIFIED').is_file()
    log=(d/'log').read_text().splitlines()
    assert 'INPUT '+Path('input.sha256').read_text().split()[0] in log
    assert 'RESULT '+Path('full384').read_text().strip() in log
    assert 'CHECK rows='+str(expected(427)) in log and 'DONE' in log
    times=rows(d/'rounds.csv')
    assert [int(x['window']) for x in times]==list(range(428))
    assert [int(x['events']) for x in times]==[40960]*20+[1024]*408
    assert all(int(a['snapshot'])<int(b['snapshot']) for a,b in zip(times,times[1:]))
    levels=defaultdict(dict)
    kind={}
    for x in rows(d/'levels.csv'):
        snap=int(x['snapshot'])
        assert x['bucket']=='0' and x['file'] not in levels[snap]
        kind[snap]=x['kind']
        levels[snap][x['file']]=(int(x['level']),int(x['bytes']),int(x['rows']))
    def view(w):
        return levels[int(times[w]['snapshot'])] if w>=0 else {}
    orig=view(19)
    assert sum(f[2] for f in orig.values())==819200
    scan=[]
    for count in [192,384]:
        w=count+43
        snap=int(times[w]['snapshot'])
        dv=rows(d/('dvs%d.csv'%count))
        assert {x['file']:(int(x['level']),int(x['bytes']),int(x['rows'])) for x in dv}==view(w)
        assert all(0<=int(x['deleted'])<=int(x['rows']) for x in dv)
        dead=sum(int(x['deleted']) for x in dv)
        physical=sum(int(x['rows']) for x in dv)
        assert physical-dead==expected(w)
        if count==384:
            assert {x['file']:(int(x['level']),int(x['bytes']),int(x['rows'])) for x in rows(d/'active.csv')}==view(w)
            total=sum(f[1] for f in view(w).values())
            assert 'ACTIVE files=%d bytes=%d rows=%d deleted=%d'%(len(dv),total,physical,dead) in log
        for projection in ['full','two']:
            ref=projection+str(count)
            data=rows(d/(ref+'.csv'))
            assert [int(x['pass']) for x in data]==list(range(-2,5))
            for x in data:
                assert int(x['rows'])==expected(w) and int(x['snapshot'])==snap
                assert x['sha256']==Path(ref).read_text().strip()
                assert int(x['bytes'])==sum(int(x[k]) for k in ('parquet_bytes','index_bytes','other_bytes'))
            secs=[float(x['wall_s']) for x in data[2:]]
            scan.append(dict(tag=tag,batch=count,snapshot=snap,projection=projection,live=expected(w),physical=physical,
                dead=dead,dead_pct=100*dead/physical,files=len(dv),under8=sum(int(x['bytes'])<8*2**20 for x in dv),
                original_files=len(orig),surviving_originals=len(set(orig)&set(view(w))),
                seconds=statistics.median(secs),best=min(secs),worst=max(secs),
                cpu=statistics.median(float(x['cpu_s']) for x in data[2:]),
                mib=statistics.median(int(x['bytes']) for x in data[2:])/2**20))
    save(d/'scans.csv',scan)
    picks={}
    meters=defaultdict(Counter)
    if c:
        for name in ('meters.csv','tier/meters.csv'):
            for x in rows(d/name):
                meters[int(x['window'])][x['metric']]+=int(x['value'])
        for line in (d/'tier/log').read_text().splitlines():
            if line.startswith('PICK,'):
                _,w,ratio,k,num,size,largest,n,removed=line.split(',')
                w=int(w)
                assert ratio=='20' and w not in picks and k in ('small','reclaim','mixed')
                picks[w]=(k,int(num),int(size),int(largest),int(n),int(removed))
    else:
        native=rows(d/'native.csv')
        assert [int(x['window']) for x in native]==list(range(428))
        for m in native:
            w=int(m['window'])
            for k in ['addElement','writeBundle','java_rows','compaction_flush','nonempty_native_flush']:
                meters[w][k]+=int(m[k])
            assert (java or not meters[w]['java_rows']) and not meters[w]['writeBundle']
        for x in rows(d/'readers.csv'):
            w=int(x['window'])
            if 44<=w<428:
                assert x['kind']=='java_reader',x
                assert (x['stage'],x['cols']) in [('merge','258'),('lookup','3')],x
                meters[w][x['stage']]+=int(x['count'])
        for a in [44,236]:
            totals=sum([meters[w] for w in range(a,a+192)],Counter())
            print(tag,a,dict(totals))
            assert totals['merge'] and totals['lookup']
            if java:
                assert totals['java_rows'] and not totals['nonempty_native_flush']
            else:
                assert totals['nonempty_native_flush'] and totals['compaction_flush']
    io=defaultdict(Counter)
    appended=defaultdict(dict)
    compacted=defaultdict(dict)
    for x in rows(d/('tier/io.csv' if c else 'io.csv')):
        if x['file'].endswith('.parquet'):
            w=int(x['window'])
            io[w][x['direction']+'_'+x['operation']]+=int(x['bytes'])
            if x['direction']=='write':
                assert x['operation'] in ('append','compact')
                dst=appended if x['operation']=='append' else compacted
                dst[w][Path(x['file']).name]=int(x['bytes'])
    detail=[]
    dead=0
    drain=False
    for w,x in enumerate(times):
        n=int(x['events'])
        m=meters[w]
        q=io[w]
        now=view(w)
        before=view(w-1)
        live=expected(w)
        physical=sum(a[2] for a in now.values())
        old=dead
        dead=physical-live
        updates=0 if w<20 else n-(live-expected(w-1))
        removed=old+updates-dead
        assert dead>=0 and removed>=0 and q['write_append']>0
        pct=(old+updates)/(live+old+updates)
        k,num,size,largest,nrows,dropped=picks.get(w,('',0,0,0,0,0))
        trigger=False
        if c:
            assert kind[w+1] in ('APPEND','OVERWRITE') and int(x['snapshot'])==w+1 and x['new_snapshots']=='1'
            assert x['versions']=='0' and x['log_end_offset']==x['min_retain_offset'] and x['kv_snapshot_id']=='-1'
            assert m['wireRows']==m['arrowRows']==n
            assert m['directRows']==(0 if java else n)
            assert m['appendedRows']==(n if java else 0) and m['build']==m['processKvRecords']==0
            assert m['compactDirect']==m['nativeReader']==0
            assert m['compactRows']==nrows-dropped and bool(q['write_compact'])==bool(k),(w,m,nrows,dropped)
            assert bool(m['javaReader'])==bool(k) and bool(m['compactFlush'])==(bool(k) and not java),(w,m,k)
            assert removed==dropped
            start={f:t[1] for f,t in before.items()}
            start.update(appended[w])
            got=[z for f,z in start.items() if f not in now]
            assert len(got)==num and sum(got)==size and max([0]+got)==largest and size<=64*2**20
            assert all(now[f][1]==z for f,z in compacted[w].items())
            assert len(now)==len(start)-num+len(compacted[w])
            if k=='small':assert largest<int(.7*16*2**20)
            trigger=pct>=.20 or (drain and pct>.15)
            if trigger:assert k and removed>0
            drain=trigger and dead>.15*physical
        else:
            assert kind[int(x['snapshot'])]=='COMPACT'
        p=float(x['cpu_s'])
        t=float(x.get('tier_s',0))
        def fs(v,lo):
            return {(f,a[0]) for f,a in v.items() if a[0]>=lo}
        detail.append(dict(tag=tag,window=w,batch=w-43,events=n,snapshot=x['snapshot'],cpu=p+t,parent=p,tier=t,
            rewrite_cpu=m['rewriteFiles']/1e9,wall=float(x['wall_s']),ready_ms=float(x.get('ready_ms',0)),
            append=q['write_append']/2**20,rewrite=q['write_compact']/2**20,
            merge_read=q['read_compact']/2**20,lookup=q['read_lookup']/2**20,
            live=live,dead=dead,pre_pct=pct*100,dead_pct=100*dead/physical,removed=removed,files=len(now),
            under8=sum(t[1]<8*2**20 for t in now.values()),bytes=sum(t[1] for t in now.values()),
            orig=len(set(orig)&set(now)),L2plus=int(fs(now,2)!=fs(before,2)),
            L1gone=sum(a[1] for f,a in before.items() if a[0]==1 and f not in now)/2**20,
            trigger=k,drain=int(trigger),selected=num,selected_rows=nrows,input_mib=size/2**20))
    save(d/'batches.csv',detail)
    out=[]
    for start,end in [(1,192),(193,384),(1,384)]+[(i,i+63) for i in range(1,385,64)]:
        part=detail[43+start:44+end]
        def total(k):return sum(x[k] for x in part)
        sm={k:total(k) for k in ['events','cpu','parent','tier','rewrite_cpu','wall','append','rewrite','merge_read','lookup','removed','L1gone','L2plus']}
        a=total('append')
        out.append(dict(tag=tag,first=start,last=end,**sm,wa=1+total('rewrite')/a,
             ra=(total('merge_read')+total('lookup'))/a,rewrites=sum(x['rewrite']>0 for x in part),
             small=sum(x['trigger']=='small' and not x['drain'] for x in part),reclaim=total('drain'),
             large_below_trigger=sum(x['trigger'] in ('mixed','reclaim') and not x['drain'] for x in part),
             files=part[-1]['files'],peak_files=max(x['files'] for x in part),peak_small=max(x['under8'] for x in part),
             ratio=part[-1]['dead_pct'],max_pre=max(x['pre_pct'] for x in part),late=sum(x['ready_ms']>1000 for x in part) if c else ''))
    save(d/'summary.csv',out)
    for x in out[:3]:
        print(tag,*[round(x[k],3) for k in ('first','last','cpu','wa','ra','rewrites','reclaim','ratio')])
    if c:print('bucket drain',[x['batch'] for x in detail if x['drain']])
    return out,scan
if __name__=='__main__':
    tags=sys.argv[1:] or ['B','C']
    v={t:verify(t) for t in tags}
    if set(v)>={'B','C'}:
        results=[]
        for b,c in zip(v['B'][0],v['C'][0]):
            results.append(dict(first=b['first'],last=b['last'],B=b['cpu'],C=c['cpu'],saving=100*(1-c['cpu']/b['cpu'])))
        save('cpu.csv',results)
        for b,c in zip(v['B'][1],v['C'][1]):
            assert b['live']==c['live'] and b['batch']==c['batch']
        print(results[:3])
