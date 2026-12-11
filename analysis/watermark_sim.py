import sys, numpy as np, pandas as pd
from datetime import datetime
sys.path.insert(0,'data')  # run from the repo root so data/generate_taxi_streams.py imports
import generate_taxi_streams as G
DELTA=180.0  # 3 s trigger x speed 60

def make(seed,n=3000):
    rng=np.random.default_rng(seed)
    df=G.generate_synthetic(int(n*1.5),260,1.0,datetime(2026,1,10,18,0),1.0,rng)
    t0=pd.Timestamp(df.tpep_pickup_datetime.min())
    df=df[(pd.to_datetime(df.tpep_dropoff_datetime)-t0).dt.total_seconds()<3600].reset_index(drop=True)
    df=df.iloc[:n] if len(df)>n else df
    pu=(pd.to_datetime(df.tpep_pickup_datetime)-t0).dt.total_seconds().to_numpy()
    do=(pd.to_datetime(df.tpep_dropoff_datetime)-t0).dt.total_seconds().to_numpy()
    return pu,do

def delays(do,seed,cond,disjoint=False):
    n=len(do); rng=np.random.default_rng(seed+1)
    L=cond in('L','LB'); B=cond in('B','LB')
    burst=G.burst_delay_offsets(do,0.3,300,np.random.default_rng(seed+2000)) if B else None
    if disjoint and L and B:
        bh=burst>0; p=min(1.0,0.5/max(1e-9,1-bh.mean()))
        d=np.zeros(n); hit=(rng.random(n)<p)&~bh
        d[hit]=rng.exponential(600,int(hit.sum())); return d+burst
    d=np.zeros(n)
    if L:
        hit=rng.random(n)<0.5; d[hit]+=rng.exponential(600,int(hit.sum()))
    if B: d=d+burst
    return d

def loss(pu,do,d,wm,policy):
    A=do+d
    bp=np.ceil(pu/DELTA).astype(int)            # pickups arrive at event time
    bf=np.ceil(np.maximum(A,1e-9)/DELTA).astype(int)
    K=max(bp.max(),bf.max())+3
    mp=np.full(K+1,-1e18); mf=np.full(K+1,-1e18)
    np.maximum.at(mp,bp,pu); np.maximum.at(mf,bf,do)
    mp=np.maximum.accumulate(mp); mf=np.maximum.accumulate(mf)
    wp=mp-wm; wf=mf-wm
    g=np.minimum(wp,wf) if policy=='min' else np.maximum(wp,wf)
    g=np.where((mp<-1e17)|(mf<-1e17),-1e18,g) if policy=='min' else g
    prev=np.concatenate([[-1e18],g[:-1]])
    dropped=do<prev[bf]
    return dropped.mean()

if __name__=='__main__':
    S=range(1,201)
    for policy in('min','max'):
        print('policy',policy)
        for wmm in(5,8,10,14,20):
            wm=wmm*60; r={k:[] for k in('L','B','LB','D')}
            for s in S:
                pu,do=make(s)
                for k,c,dj in(('L','L',False),('B','B',False),('LB','LB',False),('D','LB',True)):
                    r[k].append(loss(pu,do,delays(do,s,c,dj),wm,policy))
            m={k:np.mean(v)*100 for k,v in r.items()}
            inter=np.array(r['LB'])-np.array(r['L'])-np.array(r['B'])
            dint=np.array(r['D'])-np.array(r['L'])-np.array(r['B'])
            print(f"wm {wmm:2d}: L {m['L']:.1f} B {m['B']:.1f} LB {m['LB']:.1f} | normal int {inter.mean()*100:+.1f} | disjoint {m['D']:.1f} int {dint.mean()*100:+.1f} (se {dint.std()/len(dint)**.5*100:.1f})")
