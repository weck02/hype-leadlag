import pandas as pd, numpy as np, argparse

def load(path):
    df=pd.read_csv(path,names=["ts","venue","bid","ask","mid","obi"])
    df["t"]=pd.to_datetime(df.ts,unit="ns")
    return df

def grid(df,venue,step_ms):
    x=df[df.venue==venue].set_index("t")[["mid","obi"]]
    x=x[~x.index.duplicated()]
    return x.resample(f"{step_ms}ms").last().ffill()

def lead_lag(a,b,step_ms=50,max_lag_ms=3000):
    """corr(ret_a[t], ret_b[t+k*step]); k>0 peak => a leads b"""
    ra=np.log(a.mid).diff(); rb=np.log(b.mid).diff()
    idx=ra.index.intersection(rb.index); ra,rb=ra[idx],rb[idx]
    K=max_lag_ms//step_ms; out={}
    for k in range(-K,K+1):
        out[k*step_ms]=ra.corr(rb.shift(-k))
    return pd.Series(out)

def report(df,lead,follow,step_ms=50):
    a,b=grid(df,lead,step_ms),grid(df,follow,step_ms)
    ll=lead_lag(a,b,step_ms)
    pk=ll.abs().idxmax()
    print(f"{lead}->{follow}: peak lag {pk} ms, corr {ll[pk]:.3f}, lag0 {ll[0]:.3f}")
    j=a.join(b,lsuffix="_a",rsuffix="_b",how="inner")
    h=int(500/step_ms)
    fwd=np.log(j.mid_b).shift(-h)-np.log(j.mid_b)
    d=pd.concat([j.obi_a,fwd],axis=1).dropna()
    print(f"  OBI_{lead} vs {follow} fwd 500ms ret: corr {d.iloc[:,0].corr(d.iloc[:,1]):.3f}, n={len(d)}")
    return ll

if __name__=="__main__":
    p=argparse.ArgumentParser(); p.add_argument("csv"); p.add_argument("--step",type=int,default=50)
    a=p.parse_args(); df=load(a.csv); vs=set(df.venue)
    for l,f in [("hl","bn"),("bn","hl"),("hl","lt"),("bn","lt")]:
        if {l,f}<=vs: report(df,l,f,a.step)
