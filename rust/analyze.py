import pandas as pd, numpy as np, argparse, glob, os

def parse_side(s, depth):
    lv = [x.split("@") for x in s.split("|")[:depth] if x]
    return [(float(p), float(q)) for p, q in lv]

def load(path, depth=5, clock="recv"):
    files = sorted(glob.glob(os.path.join(path, "ticks_*.csv"))) if os.path.isdir(path) else [path]
    df = pd.concat([pd.read_csv(f, header=None, dtype=str, names=["recv_ns","venue","kind","ex_ms","f1","f2","f3"],
                                keep_default_na=False, on_bad_lines="skip") for f in files], ignore_index=True)
    ts = df.recv_ns.astype("int64") if clock == "recv" else df.ex_ms.astype("int64") * 1_000_000
    df["t"] = pd.to_datetime(ts, unit="ns")
    bk = df[df.kind.isin(["book","bbo"])].copy()
    rows = []
    for b, a in zip(bk.f1, bk.f2):
        B, A = parse_side(b, depth), parse_side(a, depth)
        if not B or not A: rows.append((np.nan,)*4); continue
        bv, av = sum(q for _, q in B), sum(q for _, q in A)
        mid = (B[0][0] + A[0][0]) / 2
        micro = (B[0][0]*A[0][1] + A[0][0]*B[0][1]) / (B[0][1] + A[0][1])
        rows.append((mid, (bv-av)/(bv+av) if bv+av > 0 else 0.0, micro, A[0][0]-B[0][0]))
    bk[["mid","obi","micro","spread"]] = rows
    bk = bk.dropna(subset=["mid"])
    tr = df[df.kind == "trade"].copy()
    sz = tr.f2.astype(float)
    tr["signed"] = np.where(tr.f3 == "B", sz, -sz)
    return bk, tr

def grid(bk, tr, venue, step_ms):
    x = bk[bk.venue == venue].set_index("t")[["mid","obi","micro"]]
    x = x[~x.index.duplicated(keep="last")].resample(f"{step_ms}ms").last().ffill()
    t = tr[tr.venue == venue].set_index("t")["signed"].resample(f"{step_ms}ms").sum()
    x["flow"] = t.reindex(x.index).fillna(0.0)
    return x

def xcorr(sig, ret, step_ms, max_lag_ms):
    """corr(sig[t], ret[t+k]); peak at k>0 => sig leads ret"""
    idx = sig.index.intersection(ret.index); s, r = sig[idx], ret[idx]
    K = max_lag_ms // step_ms
    return pd.Series({k*step_ms: s.corr(r.shift(-k)) for k in range(-K, K+1)})

def report(bk, tr, lead, follow, step_ms=50, max_lag_ms=3000):
    a, b = grid(bk, tr, lead, step_ms), grid(bk, tr, follow, step_ms)
    ra, rb = np.log(a.mid).diff(), np.log(b.mid).diff()
    ll = xcorr(ra, rb, step_ms, max_lag_ms)
    pk = ll.abs().idxmax()
    print(f"{lead}->{follow} returns: peak lag {pk} ms, corr {ll[pk]:.3f}, lag0 {ll[0]:.3f}")
    j = a.join(b, lsuffix="_a", rsuffix="_b", how="inner")
    for h_ms in (100, 500, 2000):
        h = max(1, h_ms // step_ms)
        fwd = np.log(j.mid_b).shift(-h) - np.log(j.mid_b)
        out = []
        for name in ("obi_a", "flow_a"):
            d = pd.concat([j[name], fwd], axis=1).dropna()
            out.append(f"{name} {d.iloc[:,0].corr(d.iloc[:,1]):.3f}")
        mp = (np.log(j.micro_a) - np.log(j.mid_b)); d = pd.concat([mp, fwd], axis=1).dropna()
        out.append(f"micro_a-mid_b {d.iloc[:,0].corr(d.iloc[:,1]):.3f}")
        print(f"  fwd {h_ms}ms on {follow}: " + ", ".join(out))
    return ll

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("path", help="ticks_*.csv directory or single file")
    p.add_argument("--step", type=int, default=50)
    p.add_argument("--depth", type=int, default=5)
    p.add_argument("--clock", choices=["recv", "ex"], default="recv")
    a = p.parse_args()
    bk, tr = load(a.path, a.depth, a.clock); vs = set(bk.venue)
    print(f"books={len(bk)} trades={len(tr)} venues={sorted(vs)}")
    for l, f in [("hl","bn"),("bn","hl"),("hl","lt"),("bn","lt")]:
        if {l, f} <= vs: report(bk, tr, l, f, a.step)
