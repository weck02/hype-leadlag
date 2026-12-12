import asyncio, json, time, argparse, aiohttp, csv

class Book:
    def __init__(s): s.b={}; s.a={}
    def mid_obi(s, depth=5):
        if not s.b or not s.a: return None
        bb=sorted(s.b.items(),reverse=True)[:depth]; aa=sorted(s.a.items())[:depth]
        bp,ap=bb[0][0],aa[0][0]
        bv=sum(v for _,v in bb); av=sum(v for _,v in aa)
        return bp,ap,(bp+ap)/2,(bv-av)/(bv+av) if bv+av>0 else 0

def log(w,venue,bk):
    r=bk.mid_obi()
    if r: w.writerow([time.time_ns(),venue,*r])

async def hl(w,coin):
    bk=Book()
    async with aiohttp.ClientSession() as s, s.ws_connect("wss://api.hyperliquid.xyz/ws",heartbeat=20) as ws:
        await ws.send_json({"method":"subscribe","subscription":{"type":"l2Book","coin":coin}})
        async for m in ws:
            d=json.loads(m.data)
            if d.get("channel")!="l2Book": continue
            lv=d["data"]["levels"]
            bk.b={float(x["px"]):float(x["sz"]) for x in lv[0]}
            bk.a={float(x["px"]):float(x["sz"]) for x in lv[1]}
            log(w,"hl",bk)

async def binance(w,sym):
    bk=Book()
    url=f"wss://fstream.binance.com/ws/{sym.lower()}@depth20@100ms"
    async with aiohttp.ClientSession() as s, s.ws_connect(url,heartbeat=20) as ws:
        async for m in ws:
            d=json.loads(m.data)
            bk.b={float(p):float(q) for p,q in d["b"]}
            bk.a={float(p):float(q) for p,q in d["a"]}
            log(w,"bn",bk)

async def lighter(w,market_id):
    bk=Book()
    async with aiohttp.ClientSession() as s, s.ws_connect("wss://mainnet.zklighter.elliot.ai/stream",heartbeat=20) as ws:
        await ws.send_json({"type":"subscribe","channel":f"order_book/{market_id}"})
        async for m in ws:
            d=json.loads(m.data); ob=d.get("order_book")
            if not ob: continue
            if d.get("type","").startswith("subscribed"): bk.b.clear(); bk.a.clear()
            for side,dst in (("bids",bk.b),("asks",bk.a)):
                for x in ob.get(side,[]):
                    p,q=float(x["price"]),float(x["size"])
                    if q==0: dst.pop(p,None)
                    else: dst[p]=q
            log(w,"lt",bk)

async def main(a):
    f=open(a.out,"a",newline=""); w=csv.writer(f)
    async def forever(c):
        while True:
            try: await c()
            except Exception as e: print("reconnect",e); await asyncio.sleep(2)
    t=[forever(lambda: hl(w,a.hl_coin)), forever(lambda: binance(w,a.bn_symbol))]
    if a.lighter_market is not None: t.append(forever(lambda: lighter(w,a.lighter_market)))
    async def flusher():
        while True: await asyncio.sleep(5); f.flush()
    await asyncio.gather(*t,flusher())

if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--hl-coin",default="HYPE"); p.add_argument("--bn-symbol",default="HYPEUSDT")
    p.add_argument("--lighter-market",type=int,default=None,help="market_id from /api/v1/orderBooks")
    p.add_argument("--out",default="ticks.csv")
    asyncio.run(main(p.parse_args()))
