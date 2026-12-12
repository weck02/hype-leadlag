# hype-leadlag

Lead-lag measurement for HYPE between Hyperliquid, Binance Futures and Lighter.

- `rust/` - collector (`hype-collector`) and analyzer (`analyze.py`)
- `collector.py`, `analyze.py` - early Python prototype (older CSV format)
- `deploy/hype-collector.service` - systemd unit (Lighter HYPE perp market_id = 24)

## Data format

`recv_ns,venue,kind,ex_ms,f1,f2,f3` with venue `hl|bn|lt` and kind `book|bbo|trade`.
Book/bbo: f1 = bids `px@sz|px@sz`, f2 = asks. Trade: f1 = px, f2 = size, f3 = aggressor side `B|S`.
Hourly files: `ticks_<unix_hours>.csv`.

## Ubuntu

```bash
sudo apt install -y build-essential git python3-venv chrony
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y && source ~/.cargo/env
git clone https://github.com/weck02/hype-leadlag /opt/hype-leadlag
cd /opt/hype-leadlag/rust && cargo build --release

sudo useradd -r -s /usr/sbin/nologin hypelag
sudo mkdir -p /var/lib/hype-leadlag && sudo chown hypelag: /var/lib/hype-leadlag
sudo cp ../deploy/hype-collector.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now hype-collector

python3 analyze.py /var/lib/hype-leadlag --step 50   # after several hours of data
```

## Notes

- Hyperliquid default `l2Book` is slow (20 levels every few seconds); the collector uses `l2Book` with `fast: true` plus `bbo`.
- Analyzer defaults to the local receive clock (`--clock recv`); keep NTP/chrony running.
