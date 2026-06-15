# candle-hlocvolumes-storage

File-based storage for footprint candles (LAST candles with volume broken down by price levels, see `mt_common::LastCandleLevel`). Uses the same yearly-block layout with O(1) access as [candle-hlocv-storage](../candle-hlocv-storage/) (the slot math is reused from there), plus a third file holding variable-length levels.

Intended for **closed** candles: the levels blob is written once, `.volumes` is append-only. (Rewriting the same candle leaves a dead blob in `.volumes` — a garbage-collection strategy will be designed separately.)

## Format

`open("/data/last/moex")` → three files:

| File | Contents |
|---|---|
| `<base>.index` | YAML index of yearly blocks — same as in candle-hlocv-storage. Loaded into memory once on `open`; all lookups are served from memory, and the file is rewritten (atomically) only when the index changes — i.e. when a new yearly block is allocated |
| `<base>.data` | Yearly blocks of fixed 48-byte records |
| `<base>.volumes` | Append-only variable-length level blobs |

### Candle record in `.data` — 48 bytes, little-endian

```
open f64 | high f64 | low f64 | close f64 | total_volume i64 | volumes_offset u64
```

`total_volume` is stored separately because it **cannot be derived from the levels**: trades with an unknown aggressor side count toward the total volume but not toward a level's buy/sell. `volumes_offset` is the blob's offset in `.volumes`; `0` = the candle has no levels (no real blob ever lives at offset 0 — the file starts with the 8-byte magic header `CHLOCVL1`). An all-zero slot = "no candle" → `None`.

Yearly block sizes (always sized for a leap year): Minute ~24.1 MiB, Hour ~412 KiB, Day 17,568 B.

### Levels blob in `.volumes`

```
count u16 | count × ( price f64 | buy_volume i64 | sell_volume i64 )
```

24 bytes per level, mapping one-to-one onto `mt_common::LastCandleLevel`; volumes are integers in lot-step units. Up to 65,535 levels per candle.

## API

Mirrors candle-hlocv-storage: async, `tokio::sync::Mutex`, three typed methods per timeframe (minute / hour / day; no month — footprint-level aggregation is out of scope for this crate).

```rust
use candle_hlocvolumes_storage::{CandleHLOCVolumesWriter, CandleModel, CandleLevel};

let writer = CandleHLOCVolumesWriter::open("/data/last/moex").await?;

writer.write_minute_candle("SBER", 2026, key, CandleModel {
    open, high, low, close,
    volume: 1500,                       // total, including unknown-side
    levels: vec![CandleLevel { price: 309.41, buy_volume: 900, sell_volume: 400 }],
}).await?;

// reads always return the candle together with its levels
let candle: Option<CandleModel> =
    writer.read_minute_candle("SBER", 2026, key).await?;
let history: Vec<(IntervalKey<MinuteKey>, CandleModel)> =
    writer.read_minute_candles("SBER", from, to).await?;
```

Write order: the levels blob is appended to `.volumes` **before** the 48-byte record is written to `.data` — a crash between the two steps leaves an orphaned blob (garbage), but never a record pointing to nowhere.

## Crash guarantees

Same as candle-hlocv-storage: atomic YAML index (tmp → fsync → rename), data is grown and fsynced before the index is saved, orphaned block tails are reused. Additionally, the `.volumes` magic header is validated on open — a foreign file is rejected with `InvalidData`.

## Tests

```bash
cargo test
```
