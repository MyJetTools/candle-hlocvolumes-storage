use std::io::SeekFrom;
use std::path::{Path, PathBuf};

use candle_hlocv_storage::{day, hour, minute};
use rust_extensions::date_time::{DayKey, HourKey, IntervalKey, MinuteKey};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::Mutex;

use crate::candle_model::{
    decode_levels_body, encode_levels_blob, CandleLevel, CandleModel, CandleRecord,
    CANDLE_RECORD_SIZE, LEVEL_SIZE,
};
use crate::index::{CandleType, FileIndex, IndexEntry};

/// `.volumes` starts with this header so a real levels blob never sits at
/// offset 0 — `volumes_offset == 0` in a record always means "no levels".
const VOLUMES_MAGIC: [u8; 8] = *b"CHLOCVL1";

/// File-backed footprint-candle storage: `<base>.index` (YAML) + `<base>.data`
/// (binary year blocks of fixed 48-byte records: HLOC + total volume + blob
/// offset) + `<base>.volumes` (append-only levels blobs: u16 count + count ×
/// 24-byte levels). Pure writer/reader — intended for closed candles; an
/// all-zero slot reads back as `None`. Levels mirror
/// `mt_common::LastCandleLevel` with volumes in integer lot-step units.
pub struct CandleHLOCVolumesWriter {
    inner: Mutex<Inner>,
}

struct Inner {
    index: FileIndex,
    data: tokio::fs::File,
    volumes: tokio::fs::File,
    index_path: PathBuf,
}

impl CandleHLOCVolumesWriter {
    /// `base_path` is the file name without extension — `.index`, `.data` and
    /// `.volumes` are appended by the component.
    pub async fn open(base_path: impl AsRef<Path>) -> Result<Self, std::io::Error> {
        let base_path = base_path.as_ref();
        let index_path = append_extension(base_path, ".index");
        let data_path = append_extension(base_path, ".data");
        let volumes_path = append_extension(base_path, ".volumes");

        let index = FileIndex::load(&index_path).await?;
        let data = tokio::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(&data_path)
            .await?;

        let mut volumes = tokio::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(&volumes_path)
            .await?;

        if volumes.metadata().await?.len() == 0 {
            volumes.write_all(&VOLUMES_MAGIC).await?;
            volumes.sync_all().await?;
        } else {
            let mut magic = [0u8; 8];
            volumes.seek(SeekFrom::Start(0)).await?;
            volumes.read_exact(&mut magic).await?;
            if magic != VOLUMES_MAGIC {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("{} is not a volumes file", volumes_path.display()),
                ));
            }
        }

        Ok(Self {
            inner: Mutex::new(Inner {
                index,
                data,
                volumes,
                index_path,
            }),
        })
    }

    /// Returns the list of all instruments that have at least one block in the index.
    pub async fn get_all_instruments(&self) -> Vec<String> {
        let inner = self.inner.lock().await;
        inner.index.get_all_instruments()
    }

    // --- Minute ---

    pub async fn write_minute_candle(
        &self,
        instrument_id: &str,
        year: u16,
        interval_key: IntervalKey<MinuteKey>,
        candle: CandleModel,
    ) -> Result<(), std::io::Error> {
        debug_assert_eq!(year, minute::year_of(interval_key));
        self.write_candle(
            instrument_id,
            CandleType::Minute,
            year,
            minute::slot_of(interval_key),
            candle,
        )
        .await
    }

    pub async fn read_minute_candle(
        &self,
        instrument_id: &str,
        year: u16,
        interval_key: IntervalKey<MinuteKey>,
    ) -> Result<Option<CandleModel>, std::io::Error> {
        debug_assert_eq!(year, minute::year_of(interval_key));
        self.read_candle(
            instrument_id,
            CandleType::Minute,
            year,
            minute::slot_of(interval_key),
        )
        .await
    }

    pub async fn read_minute_candles(
        &self,
        instrument_id: &str,
        from: IntervalKey<MinuteKey>,
        to: IntervalKey<MinuteKey>,
    ) -> Result<Vec<(IntervalKey<MinuteKey>, CandleModel)>, std::io::Error> {
        let mut result = Vec::new();
        for year in minute::year_of(from)..=minute::year_of(to) {
            let slot_from = if year == minute::year_of(from) {
                minute::slot_of(from)
            } else {
                0
            };
            let slot_to = if year == minute::year_of(to) {
                minute::slot_of(to)
            } else {
                minute::last_slot_of_year(year)
            };
            if slot_from > slot_to {
                continue;
            }
            for (slot, candle) in self
                .read_slots(instrument_id, CandleType::Minute, year, slot_from, slot_to)
                .await?
            {
                result.push((minute::key_from_slot(year, slot), candle));
            }
        }
        Ok(result)
    }

    // --- Hour ---

    pub async fn write_hour_candle(
        &self,
        instrument_id: &str,
        year: u16,
        interval_key: IntervalKey<HourKey>,
        candle: CandleModel,
    ) -> Result<(), std::io::Error> {
        debug_assert_eq!(year, hour::year_of(interval_key));
        self.write_candle(
            instrument_id,
            CandleType::Hour,
            year,
            hour::slot_of(interval_key),
            candle,
        )
        .await
    }

    pub async fn read_hour_candle(
        &self,
        instrument_id: &str,
        year: u16,
        interval_key: IntervalKey<HourKey>,
    ) -> Result<Option<CandleModel>, std::io::Error> {
        debug_assert_eq!(year, hour::year_of(interval_key));
        self.read_candle(
            instrument_id,
            CandleType::Hour,
            year,
            hour::slot_of(interval_key),
        )
        .await
    }

    pub async fn read_hour_candles(
        &self,
        instrument_id: &str,
        from: IntervalKey<HourKey>,
        to: IntervalKey<HourKey>,
    ) -> Result<Vec<(IntervalKey<HourKey>, CandleModel)>, std::io::Error> {
        let mut result = Vec::new();
        for year in hour::year_of(from)..=hour::year_of(to) {
            let slot_from = if year == hour::year_of(from) {
                hour::slot_of(from)
            } else {
                0
            };
            let slot_to = if year == hour::year_of(to) {
                hour::slot_of(to)
            } else {
                hour::last_slot_of_year(year)
            };
            if slot_from > slot_to {
                continue;
            }
            for (slot, candle) in self
                .read_slots(instrument_id, CandleType::Hour, year, slot_from, slot_to)
                .await?
            {
                result.push((hour::key_from_slot(year, slot), candle));
            }
        }
        Ok(result)
    }

    // --- Day ---

    pub async fn write_day_candle(
        &self,
        instrument_id: &str,
        year: u16,
        interval_key: IntervalKey<DayKey>,
        candle: CandleModel,
    ) -> Result<(), std::io::Error> {
        debug_assert_eq!(year, day::year_of(interval_key));
        self.write_candle(
            instrument_id,
            CandleType::Day,
            year,
            day::slot_of(interval_key),
            candle,
        )
        .await
    }

    pub async fn read_day_candle(
        &self,
        instrument_id: &str,
        year: u16,
        interval_key: IntervalKey<DayKey>,
    ) -> Result<Option<CandleModel>, std::io::Error> {
        debug_assert_eq!(year, day::year_of(interval_key));
        self.read_candle(
            instrument_id,
            CandleType::Day,
            year,
            day::slot_of(interval_key),
        )
        .await
    }

    pub async fn read_day_candles(
        &self,
        instrument_id: &str,
        from: IntervalKey<DayKey>,
        to: IntervalKey<DayKey>,
    ) -> Result<Vec<(IntervalKey<DayKey>, CandleModel)>, std::io::Error> {
        let mut result = Vec::new();
        for year in day::year_of(from)..=day::year_of(to) {
            let slot_from = if year == day::year_of(from) {
                day::slot_of(from)
            } else {
                0
            };
            let slot_to = if year == day::year_of(to) {
                day::slot_of(to)
            } else {
                day::last_slot_of_year(year)
            };
            if slot_from > slot_to {
                continue;
            }
            for (slot, candle) in self
                .read_slots(instrument_id, CandleType::Day, year, slot_from, slot_to)
                .await?
            {
                result.push((day::key_from_slot(year, slot), candle));
            }
        }
        Ok(result)
    }

    // --- Shared I/O ---

    async fn write_candle(
        &self,
        instrument_id: &str,
        candle_type: CandleType,
        year: u16,
        slot: u32,
        candle: CandleModel,
    ) -> Result<(), std::io::Error> {
        let mut inner = self.inner.lock().await;

        let block_offset = match inner.index.get(instrument_id, candle_type, year) {
            Some(offset) => offset,
            None => inner.allocate_block(instrument_id, candle_type, year).await?,
        };

        // Blob goes first: a crash in between leaves only an orphaned blob
        // (garbage to compact later), never a record pointing at nothing.
        let volumes_offset = if candle.levels.is_empty() {
            0
        } else {
            inner.append_levels(&candle.levels).await?
        };

        let record = CandleRecord {
            open: candle.open,
            high: candle.high,
            low: candle.low,
            close: candle.close,
            volume: candle.volume,
            volumes_offset,
        };

        let offset = block_offset + slot as u64 * CANDLE_RECORD_SIZE as u64;
        inner.data.seek(SeekFrom::Start(offset)).await?;
        inner.data.write_all(&record.to_bytes()).await
    }

    async fn read_candle(
        &self,
        instrument_id: &str,
        candle_type: CandleType,
        year: u16,
        slot: u32,
    ) -> Result<Option<CandleModel>, std::io::Error> {
        let mut inner = self.inner.lock().await;

        let Some(block_offset) = inner.index.get(instrument_id, candle_type, year) else {
            return Ok(None);
        };

        let offset = block_offset + slot as u64 * CANDLE_RECORD_SIZE as u64;
        inner.data.seek(SeekFrom::Start(offset)).await?;
        let mut buf = [0u8; CANDLE_RECORD_SIZE];
        inner.data.read_exact(&mut buf).await?;

        if CandleRecord::is_empty_slot(&buf) {
            return Ok(None);
        }

        let record = CandleRecord::from_bytes(&buf);
        let levels = inner.read_levels(record.volumes_offset).await?;
        Ok(Some(record.into_model(levels)))
    }

    /// Reads slots `[slot_from..=slot_to]` of one year block as a single
    /// contiguous chunk, then fetches the levels blob of every non-empty
    /// candle; empty slots are filtered out.
    async fn read_slots(
        &self,
        instrument_id: &str,
        candle_type: CandleType,
        year: u16,
        slot_from: u32,
        slot_to: u32,
    ) -> Result<Vec<(u32, CandleModel)>, std::io::Error> {
        let mut inner = self.inner.lock().await;

        let Some(block_offset) = inner.index.get(instrument_id, candle_type, year) else {
            return Ok(Vec::new());
        };

        let count = (slot_to - slot_from + 1) as usize;
        let mut buf = vec![0u8; count * CANDLE_RECORD_SIZE];
        inner
            .data
            .seek(SeekFrom::Start(
                block_offset + slot_from as u64 * CANDLE_RECORD_SIZE as u64,
            ))
            .await?;
        inner.data.read_exact(&mut buf).await?;

        let mut records = Vec::new();
        for (index, chunk) in buf.chunks_exact(CANDLE_RECORD_SIZE).enumerate() {
            let chunk: &[u8; CANDLE_RECORD_SIZE] = chunk.try_into().unwrap();
            if !CandleRecord::is_empty_slot(chunk) {
                records.push((slot_from + index as u32, CandleRecord::from_bytes(chunk)));
            }
        }

        let mut result = Vec::with_capacity(records.len());
        for (slot, record) in records {
            let levels = inner.read_levels(record.volumes_offset).await?;
            result.push((slot, record.into_model(levels)));
        }
        Ok(result)
    }
}

impl Inner {
    /// Same allocation contract as candle-hlocv-storage: extend the data file
    /// (sparse zeros), fsync it, then persist the index atomically.
    async fn allocate_block(
        &mut self,
        instrument_id: &str,
        candle_type: CandleType,
        year: u16,
    ) -> Result<u64, std::io::Error> {
        let offset = self.index.next_offset();
        let target_len = offset + candle_type.block_size();

        if target_len > self.data.metadata().await?.len() {
            self.data.set_len(target_len).await?;
        }
        self.data.sync_all().await?;

        self.index.add(IndexEntry {
            instrument_id: instrument_id.to_string(),
            candle_type,
            year,
            offset,
        });
        if let Err(err) = self.index.save(&self.index_path).await {
            self.index.remove_last();
            return Err(err);
        }

        Ok(offset)
    }

    /// Appends a levels blob to the end of `.volumes`, returns its offset.
    async fn append_levels(&mut self, levels: &[CandleLevel]) -> Result<u64, std::io::Error> {
        let blob = encode_levels_blob(levels)?;
        let offset = self.volumes.seek(SeekFrom::End(0)).await?;
        self.volumes.write_all(&blob).await?;
        Ok(offset)
    }

    async fn read_levels(&mut self, volumes_offset: u64) -> Result<Vec<CandleLevel>, std::io::Error> {
        if volumes_offset == 0 {
            return Ok(Vec::new());
        }

        self.volumes.seek(SeekFrom::Start(volumes_offset)).await?;
        let mut count_buf = [0u8; 2];
        self.volumes.read_exact(&mut count_buf).await?;
        let count = u16::from_le_bytes(count_buf) as usize;

        let mut body = vec![0u8; count * LEVEL_SIZE];
        self.volumes.read_exact(&mut body).await?;
        Ok(decode_levels_body(&body))
    }
}

fn append_extension(base_path: &Path, extension: &str) -> PathBuf {
    let mut result = base_path.as_os_str().to_owned();
    result.push(extension);
    result.into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn levels() -> Vec<CandleLevel> {
        vec![
            CandleLevel { price: 104325.57, buy_volume: 70, sell_volume: 30 },
            CandleLevel { price: 104325.58, buy_volume: 0, sell_volume: 15 },
            CandleLevel { price: 104325.59, buy_volume: 5, sell_volume: 0 },
        ]
    }

    fn candle(price: f64, volume: i64, levels: Vec<CandleLevel>) -> CandleModel {
        CandleModel {
            open: price,
            high: price + 1.0,
            low: price - 1.0,
            close: price + 0.5,
            volume,
            levels,
        }
    }

    #[tokio::test]
    async fn write_and_read_with_levels_all_timeframes() {
        let dir = tempfile::tempdir().unwrap();
        let writer = CandleHLOCVolumesWriter::open(dir.path().join("last"))
            .await
            .unwrap();

        let minute_candle = candle(104325.57, 120, levels());
        let hour_candle = candle(104000.0, 6000, levels()[..1].to_vec());
        let day_candle = candle(103000.0, 144000, Vec::new()); // no levels -> offset 0

        writer
            .write_minute_candle("BTCUSDT", 2026, IntervalKey::from_i64(202606121234), minute_candle.clone())
            .await
            .unwrap();
        writer
            .write_hour_candle("BTCUSDT", 2026, IntervalKey::from_i64(2026061212), hour_candle.clone())
            .await
            .unwrap();
        writer
            .write_day_candle("BTCUSDT", 2026, IntervalKey::from_i64(20260612), day_candle.clone())
            .await
            .unwrap();

        assert_eq!(
            writer
                .read_minute_candle("BTCUSDT", 2026, IntervalKey::from_i64(202606121234))
                .await
                .unwrap(),
            Some(minute_candle)
        );
        assert_eq!(
            writer
                .read_hour_candle("BTCUSDT", 2026, IntervalKey::from_i64(2026061212))
                .await
                .unwrap(),
            Some(hour_candle)
        );
        assert_eq!(
            writer
                .read_day_candle("BTCUSDT", 2026, IntervalKey::from_i64(20260612))
                .await
                .unwrap(),
            Some(day_candle)
        );
    }

    #[tokio::test]
    async fn empty_slot_and_missing_year_read_as_none() {
        let dir = tempfile::tempdir().unwrap();
        let writer = CandleHLOCVolumesWriter::open(dir.path().join("last"))
            .await
            .unwrap();

        writer
            .write_minute_candle(
                "BTCUSDT",
                2026,
                IntervalKey::from_i64(202606121234),
                candle(1.0, 1, levels()),
            )
            .await
            .unwrap();

        assert_eq!(
            writer
                .read_minute_candle("BTCUSDT", 2026, IntervalKey::from_i64(202606121235))
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            writer
                .read_minute_candle("BTCUSDT", 2025, IntervalKey::from_i64(202506121234))
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn range_read_loads_levels_and_filters_empty_slots() {
        let dir = tempfile::tempdir().unwrap();
        let writer = CandleHLOCVolumesWriter::open(dir.path().join("last"))
            .await
            .unwrap();

        writer
            .write_minute_candle(
                "BTCUSDT",
                2026,
                IntervalKey::from_i64(202606121200),
                candle(1.0, 1, levels()),
            )
            .await
            .unwrap();
        writer
            .write_minute_candle(
                "BTCUSDT",
                2026,
                IntervalKey::from_i64(202606121203),
                candle(2.0, 2, Vec::new()),
            )
            .await
            .unwrap();

        let result = writer
            .read_minute_candles(
                "BTCUSDT",
                IntervalKey::from_i64(202606121200),
                IntervalKey::from_i64(202606121210),
            )
            .await
            .unwrap();

        assert_eq!(result.len(), 2);
        assert_eq!(result[0].0.to_i64(), 202606121200);
        assert_eq!(result[0].1, candle(1.0, 1, levels()));
        assert_eq!(result[1].0.to_i64(), 202606121203);
        assert_eq!(result[1].1, candle(2.0, 2, Vec::new()));
    }

    #[tokio::test]
    async fn range_read_crosses_year_boundary() {
        let dir = tempfile::tempdir().unwrap();
        let writer = CandleHLOCVolumesWriter::open(dir.path().join("last"))
            .await
            .unwrap();

        writer
            .write_minute_candle(
                "BTCUSDT",
                2025,
                IntervalKey::from_i64(202512312359),
                candle(1.0, 1, levels()),
            )
            .await
            .unwrap();
        writer
            .write_minute_candle(
                "BTCUSDT",
                2026,
                IntervalKey::from_i64(202601010000),
                candle(2.0, 2, levels()),
            )
            .await
            .unwrap();

        let result = writer
            .read_minute_candles(
                "BTCUSDT",
                IntervalKey::from_i64(202512312300),
                IntervalKey::from_i64(202601010100),
            )
            .await
            .unwrap();

        assert_eq!(result.len(), 2);
        assert_eq!(result[0].0.to_i64(), 202512312359);
        assert_eq!(result[1].0.to_i64(), 202601010000);
    }

    #[tokio::test]
    async fn data_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("last");
        let key = IntervalKey::<MinuteKey>::from_i64(202606121234);
        let written = candle(104325.57, 120, levels());

        {
            let writer = CandleHLOCVolumesWriter::open(&base).await.unwrap();
            writer
                .write_minute_candle("BTCUSDT", 2026, key, written.clone())
                .await
                .unwrap();
        }

        let writer = CandleHLOCVolumesWriter::open(&base).await.unwrap();
        assert_eq!(
            writer.read_minute_candle("BTCUSDT", 2026, key).await.unwrap(),
            Some(written)
        );
    }

    #[tokio::test]
    async fn volumes_file_is_append_only_with_magic_header() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("last");
        let writer = CandleHLOCVolumesWriter::open(&base).await.unwrap();

        writer
            .write_minute_candle(
                "BTCUSDT",
                2026,
                IntervalKey::from_i64(202606121200),
                candle(1.0, 1, levels()), // 3 levels
            )
            .await
            .unwrap();
        writer
            .write_minute_candle(
                "BTCUSDT",
                2026,
                IntervalKey::from_i64(202606121201),
                candle(2.0, 2, levels()[..1].to_vec()), // 1 level
            )
            .await
            .unwrap();
        writer
            .write_minute_candle(
                "BTCUSDT",
                2026,
                IntervalKey::from_i64(202606121202),
                candle(3.0, 3, Vec::new()), // no blob
            )
            .await
            .unwrap();

        let volumes_len = tokio::fs::metadata(append_extension(&base, ".volumes"))
            .await
            .unwrap()
            .len();
        // magic + (2 + 3*24) + (2 + 1*24)
        assert_eq!(volumes_len, 8 + 74 + 26);
    }

    #[tokio::test]
    async fn rejects_foreign_volumes_file() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("last");
        tokio::fs::write(append_extension(&base, ".volumes"), b"not a volumes file")
            .await
            .unwrap();

        let Err(err) = CandleHLOCVolumesWriter::open(&base).await else {
            panic!("foreign .volumes file must be rejected");
        };
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn lists_all_instruments_without_duplicates() {
        let dir = tempfile::tempdir().unwrap();
        let writer = CandleHLOCVolumesWriter::open(dir.path().join("last"))
            .await
            .unwrap();

        assert!(writer.get_all_instruments().await.is_empty());

        writer
            .write_minute_candle("BTCUSDT", 2026, IntervalKey::from_i64(202606121200), candle(1.0, 1, levels()))
            .await
            .unwrap();
        writer
            .write_day_candle("ETHUSDT", 2026, IntervalKey::from_i64(20260612), candle(2.0, 2, Vec::new()))
            .await
            .unwrap();
        // same instrument, a second block (another year) must not duplicate the entry
        writer
            .write_minute_candle("BTCUSDT", 2025, IntervalKey::from_i64(202512311200), candle(3.0, 3, levels()))
            .await
            .unwrap();

        let mut instruments = writer.get_all_instruments().await;
        instruments.sort();
        assert_eq!(instruments, vec!["BTCUSDT".to_string(), "ETHUSDT".to_string()]);
    }
}
