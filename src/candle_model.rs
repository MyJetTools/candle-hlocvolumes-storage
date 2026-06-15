/// On-disk record in `.data`: O, H, L, C as f64 + total volume as i64 +
/// offset of the levels blob in `.volumes` as u64, little-endian.
/// `volumes_offset == 0` means the candle has no levels (real blob offsets
/// never start at 0 — the `.volumes` file begins with an 8-byte magic header).
pub const CANDLE_RECORD_SIZE: usize = 48;

/// One footprint level in `.volumes`: f64 price + i64 buy + i64 sell, LE.
/// Mirrors `mt_common::LastCandleLevel`, volumes in integer lot-step units.
pub const LEVEL_SIZE: usize = 24;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CandleLevel {
    pub price: f64,
    pub buy_volume: i64,
    pub sell_volume: i64,
}

impl CandleLevel {
    pub fn to_bytes(&self) -> [u8; LEVEL_SIZE] {
        let mut result = [0u8; LEVEL_SIZE];
        result[0..8].copy_from_slice(&self.price.to_le_bytes());
        result[8..16].copy_from_slice(&self.buy_volume.to_le_bytes());
        result[16..24].copy_from_slice(&self.sell_volume.to_le_bytes());
        result
    }

    pub fn from_bytes(src: &[u8; LEVEL_SIZE]) -> Self {
        Self {
            price: f64::from_le_bytes(src[0..8].try_into().unwrap()),
            buy_volume: i64::from_le_bytes(src[8..16].try_into().unwrap()),
            sell_volume: i64::from_le_bytes(src[16..24].try_into().unwrap()),
        }
    }
}

/// What the consumer writes/reads: HLOC + total volume (NOT always equal to
/// the sum of levels — unknown-side trades land in `volume` only) + the
/// per-price footprint.
#[derive(Debug, Clone, PartialEq)]
pub struct CandleModel {
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: i64,
    pub levels: Vec<CandleLevel>,
}

/// Fixed-size part of the candle as it sits in the `.data` slot.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct CandleRecord {
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: i64,
    pub volumes_offset: u64,
}

impl CandleRecord {
    pub fn to_bytes(&self) -> [u8; CANDLE_RECORD_SIZE] {
        let mut result = [0u8; CANDLE_RECORD_SIZE];
        result[0..8].copy_from_slice(&self.open.to_le_bytes());
        result[8..16].copy_from_slice(&self.high.to_le_bytes());
        result[16..24].copy_from_slice(&self.low.to_le_bytes());
        result[24..32].copy_from_slice(&self.close.to_le_bytes());
        result[32..40].copy_from_slice(&self.volume.to_le_bytes());
        result[40..48].copy_from_slice(&self.volumes_offset.to_le_bytes());
        result
    }

    pub fn from_bytes(src: &[u8; CANDLE_RECORD_SIZE]) -> Self {
        Self {
            open: f64::from_le_bytes(src[0..8].try_into().unwrap()),
            high: f64::from_le_bytes(src[8..16].try_into().unwrap()),
            low: f64::from_le_bytes(src[16..24].try_into().unwrap()),
            close: f64::from_le_bytes(src[24..32].try_into().unwrap()),
            volume: i64::from_le_bytes(src[32..40].try_into().unwrap()),
            volumes_offset: u64::from_le_bytes(src[40..48].try_into().unwrap()),
        }
    }

    /// All-zero slot means "no candle written" — a real candle always has open > 0.
    pub fn is_empty_slot(src: &[u8; CANDLE_RECORD_SIZE]) -> bool {
        src.iter().all(|itm| *itm == 0)
    }

    pub fn into_model(self, levels: Vec<CandleLevel>) -> CandleModel {
        CandleModel {
            open: self.open,
            high: self.high,
            low: self.low,
            close: self.close,
            volume: self.volume,
            levels,
        }
    }
}

/// Blob layout in `.volumes`: u16 level count (LE) + count × 24-byte levels.
pub(crate) fn encode_levels_blob(levels: &[CandleLevel]) -> Result<Vec<u8>, std::io::Error> {
    if levels.len() > u16::MAX as usize {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("too many levels for one candle: {}", levels.len()),
        ));
    }
    let mut result = Vec::with_capacity(2 + levels.len() * LEVEL_SIZE);
    result.extend_from_slice(&(levels.len() as u16).to_le_bytes());
    for level in levels {
        result.extend_from_slice(&level.to_bytes());
    }
    Ok(result)
}

pub(crate) fn decode_levels_body(body: &[u8]) -> Vec<CandleLevel> {
    body.chunks_exact(LEVEL_SIZE)
        .map(|chunk| CandleLevel::from_bytes(chunk.try_into().unwrap()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_roundtrip() {
        let record = CandleRecord {
            open: 104325.57,
            high: 104400.01,
            low: 104300.0,
            close: 104399.99,
            volume: -5,
            volumes_offset: 123_456_789,
        };
        let bytes = record.to_bytes();
        assert!(!CandleRecord::is_empty_slot(&bytes));
        assert_eq!(CandleRecord::from_bytes(&bytes), record);
        assert!(CandleRecord::is_empty_slot(&[0u8; CANDLE_RECORD_SIZE]));
    }

    #[test]
    fn levels_blob_roundtrip() {
        let levels = vec![
            CandleLevel { price: 104325.57, buy_volume: 100, sell_volume: 50 },
            CandleLevel { price: 104325.58, buy_volume: 0, sell_volume: 0 },
        ];
        let blob = encode_levels_blob(&levels).unwrap();
        assert_eq!(blob.len(), 2 + 2 * LEVEL_SIZE);
        assert_eq!(u16::from_le_bytes(blob[0..2].try_into().unwrap()), 2);
        assert_eq!(decode_levels_body(&blob[2..]), levels);
    }

    #[test]
    fn empty_levels_blob() {
        let blob = encode_levels_blob(&[]).unwrap();
        assert_eq!(blob, vec![0, 0]);
        assert!(decode_levels_body(&[]).is_empty());
    }
}
