mod candle_model;
mod index;
mod writer;

// slot math (year_of / slot_of / key_from_slot / last_slot_of_year) is
// record-size independent and reused from candle-hlocv-storage
pub use candle_hlocv_storage::{day, hour, minute};

pub use candle_model::{CandleLevel, CandleModel, CANDLE_RECORD_SIZE, LEVEL_SIZE};
pub use index::{CandleType, IndexEntry};
pub use writer::CandleHLOCVolumesWriter;
