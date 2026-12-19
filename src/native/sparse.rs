//! Sparse serialization for `ClickHouse` native protocol.
//!
//! Optimization for columns with many default values -- only non-default values
//! are stored along with their positions. Wire format:
//!
//! 1. Offsets: `VarUInt` group sizes (count of defaults before each non-default)
//!    - Final group has `END_OF_GRANULE_FLAG` (2^62) `ORed` in
//! 2. Values: Only the non-default values
//!
//! Example: `[0, 0, 5, 0, 3, 0, 0, 0]` -> offsets [2, 1, 3|END], values [5, 3]

use crate::error::Result;
use crate::native::io::ClickHouseRead;

/// End-of-granule marker (bit 62). When set, this is the final `VarUInt` in the offsets stream.
pub(crate) const END_OF_GRANULE_FLAG: u64 = 1 << 62;

/// Read sparse offsets from an async stream. Returns positions of non-default values.
///
/// Must loop until `END_OF_GRANULE_FLAG` -- can't stop early even if we have enough
/// rows, or the stream will be misaligned for the next column. A position at or
/// past `num_rows` is dropped.
#[allow(clippy::cast_possible_truncation)]
pub(crate) async fn read_sparse_offsets<R: ClickHouseRead>(
    reader: &mut R,
    num_rows: usize,
) -> Result<Vec<usize>> {
    let mut offsets = Vec::new();
    let mut current_position: u64 = 0;

    loop {
        let group_size = reader.read_var_uint().await?;
        let is_end_of_granule = (group_size & END_OF_GRANULE_FLAG) != 0;
        current_position = current_position.saturating_add(group_size & !END_OF_GRANULE_FLAG);

        if is_end_of_granule {
            return Ok(offsets);
        }

        if (current_position as usize) < num_rows {
            offsets.push(current_position as usize);
            current_position += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode_var_uint(value: u64) -> Vec<u8> {
        let mut result = Vec::new();
        let mut v = value;
        loop {
            let byte = (v & 0x7f) as u8;
            v >>= 7;
            if v == 0 {
                result.push(byte);
                break;
            }
            result.push(byte | 0x80);
        }
        result
    }

    #[tokio::test]
    async fn test_read_sparse_offsets_simple() {
        // Column: [default, default, value, default, value, default, default, default]
        // Positions of non-defaults: [2, 4]
        let mut data = Vec::new();
        data.extend(encode_var_uint(2)); // 2 defaults before first value
        data.extend(encode_var_uint(1)); // 1 default before second value
        data.extend(encode_var_uint(3 | END_OF_GRANULE_FLAG)); // 3 trailing defaults

        let mut bytes = std::io::Cursor::new(data);
        let offsets = read_sparse_offsets(&mut bytes, 8).await.unwrap();

        assert_eq!(offsets, vec![2, 4]);
    }

    #[tokio::test]
    async fn test_read_sparse_offsets_all_defaults() {
        let mut data = Vec::new();
        data.extend(encode_var_uint(4 | END_OF_GRANULE_FLAG));

        let mut bytes = std::io::Cursor::new(data);
        let offsets = read_sparse_offsets(&mut bytes, 4).await.unwrap();

        assert_eq!(offsets, [] as [usize; 0]);
    }

    #[tokio::test]
    async fn test_read_sparse_offsets_no_defaults() {
        // All non-default values
        let mut data = Vec::new();
        data.extend(encode_var_uint(0)); // value at 0
        data.extend(encode_var_uint(0)); // value at 1
        data.extend(encode_var_uint(0)); // value at 2
        data.extend(encode_var_uint(END_OF_GRANULE_FLAG)); // 0 trailing defaults

        let mut bytes = std::io::Cursor::new(data);
        let offsets = read_sparse_offsets(&mut bytes, 3).await.unwrap();

        assert_eq!(offsets, vec![0, 1, 2]);
    }

    #[tokio::test]
    async fn test_read_sparse_offsets_first_is_value() {
        // [value, default, default, value]
        let mut data = Vec::new();
        data.extend(encode_var_uint(0)); // 0 defaults before first value
        data.extend(encode_var_uint(2)); // 2 defaults before second value
        data.extend(encode_var_uint(END_OF_GRANULE_FLAG)); // 0 trailing defaults

        let mut bytes = std::io::Cursor::new(data);
        let offsets = read_sparse_offsets(&mut bytes, 4).await.unwrap();

        assert_eq!(offsets, vec![0, 3]);
    }

    #[tokio::test]
    async fn test_single_row_default() {
        // One row, it's the default value.
        let mut data = Vec::new();
        data.extend(encode_var_uint(1 | END_OF_GRANULE_FLAG));

        let mut bytes = std::io::Cursor::new(data);
        let offsets = read_sparse_offsets(&mut bytes, 1).await.unwrap();

        assert_eq!(offsets, [] as [usize; 0]);
    }

    #[tokio::test]
    async fn test_single_row_non_default() {
        // One row, it's a non-default value.
        let mut data = Vec::new();
        data.extend(encode_var_uint(0)); // 0 defaults before the value
        data.extend(encode_var_uint(END_OF_GRANULE_FLAG)); // 0 trailing

        let mut bytes = std::io::Cursor::new(data);
        let offsets = read_sparse_offsets(&mut bytes, 1).await.unwrap();

        assert_eq!(offsets, vec![0]);
    }

    #[tokio::test]
    async fn test_large_gap_value_at_end() {
        // 1000 rows, only the very last is non-default.
        // Sparse stream: offset group = 999 defaults, then the value, then END.
        let mut data = Vec::new();
        data.extend(encode_var_uint(999)); // 999 defaults before position 999
        data.extend(encode_var_uint(END_OF_GRANULE_FLAG)); // 0 trailing defaults

        let mut bytes = std::io::Cursor::new(data);
        let offsets = read_sparse_offsets(&mut bytes, 1000).await.unwrap();

        assert_eq!(offsets, vec![999]);
    }

    #[tokio::test]
    async fn test_value_at_position_zero_only() {
        // 100 rows, only position 0 is non-default.
        let mut data = Vec::new();
        data.extend(encode_var_uint(0)); // 0 defaults before position 0
        data.extend(encode_var_uint(0x63 | END_OF_GRANULE_FLAG)); // 99 trailing defaults

        let mut bytes = std::io::Cursor::new(data);
        let offsets = read_sparse_offsets(&mut bytes, 100).await.unwrap();

        assert_eq!(offsets, vec![0]);
    }

    #[tokio::test]
    async fn test_consecutive_non_defaults() {
        // [T, T, T, F, F, T] -- positions 0, 1, 2, 5 are non-default.
        let mut data = Vec::new();
        data.extend(encode_var_uint(0)); // position 0
        data.extend(encode_var_uint(0)); // position 1
        data.extend(encode_var_uint(0)); // position 2
        data.extend(encode_var_uint(2)); // 2 defaults -> position 5
        data.extend(encode_var_uint(END_OF_GRANULE_FLAG)); // 0 trailing

        let mut bytes = std::io::Cursor::new(data);
        let offsets = read_sparse_offsets(&mut bytes, 6).await.unwrap();

        assert_eq!(offsets, vec![0, 1, 2, 5]);
    }

    #[tokio::test]
    async fn test_group_sizes_past_u64_do_not_overflow() {
        // Five groups of 2^62 - 1 defaults sum past u64::MAX.
        let mut data = Vec::new();
        for _ in 0..5 {
            data.extend(encode_var_uint(END_OF_GRANULE_FLAG - 1));
        }
        data.extend(encode_var_uint(END_OF_GRANULE_FLAG));

        let mut bytes = std::io::Cursor::new(data);
        let offsets = read_sparse_offsets(&mut bytes, 8).await.unwrap();

        assert_eq!(offsets, [] as [usize; 0]);
    }
}
