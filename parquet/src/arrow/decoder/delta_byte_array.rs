// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use bytes::Bytes;

use crate::data_type::Int32Type;
use crate::encodings::decoding::{Decoder, DeltaBitPackDecoder};
use crate::errors::{ParquetError, Result};

/// Decoder for `Encoding::DELTA_BYTE_ARRAY`
pub(crate) struct DeltaByteArrayDecoder {
    prefix_lengths: Vec<i32>,
    suffix_lengths: Vec<i32>,
    data: Bytes,
    length_offset: usize,
    data_offset: usize,
    last_value: Vec<u8>,
}

impl DeltaByteArrayDecoder {
    /// Create a new [`DeltaByteArrayDecoder`] with the provided data page
    /// holding at most `num_values` values
    pub(crate) fn new(data: Bytes, num_values: usize) -> Result<Self> {
        let mut prefix = DeltaBitPackDecoder::<Int32Type>::new();
        prefix.set_data(data.clone(), num_values)?;

        let num_prefix = prefix.checked_values_left(num_values)?;
        let mut prefix_lengths = vec![0; num_prefix];
        assert_eq!(prefix.get(&mut prefix_lengths)?, num_prefix);

        // There is one suffix per prefix
        let mut suffix = DeltaBitPackDecoder::<Int32Type>::new();
        suffix.set_data(data.slice(prefix.get_offset()..), num_prefix)?;

        let num_suffix = suffix.checked_values_left(num_prefix)?;
        if num_prefix != num_suffix {
            return Err(general_err!(format!(
                "inconsistent DELTA_BYTE_ARRAY lengths, prefixes: {num_prefix}, suffixes: {num_suffix}"
            )));
        }

        let mut suffix_lengths = vec![0; num_suffix];
        assert_eq!(suffix.get(&mut suffix_lengths)?, num_suffix);

        assert_eq!(prefix_lengths.len(), suffix_lengths.len());

        if let Some(len) = prefix_lengths.iter().find(|l| **l < 0) {
            return Err(general_err!("Invalid DELTA_BYTE_ARRAY prefix length {len}"));
        }
        if let Some(len) = suffix_lengths.iter().find(|l| **l < 0) {
            return Err(general_err!("Invalid DELTA_BYTE_ARRAY suffix length {len}"));
        }

        Ok(Self {
            prefix_lengths,
            suffix_lengths,
            data,
            length_offset: 0,
            data_offset: prefix.get_offset() + suffix.get_offset(),
            last_value: vec![],
        })
    }

    /// Returns the number of values remaining
    pub(crate) fn remaining(&self) -> usize {
        self.prefix_lengths.len() - self.length_offset
    }

    /// Read up to `len` values, returning the number of values read
    /// and calling `f` with each decoded byte slice
    ///
    /// Will short-circuit and return on error
    pub(crate) fn read<F>(&mut self, len: usize, mut f: F) -> Result<usize>
    where
        F: FnMut(&[u8]) -> Result<()>,
    {
        let to_read = len.min(self.remaining());

        let length_range = self.length_offset..self.length_offset + to_read;
        let iter = self.prefix_lengths[length_range.clone()]
            .iter()
            .zip(&self.suffix_lengths[length_range]);

        let data = self.data.as_ref();

        for (prefix_length, suffix_length) in iter {
            let prefix_length = *prefix_length as usize;
            let suffix_length = *suffix_length as usize;

            let end = self
                .data_offset
                .checked_add(suffix_length)
                .filter(|&e| e <= data.len())
                .ok_or_else(|| ParquetError::EOF("eof decoding byte array".into()))?;

            self.last_value.truncate(prefix_length);
            self.last_value
                .extend_from_slice(&data[self.data_offset..end]);
            f(&self.last_value)?;

            self.data_offset = end;
        }

        self.length_offset += to_read;
        Ok(to_read)
    }

    /// Skip up to `to_skip` values, returning the number of values skipped
    pub(crate) fn skip(&mut self, to_skip: usize) -> Result<usize> {
        let to_skip = to_skip.min(self.prefix_lengths.len() - self.length_offset);

        let length_range = self.length_offset..self.length_offset + to_skip;
        let iter = self.prefix_lengths[length_range.clone()]
            .iter()
            .zip(&self.suffix_lengths[length_range]);

        let data = self.data.as_ref();

        for (prefix_length, suffix_length) in iter {
            let prefix_length = *prefix_length as usize;
            let suffix_length = *suffix_length as usize;

            let end = self
                .data_offset
                .checked_add(suffix_length)
                .filter(|&e| e <= data.len())
                .ok_or_else(|| ParquetError::EOF("eof decoding byte array".into()))?;

            self.last_value.truncate(prefix_length);
            self.last_value
                .extend_from_slice(&data[self.data_offset..end]);
            self.data_offset = end;
        }
        self.length_offset += to_skip;
        Ok(to_skip)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encodings::encoding::{DeltaBitPackEncoder, Encoder};
    use crate::util::bit_util::BitWriter;

    fn page(prefixes: &[i32], suffixes: &[i32], payload: &[u8]) -> Bytes {
        let mut page = vec![];
        for lengths in [prefixes, suffixes] {
            let mut encoder = DeltaBitPackEncoder::<Int32Type>::new();
            encoder.put(lengths).unwrap();
            page.extend_from_slice(&encoder.flush_buffer().unwrap());
        }
        page.extend_from_slice(payload);
        page.into()
    }

    #[test]
    fn test_suffix_count_bounded_by_prefix_count() {
        // On a page with many nulls, a suffix stream declaring more values than the
        // prefix stream is refused before its lengths are sized or decoded
        let mut prefixes = DeltaBitPackEncoder::<Int32Type>::new();
        prefixes.put(&[0, 0]).unwrap();
        let mut data = prefixes.flush_buffer().unwrap().to_vec();
        let mut suffixes = BitWriter::new(32);
        suffixes.put_vlq_int(128); // block size
        suffixes.put_vlq_int(4); // mini blocks per block
        suffixes.put_vlq_int(1000); // values
        suffixes.put_zigzag_vlq_int(0); // first value
        data.extend_from_slice(&suffixes.consume());
        let Err(err) = DeltaByteArrayDecoder::new(data.into(), 1000) else {
            panic!("expected error");
        };
        assert!(
            err.to_string().contains("but the page has at most 2"),
            "{err}"
        );
    }

    #[test]
    fn test_negative_suffix_length() {
        let Err(err) = DeltaByteArrayDecoder::new(page(&[0, 0], &[1, -1], b"ab"), 2) else {
            panic!("expected error");
        };
        assert!(
            err.to_string()
                .contains("Invalid DELTA_BYTE_ARRAY suffix length -1")
        );
    }

    #[test]
    fn test_negative_prefix_length() {
        let Err(err) = DeltaByteArrayDecoder::new(page(&[0, -1], &[1, 1], b"ab"), 2) else {
            panic!("expected error");
        };
        assert!(
            err.to_string()
                .contains("Invalid DELTA_BYTE_ARRAY prefix length -1")
        );
    }
}
