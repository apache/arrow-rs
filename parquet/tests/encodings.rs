// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use parquet::encodings::rle::{RleDecoder, RleEncoder};
use parquet::errors::Result;
use parquet::util::bit_util::BitPacking;

#[test]
fn test_rle_decoder_with_bit_packing_bound() -> Result<()> {
    fn read_batch<T: BitPacking + Clone>(decoder: &mut RleDecoder, out: &mut [T]) -> Result<usize> {
        decoder.get_batch(out)
    }

    let mut encoder = RleEncoder::new(3, 64);
    encoder.put_batch(&[7; 8]);
    let mut decoder = RleDecoder::new(3);
    decoder.set_data(encoder.consume().into())?;

    let mut values = [0_u32; 8];
    assert_eq!(read_batch(&mut decoder, &mut values)?, values.len());
    assert_eq!(values, [7; 8]);
    Ok(())
}
