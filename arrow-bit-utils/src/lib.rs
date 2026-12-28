// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Bit and byte manipulation primitives shared by the [`arrow`] and [`parquet`] crates
//!
//! # Contents
//!
//! - Bit chunks: [`UnalignedBitChunk`] and [`BitChunks`] read a bitmap 64 bits at a time from
//!   any bit offset. [`UnalignedBitChunk::count_ones`] counts its set bits.
//!
//! # Platform Support
//!
//! Only little-endian platforms are officially supported and tested in CI.
//! Big-endian platforms are not tested in CI and may not work correctly.
//! Fixes for big-endian platforms are welcome and handled on a best-effort basis,
//! but compatibility is not guaranteed.
//!
//! [`arrow`]: https://docs.rs/arrow
//! [`parquet`]: https://docs.rs/parquet
//! [`UnalignedBitChunk`]: bit_chunk_iterator::UnalignedBitChunk
//! [`BitChunks`]: bit_chunk_iterator::BitChunks
//! [`UnalignedBitChunk::count_ones`]: bit_chunk_iterator::UnalignedBitChunk::count_ones

#![doc(
    html_logo_url = "https://arrow.apache.org/img/arrow-logo_chevrons_black-txt_white-bg.svg",
    html_favicon_url = "https://arrow.apache.org/img/arrow-logo_chevrons_black-txt_transparent-bg.svg"
)]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![warn(missing_docs)]

pub mod bit_chunk_iterator;
