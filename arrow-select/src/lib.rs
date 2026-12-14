// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Arrow selection kernels
//!
//! # Platform Support
//!
//! Only little-endian platforms are officially supported and tested in CI.
//! Big-endian platforms are not tested in CI and may not work correctly.
//! Fixes for big-endian platforms are welcome and handled on a best-effort basis,
//! but compatibility is not guaranteed.

#![doc(
    html_logo_url = "https://arrow.apache.org/img/arrow-logo_chevrons_black-txt_white-bg.svg",
    html_favicon_url = "https://arrow.apache.org/img/arrow-logo_chevrons_black-txt_transparent-bg.svg"
)]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![warn(missing_docs)]

pub mod coalesce;
pub mod concat;
pub mod dictionary;
pub mod filter;
pub mod interleave;
pub mod merge;
pub mod nullif;
pub mod take;
pub mod union_extract;
pub mod window;
pub mod zip;

fn into_map_entries(array: arrow_array::ArrayRef) -> arrow_array::StructArray {
    std::sync::Arc::unwrap_or_clone(
        array
            .into_any_arc()
            .downcast()
            .expect("map entries must be a StructArray"),
    )
}
