<!---
  SPDX-License-Identifier: Apache-2.0
  SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
  SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Parquet Bloom Filters

[![crates.io](https://img.shields.io/crates/v/parquet-bloom-filter.svg)](https://crates.io/crates/parquet-bloom-filter)
[![docs.rs](https://img.shields.io/docsrs/parquet-bloom-filter.svg)](https://docs.rs/parquet-bloom-filter/latest/parquet_bloom_filter/)

This crate contains the split block bloom filter from the [Parquet specification].
You can use it without the [`parquet`] crate, for example to filter the rows of a join.
This software is developed as part of the [Apache Arrow] project.

To read and write the bloom filters of Parquet files, use the `bloom_filter` module
of the [`parquet`] crate, which wraps this crate.

Please see the [API documentation](https://docs.rs/parquet-bloom-filter/latest) for more details.

## Feature Flags

- `arrow`: adds `Sbbf::check_hashes`, which checks many hashes at once and returns an Arrow
  `BooleanBuffer`. This feature adds a dependency on `arrow-buffer`.

[Parquet specification]: https://github.com/apache/parquet-format/blob/master/BloomFilter.md
[`parquet`]: https://crates.io/crates/parquet
[Apache Arrow]: https://arrow.apache.org/

## License

Licensed under the Apache License, Version 2.0: <http://www.apache.org/licenses/LICENSE-2.0>.
