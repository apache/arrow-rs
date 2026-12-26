// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(
    |stream: arrow_ipc_fuzz::CompressedStream| arrow_ipc_fuzz::compressed_buffer_length(&stream)
);
