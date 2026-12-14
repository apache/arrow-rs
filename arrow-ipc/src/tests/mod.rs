// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

/*!
This module contains cross-functional tests for various ipc components. Some
tests rely on functionality that is not public and so they're placed here rather
than in integration tests or unit tests for a specific module.
*/
mod delta_dictionary;

#[test]
fn test_root_as_message_with_max_depth() {
    use crate::writer::{DictionaryTracker, IpcDataGenerator, IpcWriteOptions};
    use arrow_schema::{DataType, Field, Schema};

    // 60 is upper limit for the default flatbuffers depth (64)
    let fields = (0..61).fold(
        vec![Field::new("leaf", DataType::Boolean, false)],
        |fields, index| vec![Field::new_struct(format!("{index}"), fields, false)],
    );
    let schema = Schema::new(fields);
    let encoded = IpcDataGenerator::default().schema_to_bytes_with_dictionary_tracker(
        &schema,
        &mut DictionaryTracker::new(false),
        &IpcWriteOptions::default(),
    );
    let buf = &encoded.ipc_message;

    let err = crate::root_as_message(buf).unwrap_err();
    assert!(
        format!("{err:?}").contains("DepthLimitReached"),
        "unexpected error: {err:?}"
    );
    crate::root_as_message_with_max_depth(buf, 64).unwrap_err();

    let message = crate::root_as_message_with_max_depth(buf, 65).unwrap();
    let fb_schema = message.header_as_schema().unwrap();
    assert_eq!(crate::convert::try_fb_to_schema(fb_schema).unwrap(), schema);
}
