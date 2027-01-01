// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::*;

#[test]
fn regexp_is_match_repeated_patterns() {
    // value, pattern, flag, expected without flags, expected with flags
    let rows = [
        (Some("A"), Some("a"), Some("i"), Some(false), Some(true)),
        (Some("A"), Some("a"), None, Some(false), Some(false)),
        (Some("b"), Some("b"), Some("i"), Some(true), Some(true)),
        (Some("A"), Some("a"), Some("i"), Some(false), Some(true)),
        (Some("B"), Some("b"), Some("i"), Some(false), Some(true)),
        (Some(""), Some(""), Some("i"), Some(true), Some(true)),
        (Some("x"), Some(""), None, Some(true), Some(true)),
        (Some("x"), None, Some("!"), None, None),
        (None, Some("["), None, None, None),
    ];
    macro_rules! check {
        ($array:ty) => {{
            let values = <$array>::from_iter(rows.iter().map(|r| r.0));
            let patterns = <$array>::from_iter(rows.iter().map(|r| r.1));
            let flags = <$array>::from_iter(rows.iter().map(|r| r.2));
            assert_eq!(
                regexp_is_match(&values, &patterns, None::<&$array>).unwrap(),
                BooleanArray::from_iter(rows.iter().map(|r| r.3))
            );
            assert_eq!(
                regexp_is_match(&values, &patterns, Some(&flags)).unwrap(),
                BooleanArray::from_iter(rows.iter().map(|r| r.4))
            );
        }};
    }
    check!(StringArray);
    check!(LargeStringArray);
    check!(StringViewArray);
}

#[test]
fn regexp_is_match_invalid_patterns() {
    let values = StringArray::from(vec!["a"]);
    for (pattern, flag) in [
        ("[", None),
        ("", Some("!")),
        ("", Some("")),
        ("a", Some("")),
    ] {
        let patterns = StringArray::from(vec![pattern]);
        let flags = flag.map(|flag| StringArray::from(vec![flag]));
        let err = regexp_is_match(&values, &patterns, flags.as_ref()).unwrap_err();
        assert!(
            matches!(err, ArrowError::InvalidArgumentError(msg) if msg.starts_with("Regular expression did not compile:"))
        );
    }
}
