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
    let values = StringArray::from(vec!["a"; 3]);
    for (pattern, flag) in [
        ("[", None),
        ("", Some("!")),
        ("", Some("")),
        ("a", Some("")),
        ("a", Some("ii")),
        (".*[", None),
        (r"(?-u)\xff*", None),
        (r".*(?-u)\xff", None),
    ] {
        let full = match flag {
            Some(f) => format!("(?{f}){pattern}"),
            None => pattern.to_string(),
        };
        assert!(
            Regex::new(&full).is_err(),
            "expected invalid regex {full:?}"
        );
        let patterns = StringArray::from(vec!["a", pattern, "a"]);
        let flags = flag.map(|f| StringArray::from(vec!["i", f, "i"]));
        for result in [
            regexp_is_match(&values, &patterns, flags.as_ref()),
            regexp_is_match_scalar(&values, pattern, flag),
        ] {
            let err = result.expect_err(&format!("expected error for ({pattern:?}, {flag:?})"));
            assert!(
                matches!(err, ArrowError::ComputeError(ref msg) if msg.starts_with("Regular expression did not compile:")),
                "unexpected error for ({pattern:?}, {flag:?}): {err:?}"
            );
        }
    }
}

#[test]
fn ascii_case_fold_table_matches_regex_syntax() {
    use regex_syntax::hir::Class;

    for b in 0u8..128 {
        let ch = b as char;
        let hir = regex_syntax::ParserBuilder::new()
            .case_insensitive(true)
            .build()
            .parse(&regex::escape(&ch.to_string()))
            .unwrap();
        let ascii_only = match hir.kind() {
            HirKind::Literal(lit) => lit.0.as_ref() == [b],
            HirKind::Class(Class::Unicode(cls)) => cls.iter().all(|r| {
                r.start().is_ascii()
                    && r.end().is_ascii()
                    && (r.start() as u8..=r.end() as u8).all(|c| c.eq_ignore_ascii_case(&b))
            }),
            _ => false,
        };
        assert_eq!(
            is_ascii_case_fold_only(b),
            ascii_only,
            "byte {b:#x} ({ch:?})"
        );

        let is_meta =
            regex_syntax::is_meta_character(ch) && !matches!(b, b'#' | b'&' | b'-' | b'~');
        if !is_meta {
            let plain = regex_syntax::parse(&ch.to_string()).unwrap();
            assert!(
                matches!(plain.kind(), HirKind::Literal(lit) if lit.0.as_ref() == [b]),
                "non-meta byte {b:#x} ({ch:?}) did not parse as literal"
            );
        }
    }
}

#[test]
fn regexp_is_match_matches_regex_semantics() {
    let haystacks = [
        "",
        "a",
        "A",
        "5",
        "foo",
        "FOO",
        "barfoo",
        "foobar",
        "barfoobar",
        "bar\nfoo",
        "foo\nbar",
        "\n",
        "xxaxX123xXX",
        "a$",
        "foo.",
        "^a",
        "\u{212A}",
        "\u{017F}",
        "é",
        "É",
        "ß",
        "0123456789abcdef0123",
        "0123456789ABCDEF0123",
        "prefix0123456789abcdef0123suffix",
        "aaaaaaaaaaaaaaaaaaaaab",
        "foo-bar#1&2~",
    ];
    let patterns = [
        "",
        "a",
        "A",
        "5",
        "foo",
        "foo-bar",
        "#1&2~",
        "^",
        "$",
        "^$",
        "^foo",
        "foo$",
        "^foo$",
        ".*",
        ".*.*",
        ".*?",
        ".*foo",
        "foo.*",
        ".*foo.*",
        ".*[a-z]*foo",
        "foo[a-z]*.*",
        "^.*foo",
        "foo.*$",
        "^.*$",
        "^foo.*",
        ".*foo$",
        ".*x{2}.xX.*xXX",
        r"a\$",
        r"foo\.*",
        r"\^a",
        "foo|bar",
        ".*foo|bar",
        "k",
        "s",
        "é",
        "^é$",
        ".*é.*",
        "0123456789abcdef0123",
        "^0123456789abcdef0123",
        "0123456789abcdef0123$",
        "^0123456789abcdef0123$",
        "b",
    ];
    let values = StringArray::from(haystacks.to_vec());
    let view_values = StringViewArray::from(haystacks.to_vec());

    for flag in [None, Some("i"), Some("m"), Some("s"), Some("im")] {
        let flag_arr = flag.map(|f| StringArray::from(vec![f; haystacks.len()]));
        for pattern in patterns {
            let full = match flag {
                Some(f) => format!("(?{f}){pattern}"),
                None => pattern.to_string(),
            };
            let reference = Regex::new(&full).unwrap();
            let expected: BooleanArray = haystacks
                .iter()
                .map(|h| Some(reference.is_match(h)))
                .collect();

            assert_eq!(
                regexp_is_match_scalar(&values, pattern, flag).unwrap(),
                expected,
                "scalar utf8 mismatch for ({pattern:?}, {flag:?})"
            );
            assert_eq!(
                regexp_is_match_scalar(&view_values, pattern, flag).unwrap(),
                expected,
                "scalar utf8view mismatch for ({pattern:?}, {flag:?})"
            );
            let pat_arr = StringArray::from(vec![pattern; haystacks.len()]);
            assert_eq!(
                regexp_is_match(&values, &pat_arr, flag_arr.as_ref()).unwrap(),
                expected,
                "array mismatch for ({pattern:?}, {flag:?})"
            );
        }
    }
}

#[test]
fn regexp_is_match_edge_cases_and_slices() {
    let empty = StringArray::from(Vec::<&str>::new());
    assert_eq!(
        regexp_is_match(&empty, &empty, None::<&StringArray>)
            .unwrap()
            .len(),
        0
    );

    let values = StringArray::from(vec!["a", "b"]);
    let patterns = StringArray::from(vec!["a", "b"]);
    let short_flags = StringArray::from(vec!["i"]);
    assert!(regexp_is_match(&values, &patterns, Some(&short_flags)).is_err());

    let all_null_vals = StringArray::from(vec![None::<&str>; 4]);
    let bad_pats = StringArray::from(vec!["["; 4]);
    assert_eq!(
        regexp_is_match(&all_null_vals, &bad_pats, None::<&StringArray>).unwrap(),
        BooleanArray::new_null(4)
    );

    let all_null_flags = StringArray::from(vec![None::<&str>; 2]);
    assert_eq!(
        regexp_is_match(&values, &patterns, Some(&all_null_flags)).unwrap(),
        BooleanArray::from(vec![true, true])
    );

    // Non-64-aligned length and non-zero slice offset with nulls and nullable flags.
    let vals = [
        None,
        Some("Alpha"),
        Some("beta"),
        Some("gamma"),
        Some("delta"),
    ];
    let pats = [Some("^alpha"), Some("ta$"), Some("m")];
    let len = 135;
    let raw_vals: Vec<_> = (0..len).map(|i| vals[i % vals.len()]).collect();
    let raw_pats: Vec<_> = (0..len).map(|i| pats[i % pats.len()]).collect();
    let raw_flags: Vec<_> = (0..len).map(|i| (i % 2 == 0).then_some("i")).collect();
    let expected: BooleanArray = (3..132)
        .map(|i| {
            let (Some(v), Some(p)) = (raw_vals[i], raw_pats[i]) else {
                return None;
            };
            let full = match raw_flags[i] {
                Some(f) => format!("(?{f}){p}"),
                None => p.to_string(),
            };
            Some(Regex::new(&full).unwrap().is_match(v))
        })
        .collect();
    let scalar_expected: BooleanArray = raw_vals[3..132]
        .iter()
        .map(|val| val.map(|s| s.to_ascii_lowercase().starts_with("alpha")))
        .collect();

    macro_rules! check_sliced {
        ($array:ty) => {{
            let v = <$array>::from(raw_vals.clone()).slice(3, 129);
            let p = <$array>::from(raw_pats.clone()).slice(3, 129);
            let f = <$array>::from(raw_flags.clone()).slice(3, 129);
            assert_eq!(regexp_is_match(&v, &p, Some(&f)).unwrap(), expected);
            assert_eq!(
                regexp_is_match_scalar(&v, "^alpha", Some("i")).unwrap(),
                scalar_expected
            );
        }};
    }
    check_sliced!(StringArray);
    check_sliced!(LargeStringArray);
    check_sliced!(StringViewArray);
}
