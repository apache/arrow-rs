// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Defines kernel to extract substrings based on a regular
//! expression of a \[Large\]StringArray

use crate::like::StringArrayType;

use arrow_array::builder::{GenericStringBuilder, ListBuilder, StringViewBuilder};
use arrow_array::cast::AsArray;
use arrow_array::*;
use arrow_buffer::{BooleanBuffer, MutableBuffer, NullBuffer};
use arrow_schema::{ArrowError, DataType, Field};
use memchr::memmem::Finder;
use regex::Regex;
use regex_syntax::hir::{Hir, HirKind};

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::fmt::Write as _;
use std::hash::Hash;
use std::sync::Arc;

/// Return BooleanArray indicating which strings in an array match an array of
/// regular expressions.
///
/// This is equivalent to the SQL `array ~ regex_array`, supporting
/// [`StringArray`] / [`LargeStringArray`] / [`StringViewArray`].
///
/// If `regex_array` element has an empty value, the corresponding result value is always true.
///
/// `flags_array` are optional [`StringArray`] / [`LargeStringArray`] / [`StringViewArray`] flag,
/// which allow special search modes, such as case-insensitive and multi-line mode.
/// See the documentation [here](https://docs.rs/regex/1.5.4/regex/#grouping-and-flags)
/// for more information.
///
/// # See Also
/// * [`regexp_is_match_scalar`] for matching a single regular expression against an array of strings
/// * [`regexp_match`] for extracting groups from a string array based on a regular expression
///
/// # Example
/// ```
/// # use arrow_array::{StringArray, BooleanArray};
/// # use arrow_string::regexp::regexp_is_match;
/// // First array is the array of strings to match
/// let array = StringArray::from(vec!["Foo", "Bar", "FooBar", "Baz"]);
/// // Second array is the array of regular expressions to match against
/// let regex_array = StringArray::from(vec!["^Foo", "^Foo", "Bar$", "Baz"]);
/// // Third array is the array of flags to use for each regular expression, if desired
/// // (the type must be provided to satisfy type inference for the third parameter)
/// let flags_array: Option<&StringArray> = None;
/// // The result is a BooleanArray indicating when each string in `array`
/// // matches the corresponding regular expression in `regex_array`
/// let result = regexp_is_match(&array, &regex_array, flags_array).unwrap();
/// assert_eq!(result, BooleanArray::from(vec![true, false, true, true]));
/// ```
pub fn regexp_is_match<'a, S1, S2, S3>(
    array: &'a S1,
    regex_array: &'a S2,
    flags_array: Option<&'a S3>,
) -> Result<BooleanArray, ArrowError>
where
    &'a S1: StringArrayType<'a>,
    &'a S2: StringArrayType<'a>,
    &'a S3: StringArrayType<'a>,
{
    let len = array.len();
    if len != regex_array.len() || flags_array.is_some_and(|flags| flags.len() != len) {
        return Err(ArrowError::ComputeError(
            "Cannot perform comparison operation on arrays of different length".to_string(),
        ));
    }

    if len == 0 {
        return Ok(BooleanArray::new(BooleanBuffer::new_unset(0), None));
    }

    let nulls = NullBuffer::union(array.nulls(), regex_array.nulls());
    if nulls.as_ref().is_some_and(|n| n.null_count() == len) {
        return Ok(BooleanArray::new_null(len));
    }

    // Treat an all-null flags array the same as no flags.
    let flags_array = flags_array.filter(|flags| flags.null_count() < len);

    let values = match flags_array {
        None => eval_is_match(array, regex_array, nulls.as_ref(), |_| ())?,
        Some(flags) if flags.null_count() == 0 => {
            eval_is_match(array, regex_array, nulls.as_ref(), move |i| flags.value(i))?
        }
        Some(flags) => eval_is_match(array, regex_array, nulls.as_ref(), move |i| {
            flags.is_valid(i).then(|| flags.value(i))
        })?,
    };

    Ok(BooleanArray::new(values, nulls))
}

#[inline(never)]
fn eval_is_match<'a, S1, S2, F: FlagKey<'a>>(
    array: &'a S1,
    regex_array: &'a S2,
    nulls: Option<&NullBuffer>,
    mut flag_at: impl FnMut(usize) -> F,
) -> Result<BooleanBuffer, ArrowError>
where
    &'a S1: StringArrayType<'a>,
    &'a S2: StringArrayType<'a>,
{
    let len = array.len();
    let mut cache = PatternCache::new();
    let cache_ref = &mut cache;
    match nulls {
        None => try_collect_bool(len, move |i| {
            cache_ref.is_match(regex_array.value(i), flag_at(i), array.value(i))
        }),
        Some(nulls) => try_collect_bool(len, move |i| {
            if !nulls.is_valid(i) {
                return Ok(false);
            }
            cache_ref.is_match(regex_array.value(i), flag_at(i), array.value(i))
        }),
    }
}

#[inline]
fn try_collect_bool(
    len: usize,
    mut f: impl FnMut(usize) -> Result<bool, ArrowError>,
) -> Result<BooleanBuffer, ArrowError> {
    let mut words = Vec::with_capacity(len.div_ceil(64));
    for base in (0..len).step_by(64) {
        let count = (len - base).min(64);
        let mut word = 0u64;
        for bit in 0..count {
            word |= (f(base + bit)? as u64) << bit;
        }
        words.push(word);
    }
    let mut buf = MutableBuffer::from(words);
    buf.truncate(len.div_ceil(8));
    Ok(BooleanBuffer::new(buf.into(), 0, len))
}

/// Return BooleanArray indicating which strings in an array match a single regular expression.
///
/// This is equivalent to the SQL `array ~ regex_array`, supporting
/// [`StringArray`] / [`LargeStringArray`] / [`StringViewArray`] and a scalar.
///
/// See the documentation on [`regexp_is_match`] for more details on arguments
///
/// # See Also
/// * [`regexp_is_match`] for matching an array of regular expression against an array of strings
/// * [`regexp_match`] for extracting groups from a string array based on a regular expression
///
/// # Example
/// ```
/// # use arrow_array::{StringArray, BooleanArray};
/// # use arrow_string::regexp::regexp_is_match_scalar;
/// // array of strings to match
/// let array = StringArray::from(vec!["Foo", "Bar", "FooBar", "Baz"]);
/// let regexp = "^Foo"; // regular expression to match against
/// let flags: Option<&str> = None;  // flags can control the matching behavior
/// // The result is a BooleanArray indicating when each string in `array`
/// // matches the regular expression `regexp`
/// let result = regexp_is_match_scalar(&array, regexp, None).unwrap();
/// assert_eq!(result, BooleanArray::from(vec![true, false, true, false]));
/// ```
pub fn regexp_is_match_scalar<'a, S>(
    array: &'a S,
    regex: &str,
    flag: Option<&str>,
) -> Result<BooleanArray, ArrowError>
where
    &'a S: StringArrayType<'a>,
{
    let mut pattern_buf = String::new();
    let matcher = Matcher::compile(regex, flag, &mut pattern_buf)?;
    Ok(matcher.evaluate_array(array))
}

/// Cache key for the per-row regex flags in [`eval_is_match`].
///
/// Specialized per nullability of `flags_array` so the hot loop and
/// [`PatternCache`] avoid unused tag bytes and flag comparisons:
/// - `()` when no flags array is provided (or all flags are null),
/// - `&'a str` when `flags_array` has no nulls,
/// - `Option<&'a str>` when `flags_array` contains nulls.
trait FlagKey<'a>: Copy + Eq + Hash {
    fn as_flag(self) -> Option<&'a str>;
}

impl<'a> FlagKey<'a> for () {
    #[inline(always)]
    fn as_flag(self) -> Option<&'a str> {
        None
    }
}

impl<'a> FlagKey<'a> for &'a str {
    #[inline(always)]
    fn as_flag(self) -> Option<&'a str> {
        Some(self)
    }
}

impl<'a> FlagKey<'a> for Option<&'a str> {
    #[inline(always)]
    fn as_flag(self) -> Option<&'a str> {
        self
    }
}

enum CacheState<'a, F> {
    Empty,
    Single(&'a str, F, Matcher<'a>),
    Many(HashMap<(&'a str, F), Matcher<'a>>),
}

struct PatternCache<'a, F> {
    state: CacheState<'a, F>,
    pattern_buf: String,
}

impl<'a, F: FlagKey<'a>> PatternCache<'a, F> {
    fn new() -> Self {
        Self {
            state: CacheState::Empty,
            pattern_buf: String::new(),
        }
    }

    #[inline(always)]
    fn is_match(&mut self, pattern: &'a str, flag: F, haystack: &str) -> Result<bool, ArrowError> {
        if let CacheState::Single(last_pat, last_flag, matcher) = &self.state
            && *last_pat == pattern
            && *last_flag == flag
        {
            return Ok(matcher.is_match(haystack));
        }
        self.is_match_slow(pattern, flag, haystack)
    }

    #[inline(never)]
    fn is_match_slow(
        &mut self,
        pattern: &'a str,
        flag: F,
        haystack: &str,
    ) -> Result<bool, ArrowError> {
        match &mut self.state {
            CacheState::Empty => {
                let matcher = Matcher::compile(pattern, flag.as_flag(), &mut self.pattern_buf)?;
                let matched = matcher.is_match(haystack);
                self.state = CacheState::Single(pattern, flag, matcher);
                Ok(matched)
            }
            CacheState::Single(..) => {
                let matcher = Matcher::compile(pattern, flag.as_flag(), &mut self.pattern_buf)?;
                let matched = matcher.is_match(haystack);
                let CacheState::Single(prev_pat, prev_flag, prev_matcher) =
                    std::mem::replace(&mut self.state, CacheState::Empty)
                else {
                    unreachable!()
                };
                self.state = CacheState::Many(HashMap::from([
                    ((prev_pat, prev_flag), prev_matcher),
                    ((pattern, flag), matcher),
                ]));
                Ok(matched)
            }
            CacheState::Many(map) => {
                let matcher = match map.entry((pattern, flag)) {
                    Entry::Occupied(e) => e.into_mut(),
                    Entry::Vacant(e) => {
                        let matcher =
                            Matcher::compile(pattern, flag.as_flag(), &mut self.pattern_buf)?;
                        e.insert(matcher)
                    }
                };
                Ok(matcher.is_match(haystack))
            }
        }
    }
}

/// A pre-processed pattern, split into multiple set of well-defines
/// cases.
///
/// The main motivation is to avoid the more expensive [`Regex`] type,
/// which internally has thread-level synchronization and heap allocations.
enum Matcher<'a> {
    /// Matches any haystack
    AlwaysTrue,
    /// Matches a specific haystack, optionally ignoring ASCII case.
    Eq {
        needle: &'a [u8],
        ignore_ascii_case: bool,
    },
    /// Matches a prefix, optionally ignoring ASCII case.
    StartsWith {
        needle: &'a [u8],
        ignore_ascii_case: bool,
    },
    /// Matches a suffix, optionally ignoring ASCII case.
    EndsWith {
        needle: &'a [u8],
        ignore_ascii_case: bool,
    },
    /// Matches unanchored single byte ASCII patterns ("a", "a.*", "7").
    ///
    /// Depending on the case sensitivity flag, will store either (b'a', b'a')
    /// or (b'a', b'A')
    Byte(u8, u8),
    /// Matches a substring.
    Contains(Box<Finder<'a>>),
    /// Matches a substring as case-insensitive ASCII.
    IContainsAscii(&'a [u8]),
    /// Matches a compiled regular expression.
    Regex(Regex),
}

impl<'a> Matcher<'a> {
    fn compile(
        pattern: &'a str,
        flag: Option<&str>,
        pattern_buf: &mut String,
    ) -> Result<Self, ArrowError> {
        if let Some(fast) = Self::try_fast(pattern, flag) {
            return Ok(fast);
        }
        Self::compile_regex(pattern, flag, pattern_buf)
    }

    /// If possible, tries to compile the pattern and the flag into
    /// a more specialized [`Matcher`].
    fn try_fast(pattern: &'a str, flag: Option<&str>) -> Option<Self> {
        let ignore_ascii_case = match flag {
            None => false,
            Some("i") => true,
            Some(_) => return None,
        };

        // Unanchored leading/trailing `.*` can match 0 bytes, so it does not
        // change `is_match`. Anchored `^.*` and `.*$` are excluded because `.`
        // does not match `\n` by default.
        let (anchored_start, s) = match pattern.strip_prefix('^') {
            Some(s) => (true, s),
            None => (false, pattern.strip_prefix(".*").unwrap_or(pattern)),
        };
        let (anchored_end, s) = match s.strip_suffix('$') {
            Some(s) => (true, s),
            None => (false, s.strip_suffix(".*").unwrap_or(s)),
        };

        // `#`, `&`, `-`, and `~` are only metacharacters inside character
        // classes or `(?x)` mode, neither of which can occur here.
        if s.bytes().any(|b| {
            regex_syntax::is_meta_character(b as char) && !matches!(b, b'#' | b'&' | b'-' | b'~')
        }) {
            return None;
        }

        enum Anchor {
            Exact,
            Start,
            End,
            None,
        }

        let anchor = match (anchored_start, anchored_end) {
            (true, true) => Anchor::Exact,
            (true, false) => Anchor::Start,
            (false, true) => Anchor::End,
            (false, false) => Anchor::None,
        };

        let bytes = s.as_bytes();
        if bytes.is_empty() {
            // This is the pattern "^$", matching only empty strings.
            return Some(match anchor {
                Anchor::Exact => Self::Eq {
                    needle: b"",
                    ignore_ascii_case: false,
                },
                _ => Self::AlwaysTrue,
            });
        }

        if ignore_ascii_case && !bytes.iter().copied().all(is_ascii_case_fold_only) {
            return None;
        }

        match anchor {
            Anchor::Exact => Some(Self::Eq {
                needle: bytes,
                ignore_ascii_case,
            }),
            Anchor::Start => Some(Self::StartsWith {
                needle: bytes,
                ignore_ascii_case,
            }),
            Anchor::End => Some(Self::EndsWith {
                needle: bytes,
                ignore_ascii_case,
            }),
            Anchor::None => match (ignore_ascii_case, bytes) {
                (false, &[b]) => Some(Self::Byte(b, b)),
                (true, &[b]) => Some(Self::Byte(b.to_ascii_lowercase(), b.to_ascii_uppercase())),
                (false, _) => Some(Self::Contains(Box::new(Finder::new(bytes)))),
                (true, _) if bytes.len() <= 16 => Some(Self::IContainsAscii(bytes)),
                (true, _) => None,
            },
        }
    }

    /// Tries to compile a pattern and flag into a [`Regex`] backed [`Matcher`].
    fn compile_regex(
        pattern: &str,
        flag: Option<&str>,
        pattern_buf: &mut String,
    ) -> Result<Self, ArrowError> {
        let full = match flag {
            Some(flag) => {
                pattern_buf.clear();
                pattern_buf.extend(["(?", flag, ")", pattern]);
                pattern_buf.as_str()
            }
            None => pattern,
        };

        // Strip redundant unanchored leading/trailing `.*` (or other
        // zero-or-more character classes) so `regex` can use literal
        // prefilters instead of scanning from byte 0.
        let mut compiled = full;
        if (pattern.starts_with(".*") || pattern.ends_with(".*"))
            && let Ok(hir) = regex_syntax::parse(full)
            && hir.properties().is_utf8()
        {
            if is_zero_or_more_class(&hir) {
                return Ok(Self::AlwaysTrue);
            }
            if let HirKind::Concat(mut subs) = hir.into_kind() {
                let orig_len = subs.len();
                while subs.last().is_some_and(is_zero_or_more_class) {
                    subs.pop();
                }
                let start = subs.iter().take_while(|s| is_zero_or_more_class(s)).count();
                if start == subs.len() {
                    return Ok(Self::AlwaysTrue);
                }
                if start > 0 || subs.len() < orig_len {
                    subs.drain(..start);
                    pattern_buf.clear();
                    let _ = write!(pattern_buf, "{}", Hir::concat(subs));
                    compiled = pattern_buf.as_str();
                }
            }
        }

        Regex::new(compiled).map(Self::Regex).map_err(|e| {
            ArrowError::ComputeError(format!("Regular expression did not compile: {e:?}"))
        })
    }

    fn is_match(&self, haystack: &str) -> bool {
        let bytes = haystack.as_bytes();
        match self {
            Self::AlwaysTrue => true,
            Self::Eq {
                needle,
                ignore_ascii_case: false,
            } => bytes == *needle,
            Self::Eq {
                needle,
                ignore_ascii_case: true,
            } => bytes.eq_ignore_ascii_case(needle),
            Self::StartsWith {
                needle,
                ignore_ascii_case: false,
            } => bytes.starts_with(needle),
            Self::StartsWith {
                needle,
                ignore_ascii_case: true,
            } => bytes.len() >= needle.len() && bytes[..needle.len()].eq_ignore_ascii_case(needle),
            Self::EndsWith {
                needle,
                ignore_ascii_case: false,
            } => bytes.ends_with(needle),
            Self::EndsWith {
                needle,
                ignore_ascii_case: true,
            } => {
                bytes.len() >= needle.len()
                    && bytes[bytes.len() - needle.len()..].eq_ignore_ascii_case(needle)
            }
            Self::Byte(b1, b2) if b1 == b2 => memchr::memchr(*b1, bytes).is_some(),
            Self::Byte(b1, b2) => memchr::memchr2(*b1, *b2, bytes).is_some(),
            Self::Contains(finder) => finder.find(bytes).is_some(),
            Self::IContainsAscii(n) => contains_ignore_ascii_case(bytes, n),
            Self::Regex(re) => re.is_match(haystack),
        }
    }

    fn evaluate_array<'b, S>(&self, array: &'b S) -> BooleanArray
    where
        &'b S: StringArrayType<'b>,
    {
        match self {
            Self::AlwaysTrue => {
                BooleanArray::new(BooleanBuffer::new_set(array.len()), array.logical_nulls())
            }
            Self::Eq {
                needle,
                ignore_ascii_case: false,
            } => BooleanArray::from_unary(array, |s| s.as_bytes() == *needle),
            Self::Eq {
                needle,
                ignore_ascii_case: true,
            } => BooleanArray::from_unary(array, |s| s.as_bytes().eq_ignore_ascii_case(needle)),
            Self::StartsWith {
                needle,
                ignore_ascii_case: false,
            } => eval_affix(array, needle, true, |a, b| a == b),
            Self::StartsWith {
                needle,
                ignore_ascii_case: true,
            } => eval_affix(array, needle, true, <[u8]>::eq_ignore_ascii_case),
            Self::EndsWith {
                needle,
                ignore_ascii_case: false,
            } => eval_affix(array, needle, false, |a, b| a == b),
            Self::EndsWith {
                needle,
                ignore_ascii_case: true,
            } => eval_affix(array, needle, false, <[u8]>::eq_ignore_ascii_case),
            Self::Byte(b1, b2) if b1 == b2 => {
                BooleanArray::from_unary(array, |s| memchr::memchr(*b1, s.as_bytes()).is_some())
            }
            Self::Byte(b1, b2) => BooleanArray::from_unary(array, |s| {
                memchr::memchr2(*b1, *b2, s.as_bytes()).is_some()
            }),
            Self::Contains(f) => {
                BooleanArray::from_unary(array, |s| f.find(s.as_bytes()).is_some())
            }
            Self::IContainsAscii(n) => {
                BooleanArray::from_unary(array, |s| contains_ignore_ascii_case(s.as_bytes(), n))
            }
            Self::Regex(re) => match array.nulls().filter(|n| n.null_count() > 0) {
                Some(nulls) => BooleanArray::new(
                    BooleanBuffer::collect_bool(array.len(), |i| {
                        nulls.is_valid(i) && re.is_match(array.value(i))
                    }),
                    Some(nulls.clone()),
                ),
                None => BooleanArray::from_unary(array, |s| re.is_match(s)),
            },
        }
    }
}

fn eval_affix<'a, S>(
    array: &'a S,
    needle: &[u8],
    prefix: bool,
    eq: impl Fn(&[u8], &[u8]) -> bool,
) -> BooleanArray
where
    &'a S: StringArrayType<'a>,
{
    if let Some(view) = array.as_any().downcast_ref::<StringViewArray>() {
        let values = if prefix {
            BooleanBuffer::from_iter(view.prefix_bytes_iter(needle.len()).map(|s| eq(s, needle)))
        } else {
            BooleanBuffer::from_iter(view.suffix_bytes_iter(needle.len()).map(|s| eq(s, needle)))
        };
        BooleanArray::new(values, view.logical_nulls())
    } else if prefix {
        BooleanArray::from_unary(array, |s| {
            let b = s.as_bytes();
            b.len() >= needle.len() && eq(&b[..needle.len()], needle)
        })
    } else {
        BooleanArray::from_unary(array, |s| {
            let b = s.as_bytes();
            b.len() >= needle.len() && eq(&b[b.len() - needle.len()..], needle)
        })
    }
}

/// Returns true if `b` is ASCII and its Unicode simple case fold contains only ASCII bytes.
/// `k`/`K` (U+212A Kelvin sign) and `s`/`S` (U+017F long s) fold to non-ASCII codepoints.
#[inline]
fn is_ascii_case_fold_only(b: u8) -> bool {
    b.is_ascii() && !matches!(b, b'k' | b'K' | b's' | b'S')
}

#[inline]
fn is_zero_or_more_class(hir: &Hir) -> bool {
    matches!(
        hir.kind(),
        HirKind::Repetition(r)
            if r.min == 0 && r.max.is_none() && matches!(r.sub.kind(), HirKind::Class(_))
    )
}

fn contains_ignore_ascii_case(haystack: &[u8], needle: &[u8]) -> bool {
    let n = needle.len();
    if haystack.len() < n {
        return false;
    }
    let (b0_lo, b0_hi) = (
        needle[0].to_ascii_lowercase(),
        needle[0].to_ascii_uppercase(),
    );
    let last_start = haystack.len() - n;
    let mut pos = 0;
    while pos <= last_start {
        let Some(offset) = memchr::memchr2(b0_lo, b0_hi, &haystack[pos..=last_start]) else {
            return false;
        };
        let start = pos + offset;
        if haystack[start + 1..start + n].eq_ignore_ascii_case(&needle[1..]) {
            return true;
        }
        pos = start + 1;
    }
    false
}

macro_rules! process_regexp_array_match {
    ($array:expr, $regex_array:expr, $flags_array:expr, $list_builder:expr) => {
        let mut patterns: HashMap<String, Regex> = HashMap::new();

        let complete_pattern = match $flags_array {
            Some(flags) => Box::new($regex_array.iter().zip(flags.iter()).map(
                |(pattern, flags)| {
                    pattern.map(|pattern| match flags {
                        Some(value) => format!("(?{value}){pattern}"),
                        None => pattern.to_string(),
                    })
                },
            )) as Box<dyn Iterator<Item = Option<String>>>,
            None => Box::new(
                $regex_array
                    .iter()
                    .map(|pattern| pattern.map(|pattern| pattern.to_string())),
            ),
        };

        $array
            .iter()
            .zip(complete_pattern)
            .map(|(value, pattern)| {
                match (value, pattern) {
                    // Required for Postgres compatibility:
                    // SELECT regexp_match('foobarbequebaz', ''); = {""}
                    (Some(_), Some(pattern)) if pattern == *"" => {
                        $list_builder.values().append_value("");
                        $list_builder.append(true);
                    }
                    (Some(value), Some(pattern)) => {
                        let existing_pattern = patterns.get(&pattern);
                        let re = match existing_pattern {
                            Some(re) => re,
                            None => {
                                let re = Regex::new(pattern.as_str()).map_err(|e| {
                                    ArrowError::InvalidArgumentError(format!(
                                        "Regular expression did not compile: {e:?}"
                                    ))
                                })?;
                                patterns.entry(pattern).or_insert(re)
                            }
                        };
                        match re.captures(value) {
                            Some(caps) => {
                                let mut iter = caps.iter();
                                if caps.len() > 1 {
                                    iter.next();
                                }
                                for m in iter.flatten() {
                                    $list_builder.values().append_value(m.as_str());
                                }

                                $list_builder.append(true);
                            }
                            None => $list_builder.append(false),
                        }
                    }
                    _ => $list_builder.append(false),
                }
                Ok(())
            })
            .collect::<Result<Vec<()>, ArrowError>>()?;
    };
}

fn regexp_array_match<OffsetSize: OffsetSizeTrait>(
    array: &GenericStringArray<OffsetSize>,
    regex_array: &GenericStringArray<OffsetSize>,
    flags_array: Option<&GenericStringArray<OffsetSize>>,
) -> Result<ArrayRef, ArrowError> {
    let builder: GenericStringBuilder<OffsetSize> = GenericStringBuilder::with_capacity(0, 0);
    let mut list_builder = ListBuilder::new(builder);

    process_regexp_array_match!(array, regex_array, flags_array, list_builder);

    Ok(Arc::new(list_builder.finish()))
}

fn regexp_array_match_utf8view(
    array: &StringViewArray,
    regex_array: &StringViewArray,
    flags_array: Option<&StringViewArray>,
) -> Result<ArrayRef, ArrowError> {
    let builder = StringViewBuilder::with_capacity(0);
    let mut list_builder = ListBuilder::new(builder);

    process_regexp_array_match!(array, regex_array, flags_array, list_builder);

    Ok(Arc::new(list_builder.finish()))
}

fn get_scalar_pattern_flag<'a, OffsetSize: OffsetSizeTrait>(
    regex_array: &'a dyn Array,
    flag_array: Option<&'a dyn Array>,
) -> (Option<&'a str>, Option<&'a str>) {
    let regex = regex_array.as_string::<OffsetSize>();
    let regex = regex.is_valid(0).then(|| regex.value(0));

    if let Some(flag_array) = flag_array {
        let flag = flag_array.as_string::<OffsetSize>();
        (regex, flag.is_valid(0).then(|| flag.value(0)))
    } else {
        (regex, None)
    }
}

fn get_scalar_pattern_flag_utf8view<'a>(
    regex_array: &'a dyn Array,
    flag_array: Option<&'a dyn Array>,
) -> (Option<&'a str>, Option<&'a str>) {
    let regex = regex_array.as_string_view();
    let regex = regex.is_valid(0).then(|| regex.value(0));

    if let Some(flag_array) = flag_array {
        let flag = flag_array.as_string_view();
        (regex, flag.is_valid(0).then(|| flag.value(0)))
    } else {
        (regex, None)
    }
}

macro_rules! process_regexp_match {
    ($array:expr, $regex:expr, $list_builder:expr) => {
        // Reuse capture location storage across matches
        let mut capture_locations = None;
        $array
            .iter()
            .map(|value| {
                match value {
                    // Required for Postgres compatibility:
                    // SELECT regexp_match('foobarbequebaz', ''); = {""}
                    Some(_) if $regex.as_str().is_empty() => {
                        $list_builder.values().append_value("");
                        $list_builder.append(true);
                    }
                    Some(value) => {
                        let locations =
                            capture_locations.get_or_insert_with(|| $regex.capture_locations());
                        match $regex.captures_read(locations, value) {
                            Some(_) => {
                                let mut groups = 0..locations.len();
                                if locations.len() > 1 {
                                    // Skip group 0 (the whole match) when explicit capture groups exist.
                                    groups.next();
                                }
                                let iter = groups.map(|group| locations.get(group));
                                for (start, end) in iter.flatten() {
                                    $list_builder.values().append_value(&value[start..end]);
                                }
                                $list_builder.append(true);
                            }
                            None => $list_builder.append(false),
                        }
                    }
                    None => $list_builder.append(false),
                }
                Ok(())
            })
            .collect::<Result<Vec<()>, ArrowError>>()?
    };
}

fn regexp_scalar_match<OffsetSize: OffsetSizeTrait>(
    array: &GenericStringArray<OffsetSize>,
    regex: &Regex,
) -> Result<ArrayRef, ArrowError> {
    let builder: GenericStringBuilder<OffsetSize> = GenericStringBuilder::with_capacity(0, 0);
    let mut list_builder = ListBuilder::new(builder);

    process_regexp_match!(array, regex, list_builder);

    Ok(Arc::new(list_builder.finish()))
}

fn regexp_scalar_match_utf8view(
    array: &StringViewArray,
    regex: &Regex,
) -> Result<ArrayRef, ArrowError> {
    let builder = StringViewBuilder::with_capacity(0);
    let mut list_builder = ListBuilder::new(builder);

    process_regexp_match!(array, regex, list_builder);

    Ok(Arc::new(list_builder.finish()))
}

/// Extract all groups matched by a regular expression for a given String array.
///
/// Modelled after the Postgres [regexp_match].
///
/// Returns a ListArray of [`GenericStringArray`] with each element containing the leftmost-first
/// match of the corresponding index in `regex_array` to string in `array`
///
/// If there is no match, the list element is NULL.
///
/// If a match is found, and the pattern contains no capturing parenthesized subexpressions,
/// then the list element is a single-element [`GenericStringArray`] containing the substring
/// matching the whole pattern.
///
/// If a match is found, and the pattern contains capturing parenthesized subexpressions, then the
/// list element is a [`GenericStringArray`] whose n'th element is the substring matching
/// the n'th capturing parenthesized subexpression of the pattern.
///
/// The flags parameter is an optional text string containing zero or more single-letter flags
/// that change the function's behavior.
///
/// # Errors
///
/// Returns [`ArrowError::InvalidArgumentError`] if:
///
/// * the data types of the arguments are unsupported or do not match
/// * only one of `regex_array` and `flags_array` is a scalar
/// * `regex_array` or `flags_array` is an array whose length differs from that of `array`
/// * a regular expression does not compile
///
/// # See Also
/// * [`regexp_is_match`] for matching (rather than extracting) a regular expression against an array of strings
///
/// [regexp_match]: https://www.postgresql.org/docs/current/functions-matching.html#FUNCTIONS-POSIX-REGEXP
pub fn regexp_match(
    array: &dyn Array,
    regex_array: &dyn Datum,
    flags_array: Option<&dyn Datum>,
) -> Result<ArrayRef, ArrowError> {
    let (rhs, is_rhs_scalar) = regex_array.get();

    if array.data_type() != rhs.data_type() {
        return Err(ArrowError::InvalidArgumentError(
            "regexp_match() requires both array and pattern to be either Utf8, Utf8View or LargeUtf8"
                .to_string(),
        ));
    }

    let (flags, is_flags_scalar) = match flags_array {
        Some(flags) => {
            let (flags, is_flags_scalar) = flags.get();
            (Some(flags), Some(is_flags_scalar))
        }
        None => (None, None),
    };

    if is_flags_scalar.is_some_and(|is_flags_scalar| is_rhs_scalar != is_flags_scalar) {
        return Err(ArrowError::InvalidArgumentError(
            "regexp_match() requires both pattern and flags to be either scalar or array"
                .to_string(),
        ));
    }

    if flags.is_some_and(|flags| rhs.data_type() != flags.data_type()) {
        return Err(ArrowError::InvalidArgumentError(
            "regexp_match() requires both pattern and flags to be either Utf8, Utf8View or LargeUtf8"
                .to_string(),
        ));
    }

    // Array patterns and flags are matched row by row with the input.
    if !is_rhs_scalar && rhs.len() != array.len() {
        return Err(ArrowError::InvalidArgumentError(
            "regexp_match() requires the pattern array to have the same length as the input array"
                .to_string(),
        ));
    }
    if !is_rhs_scalar && flags.is_some_and(|flags| flags.len() != array.len()) {
        return Err(ArrowError::InvalidArgumentError(
            "regexp_match() requires the flags array to have the same length as the input array"
                .to_string(),
        ));
    }

    if is_rhs_scalar {
        // Regex and flag is scalars
        let (regex, flag) = match rhs.data_type() {
            DataType::Utf8View => get_scalar_pattern_flag_utf8view(rhs, flags),
            DataType::Utf8 => get_scalar_pattern_flag::<i32>(rhs, flags),
            DataType::LargeUtf8 => get_scalar_pattern_flag::<i64>(rhs, flags),
            _ => {
                return Err(ArrowError::InvalidArgumentError(
                    "regexp_match() requires pattern to be either Utf8, Utf8View or LargeUtf8"
                        .to_string(),
                ));
            }
        };

        let Some(regex) = regex else {
            return Ok(new_null_array(
                &DataType::List(Arc::new(Field::new_list_field(
                    array.data_type().clone(),
                    true,
                ))),
                array.len(),
            ));
        };

        let pattern = if let Some(flag) = flag {
            format!("(?{flag}){regex}")
        } else {
            regex.to_string()
        };

        let re = Regex::new(pattern.as_str()).map_err(|e| {
            ArrowError::InvalidArgumentError(format!("Regular expression did not compile: {e:?}"))
        })?;

        match array.data_type() {
            DataType::Utf8View => regexp_scalar_match_utf8view(array.as_string_view(), &re),
            DataType::Utf8 => regexp_scalar_match(array.as_string::<i32>(), &re),
            DataType::LargeUtf8 => regexp_scalar_match(array.as_string::<i64>(), &re),
            _ => Err(ArrowError::InvalidArgumentError(
                "regexp_match() requires array to be either Utf8, Utf8View or LargeUtf8"
                    .to_string(),
            )),
        }
    } else {
        match array.data_type() {
            DataType::Utf8View => {
                let regex_array = rhs.as_string_view();
                let flags_array = flags.map(|flags| flags.as_string_view());
                regexp_array_match_utf8view(array.as_string_view(), regex_array, flags_array)
            }
            DataType::Utf8 => {
                let regex_array = rhs.as_string();
                let flags_array = flags.map(|flags| flags.as_string());
                regexp_array_match(array.as_string::<i32>(), regex_array, flags_array)
            }
            DataType::LargeUtf8 => {
                let regex_array = rhs.as_string();
                let flags_array = flags.map(|flags| flags.as_string());
                regexp_array_match(array.as_string::<i64>(), regex_array, flags_array)
            }
            _ => Err(ArrowError::InvalidArgumentError(
                "regexp_match() requires array to be either Utf8, Utf8View or LargeUtf8"
                    .to_string(),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    mod repeated_patterns;

    #[test]
    fn match_scalar_pattern_capture_groups() {
        macro_rules! check {
            ($array_type:ty, $builder_type:ty) => {{
                // "β" follows "aβ" to check that an optional group matched in
                // one row is not reported for the next row.
                let array = <$array_type>::from(vec![Some("aβ"), Some("β"), Some("none"), None]);
                let cases: [(&str, [Option<&[&str]>; 4]); 4] = [
                    // Optional groups that did not match are omitted.
                    ("(a)?(β)", [Some(&["a", "β"]), Some(&["β"]), None, None]),
                    // Without explicit groups, the whole match is returned.
                    ("β", [Some(&["β"]), Some(&["β"]), None, None]),
                    ("()", [Some(&[""]), Some(&[""]), Some(&[""]), None]),
                    ("", [Some(&[""]), Some(&[""]), Some(&[""]), None]),
                ];
                for (pattern, rows) in cases {
                    let mut expected = ListBuilder::new(<$builder_type>::new());
                    for row in rows {
                        match row {
                            Some(values) => {
                                for value in values {
                                    expected.values().append_value(value);
                                }
                                expected.append(true);
                            }
                            None => expected.append(false),
                        }
                    }
                    let expected = expected.finish();

                    let pattern_scalar = Scalar::new(<$array_type>::from(vec![pattern]));
                    let actual = regexp_match(&array, &pattern_scalar, None).unwrap();
                    assert_eq!(actual.as_list::<i32>(), &expected, "{pattern}");
                }
            }};
        }
        check!(StringArray, GenericStringBuilder<i32>);
        check!(LargeStringArray, GenericStringBuilder<i64>);
        check!(StringViewArray, StringViewBuilder);
    }

    macro_rules! test_match_single_group {
        ($test_name:ident, $values:expr, $patterns:expr, $arr_type:ty, $builder_type:ty, $expected:expr) => {
            #[test]
            fn $test_name() {
                let array: $arr_type = <$arr_type>::from($values);
                let pattern: $arr_type = <$arr_type>::from($patterns);

                let actual = regexp_match(&array, &pattern, None).unwrap();

                let elem_builder: $builder_type = <$builder_type>::new();
                let mut expected_builder = ListBuilder::new(elem_builder);

                for val in $expected {
                    match val {
                        Some(v) => {
                            expected_builder.values().append_value(v);
                            expected_builder.append(true);
                        }
                        None => expected_builder.append(false),
                    }
                }

                let expected = expected_builder.finish();
                let result = actual.as_any().downcast_ref::<ListArray>().unwrap();
                assert_eq!(&expected, result);
            }
        };
    }

    test_match_single_group!(
        match_single_group_string,
        vec![
            Some("abc-005-def"),
            Some("X-7-5"),
            Some("X545"),
            None,
            Some("foobarbequebaz"),
            Some("foobarbequebaz"),
        ],
        vec![
            r".*-(\d*)-.*",
            r".*-(\d*)-.*",
            r".*-(\d*)-.*",
            r".*-(\d*)-.*",
            r"(bar)(bequ1e)",
            ""
        ],
        StringArray,
        GenericStringBuilder<i32>,
        [Some("005"), Some("7"), None, None, None, Some("")]
    );
    test_match_single_group!(
        match_single_group_string_view,
        vec![
            Some("abc-005-def"),
            Some("X-7-5"),
            Some("X545"),
            None,
            Some("foobarbequebaz"),
            Some("foobarbequebaz"),
        ],
        vec![
            r".*-(\d*)-.*",
            r".*-(\d*)-.*",
            r".*-(\d*)-.*",
            r".*-(\d*)-.*",
            r"(bar)(bequ1e)",
            ""
        ],
        StringViewArray,
        StringViewBuilder,
        [Some("005"), Some("7"), None, None, None, Some("")]
    );

    macro_rules! test_match_single_group_with_flags {
        ($test_name:ident, $values:expr, $patterns:expr, $flags:expr, $array_type:ty, $builder_type:ty, $expected:expr) => {
            #[test]
            fn $test_name() {
                let array: $array_type = <$array_type>::from($values);
                let pattern: $array_type = <$array_type>::from($patterns);
                let flags: $array_type = <$array_type>::from($flags);

                let actual = regexp_match(&array, &pattern, Some(&flags)).unwrap();

                let elem_builder: $builder_type = <$builder_type>::new();
                let mut expected_builder = ListBuilder::new(elem_builder);

                for val in $expected {
                    match val {
                        Some(v) => {
                            expected_builder.values().append_value(v);
                            expected_builder.append(true);
                        }
                        None => {
                            expected_builder.append(false);
                        }
                    }
                }

                let expected = expected_builder.finish();
                let result = actual.as_any().downcast_ref::<ListArray>().unwrap();
                assert_eq!(&expected, result);
            }
        };
    }

    test_match_single_group_with_flags!(
        match_single_group_with_flags_string,
        vec![Some("abc-005-def"), Some("X-7-5"), Some("X545"), None],
        vec![r"x.*-(\d*)-.*"; 4],
        vec!["i"; 4],
        StringArray,
        GenericStringBuilder<i32>,
        [None, Some("7"), None, None]
    );
    test_match_single_group_with_flags!(
        match_single_group_with_flags_stringview,
        vec![Some("abc-005-def"), Some("X-7-5"), Some("X545"), None],
        vec![r"x.*-(\d*)-.*"; 4],
        vec!["i"; 4],
        StringViewArray,
        StringViewBuilder,
        [None, Some("7"), None, None]
    );

    macro_rules! test_match_scalar_pattern {
        ($test_name:ident, $values:expr, $pattern:expr, $flag:expr, $array_type:ty, $builder_type:ty, $expected:expr) => {
            #[test]
            fn $test_name() {
                let array: $array_type = <$array_type>::from($values);

                let pattern_scalar = Scalar::new(<$array_type>::from(vec![$pattern; 1]));
                let flag_scalar = Scalar::new(<$array_type>::from(vec![$flag; 1]));

                let actual = regexp_match(&array, &pattern_scalar, Some(&flag_scalar)).unwrap();

                let elem_builder: $builder_type = <$builder_type>::new();
                let mut expected_builder = ListBuilder::new(elem_builder);

                for val in $expected {
                    match val {
                        Some(v) => {
                            expected_builder.values().append_value(v);
                            expected_builder.append(true);
                        }
                        None => expected_builder.append(false),
                    }
                }

                let expected = expected_builder.finish();
                let result = actual.as_any().downcast_ref::<ListArray>().unwrap();
                assert_eq!(&expected, result);
            }
        };
    }

    test_match_scalar_pattern!(
        match_scalar_pattern_string_with_flags,
        vec![
            Some("abc-005-def"),
            Some("x-7-5"),
            Some("X-0-Y"),
            Some("X545"),
            None
        ],
        r"x.*-(\d*)-.*",
        Some("i"),
        StringArray,
        GenericStringBuilder<i32>,
        [None, Some("7"), Some("0"), None, None]
    );
    test_match_scalar_pattern!(
        match_scalar_pattern_stringview_with_flags,
        vec![
            Some("abc-005-def"),
            Some("x-7-5"),
            Some("X-0-Y"),
            Some("X545"),
            None
        ],
        r"x.*-(\d*)-.*",
        Some("i"),
        StringViewArray,
        StringViewBuilder,
        [None, Some("7"), Some("0"), None, None]
    );

    test_match_scalar_pattern!(
        match_scalar_pattern_string_no_flags,
        vec![
            Some("abc-005-def"),
            Some("x-7-5"),
            Some("X-0-Y"),
            Some("X545"),
            None
        ],
        r"x.*-(\d*)-.*",
        None::<&str>,
        StringArray,
        GenericStringBuilder<i32>,
        [None, Some("7"), None, None, None]
    );
    test_match_scalar_pattern!(
        match_scalar_pattern_stringview_no_flags,
        vec![
            Some("abc-005-def"),
            Some("x-7-5"),
            Some("X-0-Y"),
            Some("X545"),
            None
        ],
        r"x.*-(\d*)-.*",
        None::<&str>,
        StringViewArray,
        StringViewBuilder,
        [None, Some("7"), None, None, None]
    );

    macro_rules! test_match_scalar_no_pattern {
        ($test_name:ident, $values:expr, $array_type:ty, $pattern_type:expr, $builder_type:ty, $expected:expr) => {
            #[test]
            fn $test_name() {
                let array: $array_type = <$array_type>::from($values);
                let pattern = Scalar::new(new_null_array(&$pattern_type, 1));

                let actual = regexp_match(&array, &pattern, None).unwrap();

                let elem_builder: $builder_type = <$builder_type>::new();
                let mut expected_builder = ListBuilder::new(elem_builder);

                for val in $expected {
                    match val {
                        Some(v) => {
                            expected_builder.values().append_value(v);
                            expected_builder.append(true);
                        }
                        None => expected_builder.append(false),
                    }
                }

                let expected = expected_builder.finish();
                let result = actual.as_any().downcast_ref::<ListArray>().unwrap();
                assert_eq!(&expected, result);
            }
        };
    }

    test_match_scalar_no_pattern!(
        match_scalar_no_pattern_string,
        vec![Some("abc-005-def"), Some("X-7-5"), Some("X545"), None],
        StringArray,
        DataType::Utf8,
        GenericStringBuilder<i32>,
        [None::<&str>, None, None, None]
    );
    test_match_scalar_no_pattern!(
        match_scalar_no_pattern_stringview,
        vec![Some("abc-005-def"), Some("X-7-5"), Some("X545"), None],
        StringViewArray,
        DataType::Utf8View,
        StringViewBuilder,
        [None::<&str>, None, None, None]
    );

    macro_rules! test_match_single_group_not_skip {
        ($test_name:ident, $values:expr, $pattern:expr, $array_type:ty, $builder_type:ty, $expected:expr) => {
            #[test]
            fn $test_name() {
                let array: $array_type = <$array_type>::from($values);
                let pattern: $array_type = <$array_type>::from(vec![$pattern; array.len()]);

                let actual = regexp_match(&array, &pattern, None).unwrap();

                let elem_builder: $builder_type = <$builder_type>::new();
                let mut expected_builder = ListBuilder::new(elem_builder);

                for val in $expected {
                    match val {
                        Some(v) => {
                            expected_builder.values().append_value(v);
                            expected_builder.append(true);
                        }
                        None => expected_builder.append(false),
                    }
                }

                let expected = expected_builder.finish();
                let result = actual.as_any().downcast_ref::<ListArray>().unwrap();
                assert_eq!(&expected, result);
            }
        };
    }

    test_match_single_group_not_skip!(
        match_single_group_not_skip_string,
        vec![Some("foo"), Some("bar")],
        r"foo",
        StringArray,
        GenericStringBuilder<i32>,
        [Some("foo"), None]
    );
    test_match_single_group_not_skip!(
        match_single_group_not_skip_stringview,
        vec![Some("foo"), Some("bar")],
        r"foo",
        StringViewArray,
        StringViewBuilder,
        [Some("foo"), None]
    );

    macro_rules! test_flag_utf8 {
        ($test_name:ident, $left:expr, $right:expr, $op:expr, $expected:expr) => {
            #[test]
            fn $test_name() {
                let left = $left;
                let right = $right;
                let res = $op(&left, &right, None).unwrap();
                let expected = $expected;
                assert_eq!(expected.len(), res.len());
                for i in 0..res.len() {
                    let v = res.value(i);
                    assert_eq!(v, expected[i]);
                }
            }
        };
        ($test_name:ident, $left:expr, $right:expr, $flag:expr, $op:expr, $expected:expr) => {
            #[test]
            fn $test_name() {
                let left = $left;
                let right = $right;
                let flag = Some($flag);
                let res = $op(&left, &right, flag.as_ref()).unwrap();
                let expected = $expected;
                assert_eq!(expected.len(), res.len());
                for i in 0..res.len() {
                    let v = res.value(i);
                    assert_eq!(v, expected[i]);
                }
            }
        };
    }

    macro_rules! test_flag_utf8_scalar {
        ($test_name:ident, $left:expr, $right:expr, $op:expr, $expected:expr) => {
            #[test]
            fn $test_name() {
                let left = $left;
                let res = $op(&left, $right, None).unwrap();
                let expected = $expected;
                assert_eq!(expected.len(), res.len());
                for i in 0..res.len() {
                    let v = res.value(i);
                    assert_eq!(
                        v,
                        expected[i],
                        "unexpected result when comparing {} at position {} to {} ",
                        left.value(i),
                        i,
                        $right
                    );
                }
            }
        };
        ($test_name:ident, $left:expr, $right:expr, $flag:expr, $op:expr, $expected:expr) => {
            #[test]
            fn $test_name() {
                let left = $left;
                let flag = Some($flag);
                let res = $op(&left, $right, flag).unwrap();
                let expected = $expected;
                assert_eq!(expected.len(), res.len());
                for i in 0..res.len() {
                    let v = res.value(i);
                    assert_eq!(
                        v,
                        expected[i],
                        "unexpected result when comparing {} at position {} to {} ",
                        left.value(i),
                        i,
                        $right
                    );
                }
            }
        };
    }

    test_flag_utf8!(
        test_array_regexp_is_match_utf8,
        StringArray::from(vec!["arrow", "arrow", "arrow", "arrow", "arrow", "arrow"]),
        StringArray::from(vec!["^ar", "^AR", "ow$", "OW$", "foo", ""]),
        regexp_is_match::<StringArray, StringArray, StringArray>,
        [true, false, true, false, false, true]
    );
    test_flag_utf8!(
        test_array_regexp_is_match_utf8_insensitive,
        StringArray::from(vec!["arrow", "arrow", "arrow", "arrow", "arrow", "arrow"]),
        StringArray::from(vec!["^ar", "^AR", "ow$", "OW$", "foo", ""]),
        StringArray::from(vec!["i"; 6]),
        regexp_is_match,
        [true, true, true, true, false, true]
    );

    test_flag_utf8_scalar!(
        test_array_regexp_is_match_utf8_scalar,
        StringArray::from(vec!["arrow", "ARROW", "parquet", "PARQUET"]),
        "^ar",
        regexp_is_match_scalar,
        [true, false, false, false]
    );
    test_flag_utf8_scalar!(
        test_array_regexp_is_match_utf8_scalar_empty,
        StringArray::from(vec!["arrow", "ARROW", "parquet", "PARQUET"]),
        "",
        regexp_is_match_scalar,
        [true, true, true, true]
    );
    test_flag_utf8_scalar!(
        test_array_regexp_is_match_utf8_scalar_insensitive,
        StringArray::from(vec!["arrow", "ARROW", "parquet", "PARQUET"]),
        "^ar",
        "i",
        regexp_is_match_scalar,
        [true, true, false, false]
    );

    test_flag_utf8!(
        tes_array_regexp_is_match,
        StringViewArray::from(vec!["arrow", "arrow", "arrow", "arrow", "arrow", "arrow"]),
        StringViewArray::from(vec!["^ar", "^AR", "ow$", "OW$", "foo", ""]),
        regexp_is_match::<StringViewArray, StringViewArray, StringViewArray>,
        [true, false, true, false, false, true]
    );
    test_flag_utf8!(
        test_array_regexp_is_match_2,
        StringViewArray::from(vec!["arrow", "arrow", "arrow", "arrow", "arrow", "arrow"]),
        StringArray::from(vec!["^ar", "^AR", "ow$", "OW$", "foo", ""]),
        regexp_is_match::<StringViewArray, GenericStringArray<i32>, GenericStringArray<i32>>,
        [true, false, true, false, false, true]
    );
    test_flag_utf8!(
        test_array_regexp_is_match_insensitive,
        StringViewArray::from(vec![
            "Official Rust implementation of Apache Arrow",
            "apache/arrow-rs",
            "apache/arrow-rs",
            "parquet",
            "parquet",
            "row",
            "row",
        ]),
        StringViewArray::from(vec![
            ".*rust implement.*",
            "^ap",
            "^AP",
            "et$",
            "ET$",
            "foo",
            ""
        ]),
        StringViewArray::from(vec!["i"; 7]),
        regexp_is_match::<StringViewArray, StringViewArray, StringViewArray>,
        [true, true, true, true, true, false, true]
    );
    test_flag_utf8!(
        test_array_regexp_is_match_insensitive_2,
        LargeStringArray::from(vec!["arrow", "arrow", "arrow", "arrow", "arrow", "arrow"]),
        StringViewArray::from(vec!["^ar", "^AR", "ow$", "OW$", "foo", ""]),
        StringArray::from(vec!["i"; 6]),
        regexp_is_match::<GenericStringArray<i64>, StringViewArray, GenericStringArray<i32>>,
        [true, true, true, true, false, true]
    );

    test_flag_utf8_scalar!(
        test_array_regexp_is_match_scalar,
        StringViewArray::from(vec![
            "apache/arrow-rs",
            "APACHE/ARROW-RS",
            "parquet",
            "PARQUET",
        ]),
        "^ap",
        regexp_is_match_scalar::<StringViewArray>,
        [true, false, false, false]
    );
    test_flag_utf8_scalar!(
        test_array_regexp_is_match_scalar_empty,
        StringViewArray::from(vec![
            "apache/arrow-rs",
            "APACHE/ARROW-RS",
            "parquet",
            "PARQUET",
        ]),
        "",
        regexp_is_match_scalar::<StringViewArray>,
        [true, true, true, true]
    );
    test_flag_utf8_scalar!(
        test_array_regexp_is_match_scalar_insensitive,
        StringViewArray::from(vec![
            "apache/arrow-rs",
            "APACHE/ARROW-RS",
            "parquet",
            "PARQUET",
        ]),
        "^ap",
        "i",
        regexp_is_match_scalar::<StringViewArray>,
        [true, true, false, false]
    );

    #[test]
    fn test_regexp_match_invalid_arguments() {
        let array = StringArray::from(vec!["abc"]);
        let pattern = StringArray::new_scalar("a");
        let patterns = StringArray::from(vec!["a"]);
        let invalid = StringArray::new_scalar("(");
        let invalid_patterns = StringArray::from(vec!["("]);
        let large = LargeStringArray::new_scalar("a");

        let results = [
            regexp_match(&array, &large, None),
            regexp_match(&array, &pattern, Some(&patterns)),
            regexp_match(&array, &pattern, Some(&large)),
            regexp_match(&array, &invalid, None),
            regexp_match(&array, &invalid_patterns, None),
        ];
        for result in results {
            let err = result.unwrap_err();
            assert!(matches!(err, ArrowError::InvalidArgumentError(_)), "{err}");
        }
    }

    #[test]
    fn test_regexp_match_rejects_length_mismatch() {
        let array = StringArray::from(vec!["a", "b", "c"]);
        let patterns = StringArray::from(vec!["a", "b", "c"]);
        let short = StringArray::from(vec!["i"]);
        let long = StringArray::from(vec!["i", "i", "i", "i"]);

        for other in [&short, &long] {
            let err = regexp_match(&array, other, None).unwrap_err();
            assert_eq!(
                err.to_string(),
                "Invalid argument error: regexp_match() requires the pattern array to have the same length as the input array"
            );

            let err = regexp_match(&array, &patterns, Some(other)).unwrap_err();
            assert_eq!(
                err.to_string(),
                "Invalid argument error: regexp_match() requires the flags array to have the same length as the input array"
            );
        }
    }
}
