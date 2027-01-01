// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Checked calendar arithmetic for dates and datetimes.
use chrono::{DateTime, Days, Months, NaiveDate, TimeZone};
use std::cmp::Ordering;

/// Add the given number of months to the given date.
///
/// Returns `None` when it will result in overflow.
pub(crate) fn add_months_date(date: NaiveDate, months: i32) -> Option<NaiveDate> {
    match months.cmp(&0) {
        Ordering::Equal => Some(date),
        Ordering::Greater => date.checked_add_months(Months::new(months as u32)),
        Ordering::Less => date.checked_sub_months(Months::new(months.unsigned_abs())),
    }
}

/// Add the given number of months to the given datetime.
///
/// Returns `None` when it will result in overflow.
pub(crate) fn add_months_datetime<Tz: TimeZone>(
    dt: DateTime<Tz>,
    months: i32,
) -> Option<DateTime<Tz>> {
    match months.cmp(&0) {
        Ordering::Equal => Some(dt),
        Ordering::Greater => dt.checked_add_months(Months::new(months as u32)),
        Ordering::Less => dt.checked_sub_months(Months::new(months.unsigned_abs())),
    }
}

/// Add the given number of days to the given datetime.
///
/// Returns `None` when it will result in overflow.
pub(crate) fn add_days_datetime<Tz: TimeZone>(dt: DateTime<Tz>, days: i32) -> Option<DateTime<Tz>> {
    match days.cmp(&0) {
        Ordering::Equal => Some(dt),
        Ordering::Greater => dt.checked_add_days(Days::new(days as u64)),
        Ordering::Less => dt.checked_sub_days(Days::new(days.unsigned_abs() as u64)),
    }
}

/// Subtract the given number of months to the given datetime.
///
/// Returns `None` when it will result in overflow.
pub(crate) fn sub_months_datetime<Tz: TimeZone>(
    dt: DateTime<Tz>,
    months: i32,
) -> Option<DateTime<Tz>> {
    match months.cmp(&0) {
        Ordering::Equal => Some(dt),
        Ordering::Greater => dt.checked_sub_months(Months::new(months as u32)),
        Ordering::Less => dt.checked_add_months(Months::new(months.unsigned_abs())),
    }
}

/// Subtract the given number of days to the given datetime.
///
/// Returns `None` when it will result in overflow.
pub(crate) fn sub_days_datetime<Tz: TimeZone>(dt: DateTime<Tz>, days: i32) -> Option<DateTime<Tz>> {
    match days.cmp(&0) {
        Ordering::Equal => Some(dt),
        Ordering::Greater => dt.checked_sub_days(Days::new(days as u64)),
        Ordering::Less => dt.checked_add_days(Days::new(days.unsigned_abs() as u64)),
    }
}

#[cfg(test)]
mod tests {
    use chrono::{Datelike, NaiveDate};
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case::identity(0, 2001, 6)]
    #[case::next_month(1, 2001, 7)]
    #[case::previous_month(-1, 2001, 5)]
    #[case::next_year(12, 2002, 6)]
    #[case::previous_year(-12, 2000, 6)]
    #[case::forward_across_years(19, 2003, 1)]
    #[case::backward_across_years(-19, 1999, 11)]
    #[case::forward_over_a_century(100 * 12 + 7, 2102, 1)]
    #[case::backward_over_a_century(-(100 * 12 + 7), 1900, 11)]
    fn test_add_months_date_month_offset(
        #[case] months: i32,
        #[case] year: i32,
        #[case] month: u32,
    ) {
        // The 15th exists in every month, isolating month offsets from day clamping.
        let date = NaiveDate::from_ymd_opt(2001, 6, 15).unwrap();
        let expected = NaiveDate::from_ymd_opt(year, month, 15).unwrap();
        assert_eq!(
            add_months_date(date, months),
            Some(expected),
            "{date} shifted by {months} months"
        );
    }

    #[rstest]
    #[case::common_year(2023)]
    #[case::leap_year(2024)]
    fn test_add_months_date_day_clamping(#[case] year: i32) {
        for month in 1..=12 {
            // These days cover both unchanged dates and every possible month-end clamp.
            for day in 28..=31 {
                let Some(date) = NaiveDate::from_ymd_opt(year, month, day) else {
                    continue;
                };
                // Include century-spanning offsets with a nonzero remainder in months.
                for months in (-24..=24).chain([-1265, 1265]) {
                    let target = year * 12 + month as i32 - 1 + months;
                    let target_year = target.div_euclid(12);
                    let target_month = target.rem_euclid(12) as u32 + 1;
                    // Find the last valid day at or below the original day without
                    // using the month-shifting operations under test.
                    let expected = (1..=day)
                        .rev()
                        .find_map(|day| NaiveDate::from_ymd_opt(target_year, target_month, day))
                        .unwrap();
                    assert_eq!(
                        add_months_date(date, months),
                        Some(expected),
                        "{date} shifted by {months} months"
                    );
                }
            }
        }
    }

    #[rstest]
    #[case::minimum_offset(
        NaiveDate::from_ymd_opt(2001, 6, 15).unwrap(),
        i32::MIN,
        None,
    )]
    #[case::maximum_offset(
        NaiveDate::from_ymd_opt(2001, 6, 15).unwrap(),
        i32::MAX,
        None,
    )]
    #[case::identity_at_lower_bound(NaiveDate::MIN, 0, Some(NaiveDate::MIN))]
    #[case::identity_at_upper_bound(NaiveDate::MAX, 0, Some(NaiveDate::MAX))]
    #[case::move_inside_lower_bound(
        NaiveDate::MIN,
        1,
        Some(NaiveDate::from_ymd_opt(NaiveDate::MIN.year(), 2, 1).unwrap()),
    )]
    #[case::move_inside_upper_bound(
        NaiveDate::MAX,
        -1,
        Some(NaiveDate::from_ymd_opt(NaiveDate::MAX.year(), 11, 30).unwrap()),
    )]
    #[case::move_beyond_lower_bound(NaiveDate::MIN, -1, None)]
    #[case::move_beyond_upper_bound(NaiveDate::MAX, 1, None)]
    fn test_add_months_date_range_limits(
        #[case] date: NaiveDate,
        #[case] months: i32,
        #[case] expected: Option<NaiveDate>,
    ) {
        assert_eq!(
            add_months_date(date, months),
            expected,
            "{date} shifted by {months} months"
        );
    }
}
