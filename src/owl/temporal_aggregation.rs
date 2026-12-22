//! UTC buckets and incremental evaluation for calculated ontology properties.
//!
//! @story foundation:UserStory_1797955838984
//! @ac foundation:AcceptanceCriterion_1797955881481
//! @ac foundation:AcceptanceCriterion_1797955881524
//! @ac foundation:AcceptanceCriterion_1797955881541

use chrono::{DateTime, Datelike, Duration, Months, NaiveDate, TimeZone, Timelike, Utc};

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TemporalGranularity {
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Year,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TemporalWindow {
    Fixed {
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    },
    Relative {
        amount: u32,
        unit: RelativeWindowUnit,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RelativeWindowUnit {
    Minute,
    Hour,
    Day,
    Week,
    Year,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TemporalBucket {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub value: serde_json::Number,
}

pub fn serialize_buckets(buckets: &[TemporalBucket]) -> Result<String, String> {
    let values: Vec<_> = buckets
        .iter()
        .map(|bucket| {
            serde_json::json!({
                "start": bucket.start.to_rfc3339(),
                "end": bucket.end.to_rfc3339(),
                "value": bucket.value
            })
        })
        .collect();
    serde_json::to_string(&values)
        .map_err(|error| format!("failed to serialize temporal buckets: {error}"))
}

pub fn bucket_bounds(
    at: DateTime<Utc>,
    granularity: TemporalGranularity,
) -> Result<(DateTime<Utc>, DateTime<Utc>), String> {
    let date = at.date_naive();
    let start = match granularity {
        TemporalGranularity::Minute => at
            .with_second(0)
            .and_then(|v| v.with_nanosecond(0))
            .ok_or_else(|| "invalid minute boundary".to_owned())?,
        TemporalGranularity::Hour => at
            .with_minute(0)
            .and_then(|v| v.with_second(0))
            .and_then(|v| v.with_nanosecond(0))
            .ok_or_else(|| "invalid hour boundary".to_owned())?,
        TemporalGranularity::Day => Utc.from_utc_datetime(&date.and_hms_opt(0, 0, 0).unwrap()),
        TemporalGranularity::Week => {
            let monday = date
                .checked_sub_signed(Duration::days(date.weekday().num_days_from_monday() as i64))
                .ok_or("week outside calendar")?;
            Utc.from_utc_datetime(&monday.and_hms_opt(0, 0, 0).unwrap())
        }
        TemporalGranularity::Month => {
            let first = NaiveDate::from_ymd_opt(date.year(), date.month(), 1)
                .ok_or_else(|| "invalid month boundary".to_owned())?;
            Utc.from_utc_datetime(&first.and_hms_opt(0, 0, 0).unwrap())
        }
        TemporalGranularity::Year => {
            let first = NaiveDate::from_ymd_opt(date.year(), 1, 1)
                .ok_or_else(|| "invalid year boundary".to_owned())?;
            Utc.from_utc_datetime(&first.and_hms_opt(0, 0, 0).unwrap())
        }
    };
    let end = match granularity {
        TemporalGranularity::Minute => start
            .checked_add_signed(Duration::minutes(1))
            .ok_or("bucket outside calendar")?,
        TemporalGranularity::Hour => start
            .checked_add_signed(Duration::hours(1))
            .ok_or("bucket outside calendar")?,
        TemporalGranularity::Day => start
            .checked_add_signed(Duration::days(1))
            .ok_or("bucket outside calendar")?,
        TemporalGranularity::Week => start
            .checked_add_signed(Duration::weeks(1))
            .ok_or("bucket outside calendar")?,
        TemporalGranularity::Month => {
            let d = start.date_naive();
            let (year, month) = if d.month() == 12 {
                (d.year() + 1, 1)
            } else {
                (d.year(), d.month() + 1)
            };
            Utc.from_utc_datetime(
                &NaiveDate::from_ymd_opt(year, month, 1)
                    .ok_or_else(|| "invalid next month boundary".to_owned())?
                    .and_hms_opt(0, 0, 0)
                    .unwrap(),
            )
        }
        TemporalGranularity::Year => {
            let next = NaiveDate::from_ymd_opt(start.year() + 1, 1, 1)
                .ok_or_else(|| "invalid next year boundary".to_owned())?;
            Utc.from_utc_datetime(&next.and_hms_opt(0, 0, 0).unwrap())
        }
    };
    Ok((start, end))
}

pub fn fixed_window_buckets(
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    granularity: TemporalGranularity,
) -> Result<Vec<TemporalBucket>, String> {
    if end <= start {
        return Err("fixed temporal window must have end after start".into());
    }
    let (mut cursor, _) = bucket_bounds(start, granularity)?;
    let mut buckets = Vec::new();
    while cursor < end {
        let (_, bucket_end) = bucket_bounds(cursor, granularity)?;
        buckets.push(TemporalBucket {
            start: cursor,
            end: bucket_end,
            value: 0.into(),
        });
        if bucket_end <= cursor {
            return Err("temporal bucket failed to advance".into());
        }
        cursor = bucket_end;
    }
    Ok(buckets)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn buckets_align_to_utc_and_monday_week_start() {
        let at = Utc.with_ymd_and_hms(2026, 12, 22, 12, 34, 56).unwrap();
        let (minute, minute_end) = bucket_bounds(at, TemporalGranularity::Minute).unwrap();
        assert_eq!(
            minute,
            Utc.with_ymd_and_hms(2026, 12, 22, 12, 34, 0).unwrap()
        );
        assert_eq!(
            minute_end,
            Utc.with_ymd_and_hms(2026, 12, 22, 12, 35, 0).unwrap()
        );
        let (week, _) = bucket_bounds(at, TemporalGranularity::Week).unwrap();
        assert_eq!(week, Utc.with_ymd_and_hms(2026, 12, 21, 0, 0, 0).unwrap());
    }

    #[test]
    fn fixed_range_emits_zero_buckets_in_chronological_order() {
        let start = Utc.with_ymd_and_hms(2026, 12, 22, 12, 0, 0).unwrap();
        let end = start + Duration::minutes(3);
        let buckets = fixed_window_buckets(start, end, TemporalGranularity::Minute).unwrap();
        assert_eq!(buckets.len(), 3);
        assert!(buckets
            .iter()
            .all(|bucket| bucket.value == serde_json::Number::from(0)));
        assert_eq!(buckets[0].end, buckets[1].start);
        assert_eq!(buckets[1].end, buckets[2].start);
    }

    #[test]
    fn invalid_fixed_range_is_rejected() {
        let at = Utc.with_ymd_and_hms(2026, 12, 22, 12, 0, 0).unwrap();
        assert!(fixed_window_buckets(at, at, TemporalGranularity::Minute).is_err());
    }
}

// The outer object is a typed extension of the existing aggregation string.
// The expression retains the same relation direction and COUNT filters.
use super::aggregation::{
    aggregation_filter_result, aggregation_object_matches, AggregationCall, AggregationFunc,
};
use super::{entity_predicate_values_as_of, Connection};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone)]
pub struct TemporalAggregationSpec {
    pub expression: String,
    pub timestamp_property: String,
    pub granularity: TemporalGranularity,
    pub window: TemporalWindow,
}

fn utc(s: &str) -> Result<DateTime<Utc>, String> {
    DateTime::parse_from_rfc3339(s)
        .map(|t| t.to_utc())
        .map_err(|_| "Expected an RFC3339 dateTime with timezone".into())
}

impl TemporalAggregationSpec {
    pub fn parse(input: &str) -> Result<Self, String> {
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        struct Config {
            expression: String,
            timestamp_property: String,
            granularity: TemporalGranularity,
            window: Window,
        }
        #[derive(serde::Deserialize)]
        #[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
        enum Window {
            Fixed {
                start: String,
                end: String,
            },
            Relative {
                amount: u32,
                unit: RelativeWindowUnit,
            },
        }
        let conf: Config = serde_json::from_str(input)
            .map_err(|e| format!("Invalid temporal aggregation: {e}"))?;
        if conf.expression.trim_start().starts_with('{') || !conf.timestamp_property.contains(':') {
            return Err(
                "Expected a scalar aggregation expression and timestampProperty IRI".into(),
            );
        }
        let window = match conf.window {
            Window::Fixed { start, end } => TemporalWindow::Fixed {
                start: utc(&start)?,
                end: utc(&end)?,
            },
            Window::Relative { amount, unit } => TemporalWindow::Relative { amount, unit },
        };
        let (start, end) = window.range(Utc::now())?;
        bucket_bounds(start, conf.granularity)?;
        bucket_bounds(end, conf.granularity)?;
        Ok(Self {
            expression: conf.expression,
            timestamp_property: conf.timestamp_property,
            granularity: conf.granularity,
            window,
        })
    }
}

impl TemporalWindow {
    fn range(&self, now: DateTime<Utc>) -> Result<(DateTime<Utc>, DateTime<Utc>), String> {
        let (start, end) = match *self {
            Self::Fixed { start, end } => (start, end),
            Self::Relative { amount, unit } => {
                use RelativeWindowUnit::*;
                let n = i64::from(amount);
                let start = match unit {
                    Year => amount
                        .checked_mul(12)
                        .and_then(|m| now.checked_sub_months(Months::new(m))),
                    _ => match unit {
                        Minute => Duration::try_minutes(n),
                        Hour => Duration::try_hours(n),
                        Day => Duration::try_days(n),
                        Week => Duration::try_weeks(n),
                        Year => unreachable!(),
                    }
                    .and_then(|d| now.checked_sub_signed(d)),
                }
                .ok_or("Relative window outside supported UTC calendar")?;
                (start, now)
            }
        };
        if end <= start {
            return Err("Temporal window must have positive duration".into());
        }
        Ok((start, end))
    }
    // The left edge is inclusive. Wake just after a timestamp leaves it.
    fn expiration(&self, at: DateTime<Utc>, now: DateTime<Utc>) -> Result<DateTime<Utc>, String> {
        let start = self.range(now)?.0;
        let expiry = match *self {
            Self::Relative {
                amount,
                unit: RelativeWindowUnit::Year,
            } => {
                // Calendar subtraction clamps Feb 29. For a leap-day source in
                // a non-leap target year the next representable cutoff is Mar 1.
                let shifted = at
                    .checked_add_months(Months::new(amount * 12))
                    .ok_or("Expiry outside calendar")?;
                if at.day() != shifted.day() {
                    bucket_bounds(shifted, TemporalGranularity::Day)?.1
                } else {
                    shifted
                }
            }
            _ => at
                .checked_add_signed(now - start)
                .ok_or("Expiry outside calendar")?,
        };
        expiry
            .checked_add_signed(Duration::milliseconds(1))
            .ok_or_else(|| "Expiry outside calendar".into())
    }
}

#[derive(Debug)]
pub struct TemporalResult {
    pub json: String,
    pub next_wake: Option<DateTime<Utc>>,
    pub refreshed_buckets: usize,
}
pub struct PreviousSeries<'a> {
    pub json: &'a str,
    pub processed_through: i64,
    pub as_of: DateTime<Utc>,
}

fn read_buckets(s: &str) -> Result<BTreeMap<DateTime<Utc>, serde_json::Number>, String> {
    #[derive(serde::Deserialize)]
    struct Stored {
        start: String,
        value: serde_json::Number,
    }
    serde_json::from_str::<Vec<Stored>>(s)
        .map_err(|e| e.to_string())?
        .into_iter()
        .map(|v| Ok((utc(&v.start)?, v.value)))
        .collect()
}

impl AggregationCall {
    pub fn temporal_predicates(&self) -> Vec<String> {
        let mut predicates = vec![self.source_prop.clone()];
        predicates.extend(self.sub_prop.iter().cloned());
        predicates.extend(self.filters.iter().map(|f| f.property_iri.clone()));
        if let Some(spec) = &self.temporal {
            predicates.push(spec.timestamp_property.clone());
        }
        predicates.sort();
        predicates.dedup();
        predicates
    }
}

fn changed_buckets(
    conn: &Connection,
    owner: &str,
    call: &AggregationCall,
    spec: &TemporalAggregationSpec,
    inverse: bool,
    mut after: i64,
    snapshot: i64,
) -> Result<BTreeSet<DateTime<Utc>>, String> {
    let predicates = call.temporal_predicates();
    let mut affected = BTreeSet::new();
    while after < snapshot {
        let page = super::replay_predicate_value_deltas(
            conn,
            &predicates,
            after,
            Some(snapshot),
            500,
            50_000,
        )
        .map_err(|e| e.to_string())?;
        for transaction in page.transactions {
            let mut touched = BTreeSet::new();
            for change in transaction.changes {
                if change.predicate != call.source_prop || inverse {
                    touched.insert(change.subject);
                } else if change.subject == owner {
                    touched.extend(
                        change
                            .added
                            .iter()
                            .chain(&change.removed)
                            .filter_map(|o| o.as_iri().map(str::to_string)),
                    );
                }
            }
            for child in touched {
                for tx in [transaction.tx - 1, transaction.tx] {
                    let (subject, object) = if inverse {
                        (child.as_str(), owner)
                    } else {
                        (owner, child.as_str())
                    };
                    if !entity_predicate_values_as_of(conn, subject, &call.source_prop, tx)
                        .map_err(|e| e.to_string())?
                        .iter()
                        .any(|t| t.object.as_iri() == Some(object))
                    {
                        continue;
                    }
                    for fact in
                        entity_predicate_values_as_of(conn, &child, &spec.timestamp_property, tx)
                            .map_err(|e| e.to_string())?
                    {
                        if fact.object.datatype() == Some("xsd:dateTime") {
                            if let Some(at) = fact.object.as_literal().and_then(|v| utc(&v).ok()) {
                                affected.insert(bucket_bounds(at, spec.granularity)?.0);
                            }
                        }
                    }
                }
            }
        }
        after = page.processed_through_tx;
    }
    Ok(affected)
}

fn aggregate(
    func: AggregationFunc,
    values: &[serde_json::Number],
) -> Result<serde_json::Number, String> {
    use AggregationFunc::*;
    if values.is_empty() || func == Count {
        return Ok(values.len().into());
    }
    if values.iter().all(|v| v.is_i64()) && func != Avg {
        let mut ints = values.iter().map(|n| n.as_i64().unwrap());
        let result = match func {
            Min => ints.min(),
            Max => ints.max(),
            Sum => ints.try_fold(0_i64, |a, n| a.checked_add(n)),
            _ => unreachable!(),
        };
        return result
            .map(Into::into)
            .ok_or_else(|| "Integer bucket sum overflow".into());
    }
    let numbers = values.iter().map(|v| v.as_f64().unwrap());
    let number = match func {
        Sum => numbers.sum(),
        Avg => numbers.sum::<f64>() / values.len() as f64,
        Min => numbers.fold(f64::INFINITY, f64::min),
        Max => numbers.fold(f64::NEG_INFINITY, f64::max),
        Count => unreachable!(),
    };
    super::formula::format_calculated_number(number)
        .parse()
        .map_err(|_| "Non-finite temporal value".into())
}

fn read_bucket(
    conn: &Connection,
    owner: &str,
    call: &AggregationCall,
    spec: &TemporalAggregationSpec,
    inverse: bool,
    from: DateTime<Utc>,
    until: DateTime<Utc>,
    now: DateTime<Utc>,
    wake: &mut Option<DateTime<Utc>>,
) -> Result<serde_json::Number, String> {
    // EAVTO stores timestamps as UTC RFC3339. Bound the indexed lookup by
    // seconds, then compare parsed instants to honor fractional endpoints.
    let mut stmt = conn.prepare_cached(
        "SELECT t.subject,t.object_value FROM triples t
         WHERE t.predicate=?1 AND t.object IS NULL AND t.object_datatype='xsd:dateTime'
           AND t.object_value>=?2 AND t.object_value<?3 AND t.is_current=1 AND t.retracted=0
           AND EXISTS (SELECT 1 FROM triples r WHERE r.predicate=?4 AND r.subject=CASE WHEN ?5 THEN t.subject ELSE ?6 END
             AND r.object=CASE WHEN ?5 THEN ?6 ELSE t.subject END AND r.is_current=1 AND r.retracted=0)
         ORDER BY t.object_value,t.subject"
    ).map_err(|e| e.to_string())?;
    let until_second = if until.nanosecond() == 0 {
        until
    } else {
        until
            .checked_add_signed(Duration::seconds(1))
            .ok_or("Timestamp outside calendar")?
    };
    let mut rows = stmt
        .query(rusqlite::params![
            spec.timestamp_property,
            from.format("%Y-%m-%dT%H:%M:%S").to_string(),
            until_second.format("%Y-%m-%dT%H:%M:%S").to_string(),
            call.source_prop,
            inverse,
            owner
        ])
        .map_err(|e| e.to_string())?;
    let mut values = Vec::new();
    let mut seen = BTreeSet::new();
    while let Some(row) = rows.next().map_err(|e| e.to_string())? {
        let child: String = row.get(0).map_err(|e| e.to_string())?;
        let stamp: String = row.get(1).map_err(|e| e.to_string())?;
        let Ok(at) = utc(&stamp) else { continue };
        if at < from || at >= until || !seen.insert(child.clone()) {
            continue;
        }
        if let Some(next) = wake {
            if at >= now {
                *next = (*next).min(
                    at.checked_add_signed(Duration::milliseconds(1))
                        .ok_or("Timestamp outside calendar")?,
                );
                continue;
            }
            *next = (*next).min(spec.window.expiration(at, now)?);
        }
        let current = |predicate: &str| {
            crate::eavto::query::get_by_entity_predicate_internal(conn, &child, predicate, false)
                .map(|r| r.triples)
                .map_err(|e| e.to_string())
        };
        let mut eligible = true;
        for f in &call.filters {
            let facts = current(&f.property_iri)?;
            if !aggregation_filter_result(
                f,
                !facts.is_empty(),
                facts.iter().any(|t| {
                    aggregation_object_matches(&t.object, f.value.as_deref().unwrap_or_default())
                }),
            ) {
                eligible = false;
                break;
            }
        }
        if !eligible {
            continue;
        }
        let value = if let Some(sub) = &call.sub_prop {
            let Some(raw) = current(sub)?.first().and_then(|v| v.object.as_literal()) else {
                continue;
            };
            raw.parse::<serde_json::Number>().or_else(|_| {
                raw.parse::<f64>()
                    .ok()
                    .and_then(serde_json::Number::from_f64)
                    .ok_or("Invalid temporal numeric input")
            })?
        } else {
            1.into()
        };
        values.push(value);
    }
    aggregate(call.func, &values)
}

/// Evaluate within the caller's read snapshot. Reuse untouched buckets and
/// recompute only intervals affected by changed source facts or moving edges.
/// Replacing a touched bucket from its current facts also handles removal of
/// an extremum and replay of a transaction that was already applied.
pub fn evaluate_temporal(
    conn: &Connection,
    owner: &str,
    call: &AggregationCall,
    now: DateTime<Utc>,
    snapshot: i64,
    previous: Option<PreviousSeries<'_>>,
) -> Result<TemporalResult, String> {
    let spec = call
        .temporal
        .as_ref()
        .ok_or("Expected temporal aggregation")?;
    let (from, to) = spec.window.range(now)?;
    let mut buckets = fixed_window_buckets(from, to, spec.granularity)?;
    let inverse = super::aggregation::is_inverse_navigation(conn, owner, &call.source_prop);
    let mut changed = BTreeSet::new();
    let mut prior = BTreeMap::new();
    if let Some(previous) = previous {
        prior = read_buckets(previous.json)?;
        changed = changed_buckets(
            conn,
            owner,
            call,
            spec,
            inverse,
            previous.processed_through,
            snapshot,
        )?;
        if matches!(spec.window, TemporalWindow::Relative { .. }) {
            let (old_start, old_end) = spec.window.range(previous.as_of)?;
            for edge in [old_start, old_end, from, to] {
                changed.insert(bucket_bounds(edge, spec.granularity)?.0);
            }
        }
    }
    let moving = matches!(spec.window, TemporalWindow::Relative { .. });
    let mut next_wake = None;
    if moving {
        let (now_bucket, next) = bucket_bounds(now, spec.granularity)?;
        let left = spec
            .window
            .expiration(bucket_bounds(from, spec.granularity)?.1, now)?;
        // When now is exactly aligned, the new bucket starts a tick later
        // because the right endpoint is exclusive.
        next_wake = Some(if now == now_bucket {
            now + Duration::milliseconds(1)
        } else {
            next.min(left)
        });
    }
    let mut refreshed_buckets = 0;
    for bucket in &mut buckets {
        if let Some(value) = prior
            .remove(&bucket.start)
            .filter(|_| !changed.contains(&bucket.start))
        {
            bucket.value = value;
        } else {
            let until = if moving {
                bucket.end
            } else {
                bucket.end.min(to)
            };
            bucket.value = read_bucket(
                conn,
                owner,
                call,
                spec,
                inverse,
                bucket.start.max(from),
                until,
                now,
                &mut next_wake,
            )?;
            refreshed_buckets += 1;
        }
    }
    Ok(TemporalResult {
        json: serialize_buckets(&buckets)?,
        next_wake,
        refreshed_buckets,
    })
}

#[cfg(test)]
mod temporal_aggregation_tests {
    use super::*;
    use crate::owl::{aggregation::parse_aggregation_call, assert_raw_triples, Object, Triple};
    use serde_json::{json, Value};
    fn time(s: &str) -> DateTime<Utc> {
        utc(s).unwrap()
    }
    fn spec(expr: &str, window: Value, gran: &str) -> Result<AggregationCall, String> {
        parse_aggregation_call(&json!({"expression":expr,"timestampProperty":"p:at","granularity":gran,"window":window}).to_string())
    }
    fn configured(expr: &str) -> AggregationCall {
        spec(
            expr,
            json!({"type":"fixed","start":"2026-12-22T12:00:15Z","end":"2026-12-22T12:04:30Z"}),
            "minute",
        )
        .unwrap()
    }
    fn relative(amount: u32, unit: &str) -> Value {
        json!({"type":"relative","unit":unit,"amount":amount})
    }

    #[test]
    fn temporal_aggregation_calendar_units_and_invalid_specs() {
        let now = time("2024-02-29T12:34:56Z");
        for (gran, bound) in [
            ("minute", "2024-02-29T12:35:00Z"),
            ("hour", "2024-02-29T13:00:00Z"),
            ("day", "2024-03-01T00:00:00Z"),
            ("week", "2024-03-04T00:00:00Z"),
            ("month", "2024-03-01T00:00:00Z"),
            ("year", "2025-01-01T00:00:00Z"),
        ] {
            let s = spec("COUNT({{p:items}})", relative(1, "year"), gran)
                .unwrap()
                .temporal
                .unwrap();
            assert_eq!(bucket_bounds(now, s.granularity).unwrap().1, time(bound));
            assert_eq!(s.window.range(now).unwrap().0, time("2023-02-28T12:34:56Z"));
        }
        for unit in ["minute", "hour", "day", "week", "year"] {
            assert!(spec("COUNT({{p:items}})", relative(1, unit), "hour").is_ok());
        }
        for invalid in [
            relative(0, "hour"),
            relative(1, "month"),
            json!({"type":"relative","unit":"week"}),
            json!({"type":"fixed","start":"2025-01-02T00:00:00Z","end":"2025-01-01T00:00:00Z"}),
        ] {
            assert!(spec("COUNT({{p:items}})", invalid, "minute").is_err());
        }
        assert!(spec("COUNT({{p:items}})", relative(1, "hour"), "quarter").is_err());
        let big = serde_json::Number::from(9_007_199_254_740_993_i64);
        assert_eq!(
            aggregate(AggregationFunc::Sum, &[big.clone()]).unwrap(),
            big
        );
    }
    fn add(conn: &mut Connection, id: &str, stamp: &str, value: i64) -> i64 {
        assert_raw_triples(
            conn,
            &[
                Triple::new(id, "p:parent", Object::Iri("ex:owner".into())),
                Triple::new(id, "p:at", Object::DateTime(stamp.into())),
                Triple::new(id, "p:value", Object::Integer(value)),
            ],
            "test",
        )
        .unwrap()
    }
    fn db() -> Connection {
        let mut conn = crate::eavto::test_helpers::setup_test_db();
        assert_raw_triples(
            &mut conn,
            &[
                Triple::new("ex:owner", "rdf:type", Object::Iri("p:Parent".into())),
                Triple::new("p:parent", "rdfs:domain", Object::Iri("p:Child".into())),
            ],
            "test",
        )
        .unwrap();
        conn
    }
    fn series(
        conn: &Connection,
        call: &AggregationCall,
        now: DateTime<Utc>,
        previous: Option<PreviousSeries>,
    ) -> TemporalResult {
        evaluate_temporal(
            conn,
            "ex:owner",
            call,
            now,
            super::super::current_snapshot_tx(conn).unwrap(),
            previous,
        )
        .unwrap()
    }
    fn values(result: &TemporalResult) -> Vec<Value> {
        serde_json::from_str::<Vec<Value>>(&result.json)
            .unwrap()
            .into_iter()
            .map(|v| v["value"].clone())
            .collect()
    }
    #[test]
    fn temporal_aggregation_delta_move_and_retraction_match_rebuild() {
        let now = time("2026-12-22T12:06:00Z");
        let mut conn = db();
        add(&mut conn, "ex:early", "2026-12-22T12:00:14.999Z", 8);
        add(&mut conn, "ex:one", "2026-12-22T12:00:15Z", 3);
        add(&mut conn, "ex:two", "2026-12-22T12:00:25Z", 5);
        let tx = add(&mut conn, "ex:late", "2026-12-22T12:04:30Z", 9);
        for (expr, v) in [
            ("COUNT({{p:parent}})", 2),
            ("SUM({{p:parent}}.p:value)", 8),
            ("AVG({{p:parent}}.p:value)", 4),
            ("MIN({{p:parent}}.p:value)", 3),
            ("MAX({{p:parent}}.p:value)", 5),
        ] {
            let calc = series(&conn, &configured(expr), now, None);
            assert_eq!(
                values(&calc),
                vec![json!(v), json!(0), json!(0), json!(0), json!(0)]
            );
        }
        let call = configured("MAX({{p:parent}}.p:value)");
        let baseline = series(&conn, &call, now, None);
        let moved = add(&mut conn, "ex:two", "2026-12-22T12:03:00Z", 11);
        let previous = || PreviousSeries {
            json: &baseline.json,
            processed_through: tx,
            as_of: now,
        };
        let after = series(&conn, &call, now, Some(previous()));
        assert_eq!(after.refreshed_buckets, 2);
        assert_eq!(
            values(&after),
            vec![json!(3), json!(0), json!(0), json!(11), json!(0)]
        );
        assert_eq!(after.json, series(&conn, &call, now, Some(previous())).json);
        assert_raw_triples(
            &mut conn,
            &[Triple::new(
                "ex:two",
                "p:parent",
                Object::Iri("ex:other".into()),
            )],
            "test",
        )
        .unwrap();
        let removed = series(
            &conn,
            &call,
            now,
            Some(PreviousSeries {
                json: &after.json,
                processed_through: moved,
                as_of: now,
            }),
        );
        assert_eq!(removed.refreshed_buckets, 1);
        assert_eq!(removed.json, series(&conn, &call, now, None).json);
    }

    #[test]
    fn temporal_aggregation_relative_advances_without_writes() {
        let mut conn = db();
        let tx = add(&mut conn, "ex:one", "2026-12-22T12:00:45Z", 3);
        let call = spec("COUNT({{p:parent}})", relative(1, "hour"), "minute").unwrap();
        let now = time("2026-12-22T13:00:10Z");
        let first = series(&conn, &call, now, None);
        assert_eq!(values(&first)[0], json!(1));
        let due = first.next_wake.unwrap();
        assert_eq!(due, time("2026-12-22T13:00:45.001Z"));
        let after = series(
            &conn,
            &call,
            due,
            Some(PreviousSeries {
                json: &first.json,
                processed_through: tx,
                as_of: now,
            }),
        );
        assert_eq!(values(&after)[0], json!(0));
        assert!(after.refreshed_buckets <= 2);
    }
    #[test]
    fn temporal_aggregation_forward_count_filter_replays_only_affected_bucket() {
        let mut conn = db();
        let now = time("2026-12-22T13:00:00Z");
        let call = configured(
            r#"COUNT({{p:items}}) FILTER {"filters":[{"propertyIri":"p:state","operator":"eq","value":"ex:done"}]}"#,
        );
        let iri = |v: &str| Object::Iri(v.to_owned());
        let tx = assert_raw_triples(
            &mut conn,
            &[
                Triple::new("p:items", "rdfs:domain", iri("p:Parent")),
                Triple::new("ex:owner", "p:items", iri("ex:one")),
                Triple::new(
                    "ex:one",
                    "p:at",
                    Object::DateTime("2026-12-22T09:02:00-03:00".into()),
                ),
                Triple::new("ex:one", "p:state", iri("ex:pending")),
            ],
            "test",
        )
        .unwrap();
        let baseline = series(&conn, &call, now, None);
        assert_eq!(values(&baseline)[2], json!(0));
        assert_raw_triples(
            &mut conn,
            &[Triple::new("ex:one", "p:state", iri("ex:done"))],
            "test",
        )
        .unwrap();
        let result = series(
            &conn,
            &call,
            now,
            Some(PreviousSeries {
                json: &baseline.json,
                processed_through: tx,
                as_of: now,
            }),
        );
        assert_eq!(result.refreshed_buckets, 1);
        assert_eq!(values(&result)[2], json!(1));
        assert_eq!(result.json, series(&conn, &call, now, None).json);
    }
}
