use rusqlite::{params, Connection};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// At most two distinct values at the maximum recorded integer timestamp.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservationAggregate {
    pub max_timestamp: Option<i64>,
    pub values_at_max: Vec<String>,
    pub has_undated: bool,
    pub undated_values: Vec<String>,
}

#[derive(Clone, Copy)]
pub struct ObservationAggregateQuery<'a> {
    pub target_predicate: &'a str,
    pub other_target_predicates: &'a [&'a str],
    pub target_iri: &'a str,
    pub source_predicate: &'a str,
    pub source: &'a str,
    pub value_predicate: &'a str,
    pub timestamp_predicate: &'a str,
    /// Optional exact, functional source key; required when the target groups identities.
    pub source_key: Option<(&'a str, &'a str)>,
    pub snapshot_tx: i64,
}

const SQL: &str = "WITH members AS (
 SELECT DISTINCT r.subject FROM triples r INDEXED BY idx_pos
 WHERE r.predicate=?1 AND r.object=?2 AND r.object_type='iri' AND r.retracted=0 AND r.tx<=?9
 AND r.tx=(SELECT MAX(x.tx) FROM triples x WHERE x.subject=r.subject AND x.predicate=?1 AND x.tx<=?9)
), observations AS (
 SELECT m.subject,
 COUNT(DISTINCT CASE WHEN f.predicate IN (?1,?7,?8) AND f.object_type='iri' THEN f.predicate||char(0)||f.object END) target_count,
 MAX(CASE WHEN f.predicate IN (?1,?7,?8) AND f.object_type!='iri' THEN 1 ELSE 0 END) target_bad,
 COUNT(DISTINCT CASE WHEN f.predicate=?3 AND f.object_type='literal' AND f.object_datatype='xsd:string' AND trim(f.object_value)!='' THEN f.object_value END) source_count,
 MAX(CASE WHEN f.predicate=?3 AND (f.object_type!='literal' OR f.object_datatype!='xsd:string' OR trim(f.object_value)='') THEN 1 ELSE 0 END) source_bad,
 MAX(CASE WHEN f.predicate=?3 THEN f.object_value END) source,
 COUNT(DISTINCT CASE WHEN f.predicate=?5 AND f.object_type='literal' AND f.object_datatype='xsd:string' AND trim(f.object_value)!='' THEN f.object_value END) value_count,
 MAX(CASE WHEN f.predicate=?5 AND (f.object_type!='literal' OR f.object_datatype!='xsd:string' OR trim(f.object_value)='') THEN 1 ELSE 0 END) value_bad,
 MAX(CASE WHEN f.predicate=?5 THEN f.object_value END) value,
 COUNT(DISTINCT CASE WHEN f.predicate=?6 AND f.object_type='literal' AND f.object_datatype IN ('xsd:integer','xsd:int','xsd:long') AND f.object_integer IS NOT NULL THEN f.object_datatype||char(0)||CAST(f.object_integer AS TEXT) END) time_count,
 MAX(CASE WHEN f.predicate=?6 AND (f.object_type!='literal' OR f.object_datatype NOT IN ('xsd:integer','xsd:int','xsd:long') OR f.object_integer IS NULL) THEN 1 ELSE 0 END) time_bad,
 MAX(CASE WHEN f.predicate=?6 THEN f.object_integer END) timestamp
 ,COUNT(DISTINCT CASE WHEN f.predicate=?10 AND f.object_type='literal' AND f.object_datatype='xsd:string' AND trim(f.object_value)!='' THEN f.object_value END) key_count
 ,MAX(CASE WHEN f.predicate=?10 AND (f.object_type!='literal' OR f.object_datatype!='xsd:string' OR trim(f.object_value)='') THEN 1 ELSE 0 END) key_bad
 ,MAX(CASE WHEN f.predicate=?10 THEN f.object_value END) source_key
 FROM members m CROSS JOIN triples f INDEXED BY idx_spr
 WHERE f.subject=m.subject AND f.predicate IN (?1,?7,?8,?3,?5,?6,?10) AND f.retracted=0 AND f.tx<=?9
 AND f.tx=(SELECT MAX(x.tx) FROM triples x WHERE x.subject=f.subject AND x.predicate=f.predicate AND x.tx<=?9)
 GROUP BY m.subject
)
SELECT subject,target_count,target_bad,source_count,source_bad,source,value_count,value_bad,value,time_count,time_bad,timestamp,key_count,key_bad,source_key FROM observations WHERE ?4 IS NOT NULL AND (?11 IS NULL OR ?11 IS NOT NULL)";

fn aggregation_sql(keyed: bool) -> String {
    if !keyed {
        return SQL.to_string();
    }
    SQL.replacen("SELECT DISTINCT r.subject FROM triples r INDEXED BY idx_pos\n WHERE r.predicate=?1 AND r.object=?2 AND r.object_type='iri' AND r.retracted=0 AND r.tx<=?9\n AND r.tx=(SELECT MAX(x.tx) FROM triples x WHERE x.subject=r.subject AND x.predicate=?1 AND x.tx<=?9)",
    "SELECT DISTINCT r.subject FROM triples r INDEXED BY idx_pos\n WHERE r.predicate=?10 AND r.object IS NULL AND r.object_type='literal' AND r.object_value=?11 AND r.retracted=0 AND r.tx<=?9\n AND r.tx=(SELECT MAX(x.tx) FROM triples x WHERE x.subject=r.subject AND x.predicate=?10 AND x.tx<=?9)\n AND EXISTS(SELECT 1 FROM triples rel INDEXED BY idx_spr WHERE rel.subject=r.subject AND rel.predicate=?1 AND rel.object=?2 AND rel.object_type='iri' AND rel.retracted=0 AND rel.tx<=?9 AND rel.tx=(SELECT MAX(x.tx) FROM triples x WHERE x.subject=rel.subject AND x.predicate=?1 AND x.tx<=?9))",1)
}

/// Aggregate snapshot facts without materializing the observation collection in Rust.
/// The current sets for each field must be unambiguous; empty target is empty.
/// An exact source-key filter is mandatory when a target spans different keys.
pub fn aggregate_observations_as_of(
    conn: &Connection,
    q: &ObservationAggregateQuery<'_>,
) -> Result<ObservationAggregate> {
    let mut results = aggregate_for_sources(conn, q, &[q.source])?;
    Ok(results
        .remove(q.source)
        .expect("requested source is initialized"))
}

fn aggregate_for_sources(
    conn: &Connection,
    q: &ObservationAggregateQuery<'_>,
    sources: &[&str],
) -> Result<std::collections::BTreeMap<String, ObservationAggregate>> {
    if q.other_target_predicates.len() > 2
        || q.target_predicate.is_empty()
        || q.target_iri.is_empty()
        || q.source_predicate.is_empty()
        || q.source.is_empty()
        || q.value_predicate.is_empty()
        || q.timestamp_predicate.is_empty()
        || q.snapshot_tx < 0
        || q.snapshot_tx > super::current_snapshot_tx(conn)?
    {
        return Err("invalid observation aggregation arguments".into());
    }
    let mut predicates = vec![
        q.target_predicate,
        q.source_predicate,
        q.value_predicate,
        q.timestamp_predicate,
    ];
    predicates.extend_from_slice(q.other_target_predicates);
    if let Some((predicate, value)) = q.source_key {
        if value.trim().is_empty() {
            return Err("source key must not be empty".into());
        }
        predicates.push(predicate);
    }
    let unique: std::collections::HashSet<_> = predicates.iter().copied().collect();
    if unique.len() != predicates.len() || predicates.iter().any(|s| s.is_empty()) {
        return Err("observation aggregation predicates must be distinct and nonempty".into());
    }
    let sql = aggregation_sql(q.source_key.is_some());
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query(params![
        q.target_predicate,
        q.target_iri,
        q.source_predicate,
        q.source,
        q.value_predicate,
        q.timestamp_predicate,
        q.other_target_predicates.first(),
        q.other_target_predicates.get(1),
        q.snapshot_tx,
        q.source_key.map(|(p, _)| p),
        q.source_key.map(|(_, v)| v)
    ])?;
    let mut results: std::collections::BTreeMap<String, ObservationAggregate> = sources
        .iter()
        .map(|source| {
            (
                (*source).to_string(),
                ObservationAggregate {
                    max_timestamp: None,
                    values_at_max: Vec::new(),
                    has_undated: false,
                    undated_values: Vec::new(),
                },
            )
        })
        .collect();
    while let Some(row) = rows.next()? {
        let target_count: i64 = row.get(1)?;
        let target_bad: i64 = row.get(2)?;
        let source_count: i64 = row.get(3)?;
        let source_bad: i64 = row.get(4)?;
        let value_count: i64 = row.get(6)?;
        let value_bad: i64 = row.get(7)?;
        let time_count: i64 = row.get(9)?;
        let time_bad: i64 = row.get(10)?;
        if target_count != 1 || target_bad != 0 || source_count != 1 || source_bad != 0 {
            return Err("invalid or ambiguous observation fields".into());
        }
        let source: String = row.get(5)?;
        let Some(result) = results.get_mut(&source) else {
            continue;
        };
        if let Some((_, expected)) = q.source_key {
            let key_count: i64 = row.get(12)?;
            let key_bad: i64 = row.get(13)?;
            if key_count != 1 || key_bad != 0 {
                return Err("invalid or ambiguous source key".into());
            }
            let actual: String = row.get(14)?;
            if actual != expected {
                continue;
            }
        }
        if value_count != 1 || value_bad != 0 || time_count > 1 || time_bad != 0 {
            return Err("invalid or ambiguous observation fields".into());
        }
        let value: String = row.get(8)?;
        let Some(timestamp): Option<i64> = row.get(11)? else {
            result.has_undated = true;
            if !result.undated_values.contains(&value) {
                result.undated_values.push(value);
                result.undated_values.sort();
                result.undated_values.truncate(2);
            }
            continue;
        };
        if result
            .max_timestamp
            .is_none_or(|current| timestamp > current)
        {
            result.max_timestamp = Some(timestamp);
            result.values_at_max.clear();
        }
        if result.max_timestamp == Some(timestamp) && !result.values_at_max.contains(&value) {
            result.values_at_max.push(value);
            result.values_at_max.sort();
            result.values_at_max.truncate(2);
        }
    }
    Ok(results)
}

/// Batch up to 250 target/source pairs across at most 50 distinct targets.
/// Sources for the same target and key share one indexed traversal.
pub fn aggregate_observations_batch_as_of(
    conn: &Connection,
    queries: &[ObservationAggregateQuery<'_>],
) -> Result<Vec<ObservationAggregate>> {
    if queries.len() > 250 {
        return Err("observation batch exceeds 250 target/source pairs".into());
    }
    let mut groups: Vec<Vec<usize>> = Vec::new();
    for (index, q) in queries.iter().enumerate() {
        if q.source.trim().is_empty() {
            return Err("source must not be empty".into());
        }
        if q.snapshot_tx != queries[0].snapshot_tx {
            return Err("observation batch requires one snapshot".into());
        }
        let group = groups.iter_mut().find(|g| {
            let a = &queries[g[0]];
            a.target_predicate == q.target_predicate
                && a.other_target_predicates == q.other_target_predicates
                && a.target_iri == q.target_iri
                && a.source_predicate == q.source_predicate
                && a.value_predicate == q.value_predicate
                && a.timestamp_predicate == q.timestamp_predicate
                && a.source_key == q.source_key
                && a.snapshot_tx == q.snapshot_tx
        });
        if let Some(group) = group {
            group.push(index);
        } else {
            groups.push(vec![index]);
        }
    }
    if groups.len() > 50 {
        return Err("observation batch exceeds 50 target groups".into());
    }
    let mut output: Vec<Option<ObservationAggregate>> = vec![None; queries.len()];
    for group in groups {
        let q = &queries[group[0]];
        let sources: Vec<_> = group.iter().map(|&index| queries[index].source).collect();
        let results = aggregate_for_sources(conn, q, &sources)?;
        for index in group {
            output[index] = results.get(queries[index].source).cloned();
        }
    }
    Ok(output
        .into_iter()
        .map(|item| item.expect("every query has a result"))
        .collect())
}

/// Per-item failures are isolated; inputs must share a snapshot. At most 50
/// distinct targets and 250 target/source requests are accepted.
pub fn aggregate_observations_batch_isolated_as_of(
    conn: &Connection,
    queries: &[ObservationAggregateQuery<'_>],
) -> Result<Vec<std::result::Result<ObservationAggregate, String>>> {
    if queries.len() > 250 {
        return Err("observation batch exceeds 250 requests".into());
    }
    if queries
        .iter()
        .any(|q| q.snapshot_tx != queries[0].snapshot_tx)
    {
        return Err("observation batch requires one snapshot".into());
    }
    let targets: std::collections::HashSet<_> = queries
        .iter()
        .map(|q| (q.target_predicate, q.target_iri))
        .collect();
    if targets.len() > 50 {
        return Err("observation batch exceeds 50 targets".into());
    }
    Ok(queries
        .iter()
        .map(|q| aggregate_observations_as_of(conn, q).map_err(|e| e.to_string()))
        .collect())
}

/// Diagnoses missing, invalid or multi-valued keys among observations directly
/// associated with one supplied target. Does not assign observations to people.
pub fn has_invalid_observation_keys_as_of(
    conn: &Connection,
    target_predicate: &str,
    target_iri: &str,
    key_predicate: &str,
    snapshot_tx: i64,
) -> Result<bool> {
    if conn.is_autocommit()
        || target_predicate.trim().is_empty()
        || target_iri.trim().is_empty()
        || key_predicate.trim().is_empty()
        || target_predicate == key_predicate
        || snapshot_tx < 0
        || snapshot_tx > super::current_snapshot_tx(conn)?
    {
        return Err("invalid observation key diagnostic arguments".into());
    }
    let sql="WITH members AS (SELECT DISTINCT r.subject FROM triples r INDEXED BY idx_pos WHERE r.predicate=?1 AND r.object=?2 AND r.object_type='iri' AND r.retracted=0 AND r.tx<=?4 AND r.tx=(SELECT MAX(x.tx) FROM triples x WHERE x.subject=r.subject AND x.predicate=?1 AND x.tx<=?4))
      SELECT EXISTS(SELECT m.subject FROM members m LEFT JOIN triples k INDEXED BY idx_spr ON k.subject=m.subject AND k.predicate=?3 AND k.retracted=0 AND k.tx=(SELECT MAX(x.tx) FROM triples x WHERE x.subject=m.subject AND x.predicate=?3 AND x.tx<=?4)
      GROUP BY m.subject HAVING COUNT(DISTINCT CASE WHEN k.object_type='literal' AND k.object_datatype='xsd:string' AND trim(k.object_value)!='' THEN k.object_value END)!=1 OR MAX(CASE WHEN k.tx IS NOT NULL AND (k.object_type!='literal' OR k.object_datatype!='xsd:string' OR trim(k.object_value)='') THEN 1 ELSE 0 END)!=0 LIMIT 1)";
    Ok(conn.query_row(
        sql,
        params![target_predicate, target_iri, key_predicate, snapshot_tx],
        |r| r.get(0),
    )?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eavto::{store, test_helpers::setup_test_db, Object, Triple};
    fn query(tx: i64) -> ObservationAggregateQuery<'static> {
        ObservationAggregateQuery {
            target_predicate: "t:target",
            other_target_predicates: &["t:other", "t:third"],
            target_iri: "t:person",
            source_predicate: "t:source",
            source: "profile",
            value_predicate: "t:value",
            timestamp_predicate: "t:time",
            source_key: None,
            snapshot_tx: tx,
        }
    }
    fn literal(v: &str) -> Object {
        Object::Literal {
            value: v.into(),
            datatype: Some("xsd:string".into()),
            language: None,
        }
    }
    fn add(conn: &mut Connection, subject: &str, value: &str, time: Option<i64>) {
        let mut triples = vec![
            Triple::new(subject, "t:target", Object::Iri("t:person".into())),
            Triple::new(subject, "t:source", literal("profile")),
            Triple::new(subject, "t:value", literal(value)),
        ];
        if let Some(t) = time {
            triples.push(Triple::new(subject, "t:time", Object::Integer(t)));
        }
        store::assert_triples(conn, &triples, "test").unwrap();
    }
    fn fixture() -> Connection {
        let conn = setup_test_db();
        conn.execute_batch(
            "CREATE INDEX idx_pos ON triples(predicate,object,object_value,subject,tx,origin_id)",
        )
        .unwrap();
        conn
    }
    #[test]
    fn ties_undated_snapshots_and_retraction() {
        let mut conn = fixture();
        let empty = super::super::current_snapshot_tx(&conn).unwrap();
        assert_eq!(
            aggregate_observations_as_of(&conn, &query(empty)).unwrap(),
            ObservationAggregate {
                max_timestamp: None,
                values_at_max: vec![],
                has_undated: false,
                undated_values: vec![]
            }
        );
        add(&mut conn, "t:a", "first", Some(9));
        add(&mut conn, "t:b", "alpha", Some(10));
        add(&mut conn, "t:c", "beta", Some(10));
        add(&mut conn, "t:d", "undated", None);
        let snapshot = super::super::current_snapshot_tx(&conn).unwrap();
        assert_eq!(
            aggregate_observations_as_of(&conn, &query(snapshot)).unwrap(),
            ObservationAggregate {
                max_timestamp: Some(10),
                values_at_max: vec!["alpha".into(), "beta".into()],
                has_undated: true,
                undated_values: vec!["undated".into()]
            }
        );
        store::retract_triples(
            &mut conn,
            &[Triple::new(
                "t:c",
                "t:target",
                Object::Iri("t:person".into()),
            )],
            "test",
        )
        .unwrap();
        assert_eq!(
            aggregate_observations_as_of(&conn, &query(snapshot))
                .unwrap()
                .values_at_max
                .len(),
            2
        );
        assert_eq!(
            aggregate_observations_as_of(
                &conn,
                &query(super::super::current_snapshot_tx(&conn).unwrap())
            )
            .unwrap()
            .values_at_max,
            vec!["alpha"]
        );
    }
    #[test]
    fn invalid_observation_fails_closed() {
        for bad in 0..5 {
            let mut conn = fixture();
            add(&mut conn, "t:a", "one", Some(1));
            let mutation = match bad {
                0 => vec![
                    Triple::new("t:a", "t:value", literal("one")),
                    Triple::new("t:a", "t:value", literal("two")),
                ],
                1 => vec![
                    Triple::new("t:a", "t:source", literal("profile")),
                    Triple::new("t:a", "t:source", literal("other")),
                ],
                2 => vec![
                    Triple::new("t:a", "t:time", Object::Integer(1)),
                    Triple::new("t:a", "t:time", Object::Integer(2)),
                ],
                3 => vec![Triple::new("t:a", "t:time", literal("invalid"))],
                _ => vec![Triple::new(
                    "t:a",
                    "t:other",
                    Object::Iri("t:another".into()),
                )],
            };
            store::assert_triples(&mut conn, &mutation, "test").unwrap();
            assert!(aggregate_observations_as_of(
                &conn,
                &query(super::super::current_snapshot_tx(&conn).unwrap())
            )
            .is_err());
        }
    }
    #[test]
    fn irrelevant_source_does_not_poison_other_sources() {
        let mut conn = fixture();
        add(&mut conn, "t:a", "good", Some(1));
        add(&mut conn, "t:b", "bad", Some(2));
        store::assert_triples(
            &mut conn,
            &[
                Triple::new("t:b", "t:source", literal("other")),
                Triple::new("t:b", "t:time", literal("invalid")),
            ],
            "test",
        )
        .unwrap();
        let result = aggregate_observations_as_of(
            &conn,
            &query(super::super::current_snapshot_tx(&conn).unwrap()),
        )
        .unwrap();
        assert_eq!(result.values_at_max, vec!["good"]);
        store::append_triples(
            &mut conn,
            &[Triple::new("t:b", "t:source", literal("profile"))],
            "test",
        )
        .unwrap();
        assert!(aggregate_observations_as_of(
            &conn,
            &query(super::super::current_snapshot_tx(&conn).unwrap())
        )
        .is_err());
    }
    #[test]
    fn undated_values_are_distinct_and_bounded() {
        let mut conn = fixture();
        add(&mut conn, "t:a", "second", None);
        add(&mut conn, "t:b", "first", None);
        add(&mut conn, "t:c", "second", None);
        add(&mut conn, "t:d", "third", None);
        let result = aggregate_observations_as_of(
            &conn,
            &query(super::super::current_snapshot_tx(&conn).unwrap()),
        )
        .unwrap();
        assert_eq!(result.max_timestamp, None);
        assert!(result.has_undated);
        assert_eq!(result.undated_values, vec!["first", "second"]);
    }
    #[test]
    fn batch_matches_individual_results_and_filters_source_key() {
        let mut conn = fixture();
        add(&mut conn, "t:a", "one", Some(1));
        add(&mut conn, "t:b", "two", Some(2));
        store::assert_triples(
            &mut conn,
            &[
                Triple::new("t:a", "t:key", literal("key-a")),
                Triple::new("t:b", "t:key", literal("key-b")),
            ],
            "test",
        )
        .unwrap();
        let snapshot = super::super::current_snapshot_tx(&conn).unwrap();
        let mut a = query(snapshot);
        a.source_key = Some(("t:key", "key-a"));
        let mut other = a;
        other.source = "other";
        let batch = aggregate_observations_batch_as_of(&conn, &[a, other, a]).unwrap();
        assert_eq!(batch[0], aggregate_observations_as_of(&conn, &a).unwrap());
        assert_eq!(batch[0].values_at_max, vec!["one"]);
        assert_eq!(batch[1].max_timestamp, None);
        assert_eq!(batch[2], batch[0]);
        let mut other_snapshot = a;
        other_snapshot.snapshot_tx = 0;
        assert!(aggregate_observations_batch_as_of(&conn, &[a, other_snapshot]).is_err());
        let oversized = vec![a; 251];
        assert!(aggregate_observations_batch_as_of(&conn, &oversized).is_err());
        store::append_triples(
            &mut conn,
            &[Triple::new("t:a", "t:key", literal("key-b"))],
            "test",
        )
        .unwrap();
        a.snapshot_tx = super::super::current_snapshot_tx(&conn).unwrap();
        assert!(aggregate_observations_as_of(&conn, &a).is_err());
    }
    #[test]
    fn keyed_lookup_does_not_use_values_from_other_keys() {
        let mut conn = fixture();
        add(&mut conn, "t:a", "good", Some(1));
        add(&mut conn, "t:b", "bad", Some(2));
        store::assert_triples(
            &mut conn,
            &[
                Triple::new("t:a", "t:key", literal("a")),
                Triple::new("t:b", "t:key", literal("b")),
                Triple::new("t:b", "t:time", literal("invalid")),
            ],
            "test",
        )
        .unwrap();
        let snapshot = super::super::current_snapshot_tx(&conn).unwrap();
        let mut q = query(snapshot);
        q.source_key = Some(("t:key", "a"));
        assert_eq!(
            aggregate_observations_as_of(&conn, &q)
                .unwrap()
                .values_at_max,
            vec!["good"]
        );
        q.source_key = Some(("t:key", "b"));
        assert!(aggregate_observations_as_of(&conn, &q).is_err());
        let b = q;
        let mut a = q;
        a.source_key = Some(("t:key", "a"));
        let batch = aggregate_observations_batch_isolated_as_of(&conn, &[a, b]).unwrap();
        assert_eq!(batch[0].as_ref().unwrap().values_at_max, vec!["good"]);
        assert!(batch[1].is_err());
    }
    #[test]
    fn keyed_lookup_plan_uses_exact_literal_index() {
        let conn = fixture();
        let sql = format!("EXPLAIN QUERY PLAN {}", aggregation_sql(true));
        let mut stmt = conn.prepare(&sql).unwrap();
        let plan: Vec<String> = stmt
            .query_map(
                params![
                    "t:target", "t:person", "t:source", "profile", "t:value", "t:time", "t:other",
                    "t:third", 0, "t:key", "a"
                ],
                |r| r.get(3),
            )
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert!(
            plan.iter()
                .any(|s| s.contains("idx_pos") && s.contains("object_value=?")),
            "{plan:?}"
        );
    }
    #[test]
    fn isolated_batch_keeps_valid_source_when_lower_source_is_bad() {
        let mut conn = fixture();
        add(&mut conn, "t:a", "good", Some(1));
        add(&mut conn, "t:b", "bad", Some(2));
        store::assert_triples(
            &mut conn,
            &[
                Triple::new("t:a", "t:key", literal("same")),
                Triple::new("t:b", "t:key", literal("same")),
                Triple::new("t:b", "t:source", literal("other")),
                Triple::new("t:b", "t:time", literal("invalid")),
            ],
            "test",
        )
        .unwrap();
        let tx = super::super::current_snapshot_tx(&conn).unwrap();
        let mut high = query(tx);
        high.source_key = Some(("t:key", "same"));
        let mut low = high;
        low.source = "other";
        let results = aggregate_observations_batch_isolated_as_of(&conn, &[high, low]).unwrap();
        assert_eq!(results[0].as_ref().unwrap().values_at_max, vec!["good"]);
        assert!(results[1].is_err());
    }
    #[test]
    fn diagnostic_marks_only_the_target_with_an_unattributed_key() {
        let mut conn = fixture();
        add(&mut conn, "t:a", "missing-key", None);
        store::assert_triples(
            &mut conn,
            &[
                Triple::new("t:b", "t:target", Object::Iri("t:other-session".into())),
                Triple::new("t:b", "t:key", literal("other-key")),
            ],
            "test",
        )
        .unwrap();
        let tx = super::super::current_snapshot_tx(&conn).unwrap();
        conn.execute_batch("BEGIN").unwrap();
        assert!(
            has_invalid_observation_keys_as_of(&conn, "t:target", "t:person", "t:key", tx).unwrap()
        );
        assert!(!has_invalid_observation_keys_as_of(
            &conn,
            "t:target",
            "t:other-session",
            "t:key",
            tx
        )
        .unwrap());
        conn.execute_batch("ROLLBACK").unwrap();
        store::assert_triples(
            &mut conn,
            &[
                Triple::new("t:a", "t:key", literal("one")),
                Triple::new("t:a", "t:key", literal("two")),
            ],
            "test",
        )
        .unwrap();
        let multi = super::super::current_snapshot_tx(&conn).unwrap();
        conn.execute_batch("BEGIN").unwrap();
        assert!(
            has_invalid_observation_keys_as_of(&conn, "t:target", "t:person", "t:key", multi)
                .unwrap()
        );
        conn.execute_batch("ROLLBACK").unwrap();
        store::assert_triples(
            &mut conn,
            &[Triple::new("t:a", "t:key", literal("one"))],
            "test",
        )
        .unwrap();
        let current = super::super::current_snapshot_tx(&conn).unwrap();
        conn.execute_batch("BEGIN").unwrap();
        assert!(!has_invalid_observation_keys_as_of(
            &conn, "t:target", "t:person", "t:key", current
        )
        .unwrap());
        assert!(
            has_invalid_observation_keys_as_of(&conn, "t:target", "t:person", "t:key", multi)
                .unwrap()
        );
        conn.execute_batch("ROLLBACK").unwrap();
    }
    #[test]
    fn snapshot_aggregation_work_stays_bounded_with_guard_index() {
        use rusqlite::StatementStatus;
        let mut conn = fixture();
        let mut facts = Vec::new();
        for i in 0..200 {
            let subject = format!("t:guard-plan-{i:04}");
            facts.push(Triple::new(&subject, "t:target", Object::Iri("t:person".into())));
            facts.push(Triple::new(&subject, "t:source", literal("profile")));
            facts.push(Triple::new(&subject, "t:value", literal("same")));
            facts.push(Triple::new(&subject, "t:time", Object::Integer(i)));
        }
        store::assert_triples(&mut conn, &facts, "fixture").unwrap();
        let snapshot = super::super::current_snapshot_tx(&conn).unwrap();
        conn.execute_batch("DROP INDEX IF EXISTS idx_predicate_tx_positive").unwrap();
        let measure = |conn: &Connection| {
            let mut stmt = conn.prepare(SQL).unwrap();
            let count = {
                let mut rows = stmt.query(params!["t:target", "t:person", "t:source", "profile", "t:value", "t:time", "t:other", "t:third", snapshot, Option::<&str>::None, Option::<&str>::None]).unwrap();
                let mut count = 0;
                while rows.next().unwrap().is_some() { count += 1; }
                count
            };
            (count, stmt.get_status(StatementStatus::VmStep))
        };
        let before = measure(&conn);
        conn.execute_batch("CREATE INDEX idx_predicate_tx_positive ON triples(predicate,tx) WHERE tx > 0").unwrap();
        let after = measure(&conn);
        eprintln!("observation aggregation without/with guard index: {before:?} / {after:?}");
        assert_eq!(before.0, after.0);
        assert!(after.1 <= before.1 * 2, "guard index increased unrelated aggregation work: {before:?} -> {after:?}");
    }

    #[test]
    fn aggregation_uses_relation_index_at_scale() {
        let mut conn = fixture();
        let mut triples = Vec::new();
        for i in 0..2000 {
            let subject = format!("t:item-{i:05}");
            triples.push(Triple::new(
                &subject,
                "t:target",
                Object::Iri(if i < 1000 { "t:person" } else { "t:else" }.into()),
            ));
            triples.push(Triple::new(&subject, "t:source", literal("profile")));
            triples.push(Triple::new(&subject, "t:value", literal("same")));
            triples.push(Triple::new(&subject, "t:time", Object::Integer(i)));
            triples.push(Triple::new(&subject, "t:key", literal("key-0")));
        }
        store::assert_triples(&mut conn, &triples, "test").unwrap();
        let snapshot = super::super::current_snapshot_tx(&conn).unwrap();
        let plan_sql = format!("EXPLAIN QUERY PLAN {SQL}");
        let mut stmt = conn.prepare(&plan_sql).unwrap();
        let plan: Vec<String> = stmt
            .query_map(
                params![
                    "t:target",
                    "t:person",
                    "t:source",
                    "profile",
                    "t:value",
                    "t:time",
                    "t:other",
                    "t:third",
                    snapshot,
                    Option::<&str>::None,
                    Option::<&str>::None
                ],
                |r| r.get(3),
            )
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert!(
            plan.iter()
                .any(|s| s.contains("idx_pos") && s.contains("object=?")),
            "{plan:?}"
        );
        assert!(
            plan.iter()
                .any(|s| s.contains("idx_spr") && s.contains("subject=?")),
            "{plan:?}"
        );
        assert!(
            !plan.iter().any(|s| s.contains("idx_triples_retracted")),
            "{plan:?}"
        );
        let start = std::time::Instant::now();
        let result = aggregate_observations_as_of(&conn, &query(snapshot)).unwrap();
        eprintln!("1,000 observations: {:?}, plan={plan:?}", start.elapsed());
        assert_eq!(result.max_timestamp, Some(999));
        let repeated = std::time::Instant::now();
        for _ in 0..250 {
            aggregate_observations_as_of(&conn, &query(snapshot)).unwrap();
        }
        eprintln!(
            "250 queries, 1,000 observations each: {:?}",
            repeated.elapsed()
        );
        let keys: Vec<String> = (0..50).map(|i| format!("key-{i}")).collect();
        let mut requests = Vec::new();
        for key in &keys {
            for source in ["profile", "source-1", "source-2", "source-3", "source-4"] {
                let mut request = query(snapshot);
                request.source = source;
                request.source_key = Some(("t:key", key));
                requests.push(request);
            }
        }
        let started = std::time::Instant::now();
        let results = aggregate_observations_batch_as_of(&conn, &requests).unwrap();
        eprintln!(
            "batch 50 targets/keys x 5 sources, 1,000 observations per key: {:?}",
            started.elapsed()
        );
        assert_eq!(results.len(), 250);
        let started = std::time::Instant::now();
        let isolated = aggregate_observations_batch_isolated_as_of(&conn, &requests).unwrap();
        eprintln!("isolated 250 requests, 50 keys: {:?}", started.elapsed());
        assert_eq!(isolated.len(), 250);
        assert!(isolated.iter().all(|r| r.is_ok()));
    }
    #[test]
    fn wal_snapshot_remains_stable_during_concurrent_observation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("observations.sqlite");
        let mut writer = crate::eavto::initialize_db(&path).unwrap();
        add(&mut writer, "t:old", "old", Some(1));
        let reader = Connection::open(&path).unwrap();
        crate::eavto::snapshot::with_read_snapshot(&reader, |conn, snapshot| {
            let before =
                aggregate_observations_as_of(conn, &query(snapshot)).map_err(|e| e.to_string())?;
            add(&mut writer, "t:new", "new", Some(2));
            let after =
                aggregate_observations_as_of(conn, &query(snapshot)).map_err(|e| e.to_string())?;
            assert_eq!(before, after);
            Ok(())
        })
        .unwrap();
        assert_eq!(
            aggregate_observations_as_of(
                &reader,
                &query(super::super::current_snapshot_tx(&reader).unwrap())
            )
            .unwrap()
            .values_at_max,
            vec!["new"]
        );
    }
}
