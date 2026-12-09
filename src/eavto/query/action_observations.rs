use rusqlite::{params_from_iter, types::Value, Connection};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum ObservationAction {
    Set(String),
    Clear,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActionObservationAggregate {
    pub max_timestamp: Option<i64>,
    pub at_max: Vec<ObservationAction>,
    pub undated: Vec<ObservationAction>,
}
pub struct ActionObservationBatch<'a> {
    pub targets: &'a [String],
    pub target_predicate: &'a str,
    pub source_predicate: &'a str,
    pub accepted_source: &'a str,
    pub action_predicate: &'a str,
    pub set_action: &'a str,
    pub clear_action: &'a str,
    pub value_predicate: &'a str,
    pub timestamp_predicate: &'a str,
    pub snapshot_tx: i64,
}

/// Batch errors are isolated by target. The caller must hold one read transaction.
pub fn aggregate_action_observations_as_of(
    conn: &Connection,
    q: &ActionObservationBatch<'_>,
) -> Result<Vec<std::result::Result<ActionObservationAggregate, String>>> {
    if conn.is_autocommit()
        || q.targets.len() > 50
        || q.snapshot_tx < 0
        || q.snapshot_tx > super::current_snapshot_tx(conn)?
        || q.targets.iter().any(|t| t.trim().is_empty())
        || [
            q.target_predicate,
            q.source_predicate,
            q.action_predicate,
            q.value_predicate,
            q.timestamp_predicate,
        ]
        .iter()
        .any(|s| s.trim().is_empty())
        || q.accepted_source.trim().is_empty()
        || q.set_action.trim().is_empty()
        || q.clear_action.trim().is_empty()
        || q.set_action == q.clear_action
    {
        return Err("invalid action observation batch".into());
    }
    let distinct = [
        q.target_predicate,
        q.source_predicate,
        q.action_predicate,
        q.value_predicate,
        q.timestamp_predicate,
    ]
    .into_iter()
    .collect::<std::collections::HashSet<_>>();
    if distinct.len() != 5 {
        return Err("observation predicates must differ".into());
    }
    if q.targets.is_empty() {
        return Ok(Vec::new());
    }
    let mut args = vec![
        Value::Text(q.target_predicate.into()),
        Value::Text(q.source_predicate.into()),
        Value::Text(q.accepted_source.into()),
        Value::Text(q.action_predicate.into()),
        Value::Text(q.set_action.into()),
        Value::Text(q.clear_action.into()),
        Value::Text(q.value_predicate.into()),
        Value::Text(q.timestamp_predicate.into()),
        Value::Integer(q.snapshot_tx),
    ];
    let mut tuples = Vec::new();
    for (pos, target) in q.targets.iter().enumerate() {
        let n = args.len() + 1;
        args.push(Value::Text(target.clone()));
        tuples.push(format!("({pos},?{n})"));
    }
    let index = if q.snapshot_tx == super::current_snapshot_tx(conn)? {
        "idx_cur_pos"
    } else {
        "idx_pos"
    };
    let subindex = if index == "idx_cur_pos" {
        "idx_cur_spo"
    } else {
        "idx_spr"
    };
    let rel = if index == "idx_cur_pos" {
        "r.is_current=1 AND r.retracted=0"
    } else {
        "r.retracted=0 AND r.tx<=?9 AND r.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject=r.subject AND x.predicate=r.predicate AND x.tx<=?9)"
    };
    let fact = if index == "idx_cur_pos" {
        "f.is_current=1 AND f.retracted=0"
    } else {
        "f.retracted=0 AND f.tx<=?9 AND f.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject=f.subject AND x.predicate=f.predicate AND x.tx<=?9)"
    };
    let sql=format!("WITH input(pos,target) AS (VALUES {}), members AS (SELECT DISTINCT i.pos,r.subject FROM input i CROSS JOIN triples r INDEXED BY {index} WHERE r.predicate=?1 AND r.object=i.target AND r.object_type='iri' AND {rel}), facts AS (SELECT m.pos,m.subject,
      COUNT(DISTINCT CASE WHEN f.predicate=?1 AND f.object_type='iri' THEN f.object END) target_n, MAX(CASE WHEN f.predicate=?1 AND f.object_type!='iri' THEN 1 ELSE 0 END) target_bad,
      COUNT(DISTINCT CASE WHEN f.predicate=?2 AND f.object_type='literal' AND f.object_datatype='xsd:string' AND f.object_language IS NULL AND TRIM(f.object_value)!='' THEN f.object_value END) source_n, MAX(CASE WHEN f.predicate=?2 AND (f.object_type!='literal' OR f.object_datatype IS NULL OR f.object_datatype!='xsd:string' OR f.object_language IS NOT NULL OR f.object_value IS NULL OR TRIM(f.object_value)='') THEN 1 ELSE 0 END) source_bad, MAX(CASE WHEN f.predicate=?2 THEN f.object_value END) source,
      COUNT(DISTINCT CASE WHEN f.predicate=?4 AND f.object_type='literal' AND f.object_datatype='xsd:string' AND f.object_language IS NULL AND TRIM(f.object_value)!='' THEN f.object_value END) action_n, MAX(CASE WHEN f.predicate=?4 AND (f.object_type!='literal' OR f.object_datatype IS NULL OR f.object_datatype!='xsd:string' OR f.object_language IS NOT NULL OR f.object_value IS NULL OR TRIM(f.object_value)='') THEN 1 ELSE 0 END) action_bad, MAX(CASE WHEN f.predicate=?4 THEN f.object_value END) action,
      COUNT(DISTINCT CASE WHEN f.predicate=?7 AND f.object_type='literal' AND f.object_datatype='xsd:string' AND f.object_language IS NULL AND TRIM(f.object_value)!='' THEN f.object_value END) value_n, MAX(CASE WHEN f.predicate=?7 AND (f.object_type!='literal' OR f.object_datatype IS NULL OR f.object_datatype!='xsd:string' OR f.object_language IS NOT NULL OR f.object_value IS NULL OR TRIM(f.object_value)='') THEN 1 ELSE 0 END) value_bad, MAX(CASE WHEN f.predicate=?7 THEN f.object_value END) value,
      COUNT(DISTINCT CASE WHEN f.predicate=?8 AND f.object_type='literal' AND f.object_datatype IN ('xsd:integer','xsd:int','xsd:long') AND f.object_language IS NULL AND f.object_integer IS NOT NULL THEN f.object_datatype||char(0)||CAST(f.object_integer AS TEXT) END) time_n,MAX(CASE WHEN f.predicate=?8 AND (f.object_type!='literal' OR f.object_datatype IS NULL OR f.object_datatype NOT IN ('xsd:integer','xsd:int','xsd:long') OR f.object_language IS NOT NULL OR f.object_integer IS NULL) THEN 1 ELSE 0 END) time_bad, MAX(CASE WHEN f.predicate=?8 THEN f.object_integer END) timestamp
      FROM members m CROSS JOIN triples f INDEXED BY {subindex} WHERE f.subject=m.subject AND f.predicate IN (?1,?2,?4,?7,?8) AND {fact} GROUP BY m.pos,m.subject), checked AS (SELECT *,CASE WHEN target_n!=1 OR target_bad!=0 OR source_n!=1 OR source_bad!=0 OR source!=?3 OR action_n!=1 OR action_bad!=0 OR action NOT IN (?5,?6) OR value_bad!=0 OR (action=?5 AND value_n!=1) OR (action=?6 AND value_n!=0) OR time_n>1 OR time_bad!=0 THEN 1 ELSE 0 END invalid FROM facts), stats AS (SELECT pos,MAX(invalid) invalid,MAX(timestamp) max_time FROM checked GROUP BY pos), choices AS (SELECT DISTINCT c.pos,CASE WHEN c.timestamp IS NULL THEN 1 ELSE 0 END undated,c.action,c.value FROM checked c JOIN stats s ON s.pos=c.pos WHERE c.invalid=0 AND (c.timestamp IS NULL OR c.timestamp=s.max_time)), ranked AS (SELECT *,ROW_NUMBER() OVER(PARTITION BY pos,undated ORDER BY action,value) rn FROM choices) SELECT i.pos,COALESCE(s.invalid,0),s.max_time,r.undated,r.action,r.value FROM input i LEFT JOIN stats s ON s.pos=i.pos LEFT JOIN ranked r ON r.pos=i.pos AND r.rn<=2 ORDER BY i.pos,r.undated,r.rn",tuples.join(","));
    let mut out = vec![
        Ok(ActionObservationAggregate {
            max_timestamp: None,
            at_max: Vec::new(),
            undated: Vec::new()
        });
        q.targets.len()
    ];
    #[cfg(test)]
    if q.targets.len() == 50 {
        let mut explain = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
        let plan = explain
            .query_map(params_from_iter(args.iter()), |r| r.get::<_, String>(3))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert!(plan.iter().any(|p| p.contains(index)));
        assert!(plan.iter().any(|p| p.contains(subindex)));
    }
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query(params_from_iter(args))?;
    while let Some(row) = rows.next()? {
        let pos = row.get::<_, i64>(0)? as usize;
        let invalid: bool = row.get(1)?;
        if invalid {
            out[pos] = Err("invalid or ambiguous action observation".into());
            continue;
        }
        let aggregate = out[pos].as_mut().map_err(|_| "invalid aggregation state")?;
        aggregate.max_timestamp = row.get(2)?;
        let undated: Option<bool> = row.get(3)?;
        let action: Option<String> = row.get(4)?;
        if let Some(action) = action {
            let value: Option<String> = row.get(5)?;
            let action = if action == q.set_action {
                ObservationAction::Set(value.ok_or("set value missing")?)
            } else {
                ObservationAction::Clear
            };
            if undated == Some(true) {
                aggregate.undated.push(action);
            } else {
                aggregate.at_max.push(action);
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eavto::{store, Object, Triple};
    fn iri(s: &str, p: &str, o: &str) -> Triple {
        Triple::new(s, p, Object::Iri(o.into()))
    }
    fn lit(s: &str, p: &str, v: &str) -> Triple {
        Triple::new(
            s,
            p,
            Object::Literal {
                value: v.into(),
                datatype: Some("xsd:string".into()),
                language: None,
            },
        )
    }
    fn query<'a>(targets: &'a [String], tx: i64) -> ActionObservationBatch<'a> {
        ActionObservationBatch {
            targets,
            target_predicate: "t:target",
            source_predicate: "t:source",
            accepted_source: "known",
            action_predicate: "t:action",
            set_action: "set",
            clear_action: "clear",
            value_predicate: "t:value",
            timestamp_predicate: "t:time",
            snapshot_tx: tx,
        }
    }
    #[test]
    fn set_clear_ties_undated_invalid_and_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("action.sqlite");
        let mut c = crate::eavto::initialize_db(&path).unwrap();
        store::assert_triples(
            &mut c,
            &[
                iri("t:a", "t:target", "t:member"),
                lit("t:a", "t:source", "known"),
                lit("t:a", "t:action", "set"),
                lit("t:a", "t:value", "label"),
                Triple::new("t:a", "t:time", Object::Integer(7)),
                iri("t:b", "t:target", "t:member"),
                lit("t:b", "t:source", "known"),
                lit("t:b", "t:action", "clear"),
                Triple::new("t:b", "t:time", Object::Integer(7)),
                iri("t:c", "t:target", "t:member"),
                lit("t:c", "t:source", "known"),
                lit("t:c", "t:action", "clear"),
            ],
            "test",
        )
        .unwrap();
        let tx = super::super::current_snapshot_tx(&c).unwrap();
        let targets = vec!["t:member".to_string(), "t:empty".to_string()];
        c.execute_batch("BEGIN").unwrap();
        let old = aggregate_action_observations_as_of(&c, &query(&targets, tx)).unwrap();
        let a = old[0].as_ref().unwrap();
        assert_eq!(a.max_timestamp, Some(7));
        assert!(a.at_max.contains(&ObservationAction::Set("label".into())));
        assert!(a.at_max.contains(&ObservationAction::Clear));
        assert_eq!(a.undated, vec![ObservationAction::Clear]);
        assert!(old[1].as_ref().unwrap().at_max.is_empty());
        let writer = std::thread::spawn(move || {
            let mut w = Connection::open(path).unwrap();
            w.busy_timeout(std::time::Duration::from_secs(5)).unwrap();
            store::assert_triples(
                &mut w,
                &[
                    iri("t:bad", "t:target", "t:member"),
                    lit("t:bad", "t:source", "unknown"),
                    lit("t:bad", "t:action", "clear"),
                ],
                "test",
            )
            .unwrap();
        });
        writer.join().unwrap();
        assert_eq!(
            aggregate_action_observations_as_of(&c, &query(&targets, tx)).unwrap(),
            old
        );
        c.execute_batch("ROLLBACK").unwrap();
        let now = super::super::current_snapshot_tx(&c).unwrap();
        c.execute_batch("BEGIN").unwrap();
        let latest = aggregate_action_observations_as_of(&c, &query(&targets, now)).unwrap();
        assert!(latest[0].is_err());
        assert!(latest[1].is_ok());
        assert_eq!(
            aggregate_action_observations_as_of(&c, &query(&targets, tx)).unwrap(),
            old
        );
        c.execute_batch("ROLLBACK").unwrap();
    }
    #[test]
    fn malformed_actions_are_isolated_by_target() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = crate::eavto::initialize_db(&dir.path().join("invalid.sqlite")).unwrap();
        let mut facts = Vec::new();
        for n in 0..4 {
            let s = format!("t:o{n}");
            facts.extend([
                iri(&s, "t:target", &format!("t:m{n}")),
                lit(&s, "t:source", "known"),
            ]);
        }
        facts.extend([
            lit("t:o0", "t:action", "clear"),
            lit("t:o0", "t:value", "forbidden"),
            lit("t:o1", "t:action", "set"),
            lit("t:o2", "t:action", "unknown"),
            lit("t:o3", "t:action", "clear"),
        ]);
        store::assert_triples(&mut c, &facts, "test").unwrap();
        let tx = super::super::current_snapshot_tx(&c).unwrap();
        let targets = (0..4).map(|n| format!("t:m{n}")).collect::<Vec<_>>();
        c.execute_batch("BEGIN").unwrap();
        let result = aggregate_action_observations_as_of(&c, &query(&targets, tx)).unwrap();
        assert!(result[0].is_err());
        assert!(result[1].is_err());
        assert!(result[2].is_err());
        assert_eq!(
            result[3].as_ref().unwrap().undated,
            vec![ObservationAction::Clear]
        );
        c.execute_batch("ROLLBACK").unwrap();
    }
    #[test]
    fn batch_fifty_targets_and_bounded_results() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = crate::eavto::initialize_db(&dir.path().join("scale.sqlite")).unwrap();
        let mut facts = Vec::new();
        for n in 0..50 {
            for j in 0..10 {
                let s = format!("t:o{n}-{j}");
                facts.extend([
                    iri(&s, "t:target", &format!("t:m{n}")),
                    lit(&s, "t:source", "known"),
                    lit(&s, "t:action", "set"),
                    lit(&s, "t:value", &format!("v{j}")),
                    Triple::new(&s, "t:time", Object::Integer(5)),
                ]);
            }
        }
        store::assert_triples(&mut c, &facts, "test").unwrap();
        let tx = super::super::current_snapshot_tx(&c).unwrap();
        let targets = (0..50).map(|n| format!("t:m{n}")).collect::<Vec<_>>();
        c.execute_batch("BEGIN").unwrap();
        let start = std::time::Instant::now();
        let result = aggregate_action_observations_as_of(&c, &query(&targets, tx)).unwrap();
        eprintln!("ACTION_BATCH_50 elapsed_ms={}", start.elapsed().as_millis());
        assert_eq!(result.len(), 50);
        assert!(result.iter().all(|v| v.as_ref().unwrap().at_max.len() == 2));
        c.execute_batch("ROLLBACK").unwrap();
        store::assert_triples(&mut c, &[iri("t:new", "t:target", "t:other")], "test").unwrap();
        c.execute_batch("BEGIN").unwrap();
        let historical = aggregate_action_observations_as_of(&c, &query(&targets, tx)).unwrap();
        assert_eq!(historical, result);
        c.execute_batch("ROLLBACK").unwrap();
    }
    #[test]
    fn rejects_unbounded_batch_and_fails_closed_without_index() {
        let dir = tempfile::tempdir().unwrap();
        let c = crate::eavto::initialize_db(&dir.path().join("bounds.sqlite")).unwrap();
        let tx = super::super::current_snapshot_tx(&c).unwrap();
        let targets = (0..51).map(|n| format!("t:m{n}")).collect::<Vec<_>>();
        c.execute_batch("BEGIN").unwrap();
        assert!(aggregate_action_observations_as_of(&c, &query(&targets, tx)).is_err());
        c.execute_batch("ROLLBACK; DROP INDEX idx_cur_pos; BEGIN")
            .unwrap();
        assert!(aggregate_action_observations_as_of(&c, &query(&targets[..1], tx)).is_err());
        c.execute_batch("ROLLBACK").unwrap();
    }
}
