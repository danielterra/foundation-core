use rusqlite::Connection;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
pub const MAX_BOUNDED_PROPERTY_SUBJECTS: usize = 100;
pub const MAX_BOUNDED_PROPERTY_PREDICATES: usize = 10;

#[derive(Debug, Clone, PartialEq)]
pub struct BoundedPropertyValue {
    pub object_type: String,
    pub object: Option<String>,
    pub value: Option<String>,
    pub datatype: Option<String>,
    pub language: Option<String>,
    pub integer: Option<i64>,
    pub number: Option<f64>,
    pub boolean: Option<i64>,
}
#[derive(Debug, Clone, PartialEq)]
pub struct BoundedPropertyValues {
    pub subject: String,
    pub predicate: String,
    pub values: Vec<BoundedPropertyValue>,
    pub has_more: bool,
}

/// The caller holds a read transaction for lookup and any subsequent validation.
/// Results preserve input order; duplicates in either input produce repeated groups.
pub fn bounded_property_values_as_of(
    conn: &Connection,
    subjects: &[String],
    predicates: &[String],
    snapshot_tx: i64,
) -> Result<Vec<BoundedPropertyValues>> {
    if conn.is_autocommit() {
        return Err("bounded properties require an open transaction".into());
    }
    if subjects.len() > MAX_BOUNDED_PROPERTY_SUBJECTS
        || predicates.len() > MAX_BOUNDED_PROPERTY_PREDICATES
        || subjects.iter().any(|v| v.trim().is_empty())
        || predicates.iter().any(|v| v.trim().is_empty())
        || snapshot_tx < 0
    {
        return Err("invalid bounded property arguments".into());
    }
    let current_tx = super::current_snapshot_tx(conn)?;
    if snapshot_tx > current_tx {
        return Err("snapshot is in the future".into());
    }
    let (index, filter) = if snapshot_tx == current_tx {
        ("idx_cur_spo", "t.is_current=1 AND t.retracted=0")
    } else {
        ("idx_spr","t.retracted=0 AND t.tx<=?3 AND t.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject=t.subject AND x.predicate=t.predicate AND x.tx<=?3)")
    };
    if subjects.is_empty() || predicates.is_empty() {
        return Ok(Vec::new());
    }
    let mut args = vec![rusqlite::types::Value::Integer(snapshot_tx)];
    let mut tuples = Vec::new();
    let mut out = Vec::with_capacity(subjects.len() * predicates.len());
    for subject in subjects {
        for predicate in predicates {
            let pos = out.len();
            let a = args.len() + 1;
            args.push(rusqlite::types::Value::Text(subject.clone()));
            let b = args.len() + 1;
            args.push(rusqlite::types::Value::Text(predicate.clone()));
            tuples.push(format!("({pos},?{a},?{b})"));
            out.push(BoundedPropertyValues {
                subject: subject.clone(),
                predicate: predicate.clone(),
                values: Vec::new(),
                has_more: false,
            });
        }
    }
    let filter = filter.replace("?3", "?1");
    let sql=format!("WITH input(pos,subject,predicate) AS (VALUES {}), facts AS (SELECT DISTINCT i.pos,t.object_type,t.object,t.object_value,t.object_datatype,t.object_language,t.object_integer,t.object_number,t.object_boolean FROM input i CROSS JOIN triples t INDEXED BY {index} WHERE t.subject=i.subject AND t.predicate=i.predicate AND {filter}), ranked AS (SELECT *,ROW_NUMBER() OVER (PARTITION BY pos ORDER BY object_type,object,object_value,object_datatype,object_language,object_integer,object_number,object_boolean) AS rn FROM facts) SELECT pos,object_type,object,object_value,object_datatype,object_language,object_integer,object_number,object_boolean,rn FROM ranked WHERE rn<=3 ORDER BY pos,rn",tuples.join(","));
    #[cfg(test)]
    if subjects.len() == 100 {
        let mut explain = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
        let plan = explain
            .query_map(rusqlite::params_from_iter(args.iter()), |r| {
                r.get::<_, String>(3)
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert!(plan.iter().any(|p| p.contains(index)));
    }
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query(rusqlite::params_from_iter(args))?;
    while let Some(r) = rows.next()? {
        let pos = r.get::<_, i64>(0)? as usize;
        let rn: i64 = r.get(9)?;
        if rn == 3 {
            out[pos].has_more = true;
        } else {
            out[pos].values.push(BoundedPropertyValue {
                object_type: r.get(1)?,
                object: r.get(2)?,
                value: r.get(3)?,
                datatype: r.get(4)?,
                language: r.get(5)?,
                integer: r.get(6)?,
                number: r.get(7)?,
                boolean: r.get(8)?,
            });
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eavto::{store, Object, Triple};
    fn fact(s: &str, p: &str, v: &str) -> Triple {
        Triple::new(s, p, Object::Iri(v.into()))
    }
    #[test]
    fn bounded_distinct_values_snapshot_wal_and_input_order() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("props.sqlite");
        let mut c = crate::eavto::initialize_db(&path).unwrap();
        store::assert_triples(
            &mut c,
            &[
                fact("t:s", "t:p", "t:a"),
                fact("t:s", "t:p", "t:b"),
                fact("t:s", "t:p", "t:c"),
                Triple::new("t:s", "t:n", Object::Integer(42)),
            ],
            "test",
        )
        .unwrap();
        let old = super::super::current_snapshot_tx(&c).unwrap();
        let subjects = vec!["t:s".into(), "t:s".into()];
        let preds = vec!["t:p".into(), "t:n".into()];
        assert!(bounded_property_values_as_of(&c, &subjects, &preds, old).is_err());
        c.execute_batch("BEGIN").unwrap();
        let a = bounded_property_values_as_of(&c, &subjects, &preds, old).unwrap();
        assert_eq!(a.len(), 4);
        assert_eq!(a[0].values.len(), 2);
        assert!(a[0].has_more);
        assert_eq!(a[0], a[2]);
        assert_eq!(a[1].values[0].integer, Some(42));
        let w = std::thread::spawn(move || {
            let mut w = Connection::open(path).unwrap();
            w.busy_timeout(std::time::Duration::from_secs(5)).unwrap();
            store::assert_triples(&mut w, &[fact("t:s", "t:p", "t:new")], "test").unwrap();
        });
        w.join().unwrap();
        assert_eq!(
            bounded_property_values_as_of(&c, &subjects, &preds, old).unwrap(),
            a
        );
        c.execute_batch("ROLLBACK").unwrap();
        let now = super::super::current_snapshot_tx(&c).unwrap();
        c.execute_batch("BEGIN").unwrap();
        assert_eq!(
            bounded_property_values_as_of(&c, &subjects, &preds, old).unwrap(),
            a
        );
        assert_eq!(
            bounded_property_values_as_of(&c, &subjects, &preds, now).unwrap()[0]
                .values
                .len(),
            1
        );
        c.execute_batch("ROLLBACK").unwrap();
    }
    #[test]
    fn hundred_subjects_are_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = crate::eavto::initialize_db(&dir.path().join("scale.sqlite")).unwrap();
        let mut facts = Vec::new();
        for n in 0..100 {
            for p in 0..10 {
                for j in 0..8 {
                    facts.push(fact(
                        &format!("t:s{n}"),
                        &format!("t:p{p}"),
                        &format!("t:v{j}"),
                    ));
                }
            }
        }
        store::assert_triples(&mut c, &facts, "test").unwrap();
        let tx = super::super::current_snapshot_tx(&c).unwrap();
        let subjects = (0..100).map(|n| format!("t:s{n}")).collect::<Vec<_>>();
        c.execute_batch("BEGIN").unwrap();
        let predicates = (0..10).map(|n| format!("t:p{n}")).collect::<Vec<_>>();
        let start = std::time::Instant::now();
        let result = bounded_property_values_as_of(&c, &subjects, &predicates, tx).unwrap();
        eprintln!("BOUNDED_100X10 elapsed_ms={}", start.elapsed().as_millis());
        assert_eq!(result.len(), 1000);
        assert!(result.iter().all(|r| r.values.len() == 2 && r.has_more));
        c.execute_batch("ROLLBACK").unwrap();
        store::assert_triples(&mut c, &[fact("t:unrelated", "t:p", "t:v")], "test").unwrap();
        c.execute_batch("BEGIN").unwrap();
        assert_eq!(
            bounded_property_values_as_of(&c, &subjects, &predicates, tx).unwrap(),
            result
        );
        c.execute_batch("ROLLBACK").unwrap();
    }
    #[test]
    fn missing_required_index_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let c = crate::eavto::initialize_db(&dir.path().join("noindex.sqlite")).unwrap();
        let tx = super::super::current_snapshot_tx(&c).unwrap();
        c.execute_batch("DROP INDEX idx_cur_spo; BEGIN").unwrap();
        assert!(bounded_property_values_as_of(&c, &["t:s".into()], &["t:p".into()], tx).is_err());
        c.execute_batch("ROLLBACK").unwrap();
        c.execute_batch("BEGIN").unwrap();
        assert!(bounded_property_values_as_of(
            &c,
            &(0..101).map(|n| format!("t:s{n}")).collect::<Vec<_>>(),
            &["t:p".into()],
            tx
        )
        .is_err());
        assert!(bounded_property_values_as_of(
            &c,
            &["t:s".into()],
            &(0..11).map(|n| format!("t:p{n}")).collect::<Vec<_>>(),
            tx
        )
        .is_err());
        c.execute_batch("ROLLBACK").unwrap();
    }
}
