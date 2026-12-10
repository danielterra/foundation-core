use rusqlite::types::Value as SqlValue;
use rusqlite::Connection;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Debug, Clone)]
pub struct SortSpec {
    pub property_iri: String,
    pub direction: SortDirection,
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub enum SortDirection {
    Asc,
    Desc,
}

/// A filter applied to a property when querying individuals.
pub enum PropertyFilter<'a> {
    /// Scalar comparison: `(prop_iri, value, operator)`.
    /// Supported operators: `=`, `!=`, `>=`, `<=`, `>`, `<`.
    /// Prefix with `?` (e.g. `?<=`) to make the filter optional —
    /// entities that lack the property are included.
    Compare(&'a str, &'a str, &'a str),

    /// Exclusion list: `(prop_iri, excluded_values)`.
    /// Matches entities whose property value is NOT in the given list.
    /// Entities that lack the property entirely are excluded (behaves like an INNER JOIN).
    NotIn(&'a str, &'a [&'a str]),
}

impl<'a> PropertyFilter<'a> {
    fn prop_iri(&self) -> &str {
        match self {
            PropertyFilter::Compare(prop, _, _) => prop,
            PropertyFilter::NotIn(prop, _) => prop,
        }
    }

    fn is_optional(&self) -> bool {
        match self {
            PropertyFilter::Compare(_, _, op) => is_optional_op(op) || base_op(op) == "not_exists",
            PropertyFilter::NotIn(_, _) => false,
        }
    }
}

pub fn find_by_class_and_properties(
    conn: &Connection,
    class_iri: &str,
    properties: &[(&str, &str)],
) -> Result<Vec<String>> {
    if properties.is_empty() {
        return Ok(Vec::new());
    }

    // Start with the supplied property, not all instances of a potentially
    // enormous class. Separate IRI and literal branches use the existing
    // (predicate, object, object_value) current index without losing either type.
    let (first_predicate, first_value) = properties[0];
    let mut query = String::from(
        "WITH candidates(subject) AS (\
         SELECT subject FROM triples_current WHERE predicate=?1 AND object=?2 \
         UNION SELECT subject FROM triples_current WHERE predicate=?1 AND object IS NULL AND object_value=?2",
    );
    let mut params = vec![
        SqlValue::Text(first_predicate.to_string()),
        SqlValue::Text(first_value.to_string()),
    ];
    if first_value == "true" || first_value == "false" {
        params.push(SqlValue::Integer(i64::from(first_value == "true")));
        query.push_str(
            " UNION SELECT subject FROM triples_current WHERE predicate=?1 AND object_boolean=?3",
        );
    }
    params.push(SqlValue::Text(class_iri.to_string()));
    let class_param = params.len();
    query.push_str(&format!(") SELECT c.subject FROM candidates c WHERE EXISTS (SELECT 1 FROM triples_current t WHERE t.subject=c.subject AND t.predicate='rdf:type' AND t.object=?{class_param})"));
    for (predicate, value) in &properties[1..] {
        params.push(SqlValue::Text((*predicate).to_string()));
        let predicate_param = params.len();
        params.push(SqlValue::Text((*value).to_string()));
        let value_param = params.len();
        query.push_str(&format!(" AND EXISTS (SELECT 1 FROM triples_current p WHERE p.subject=c.subject AND p.predicate=?{predicate_param} AND (p.object=?{value_param} OR p.object_value=?{value_param}"));
        if *value == "true" || *value == "false" {
            params.push(SqlValue::Integer(i64::from(*value == "true")));
            query.push_str(&format!(" OR p.object_boolean=?{}", params.len()));
        }
        query.push_str("))");
    }

    let mut stmt = conn.prepare(&query)?;
    let entities: Vec<String> = stmt
        .query_map(rusqlite::params_from_iter(params.iter()), |row| row.get(0))?
        .collect::<std::result::Result<Vec<_>, _>>()?;

    Ok(entities)
}

/// Count distinct current subjects matching the same direct class and equality filters as
/// `find_by_class_and_properties`, without allocating the matching subject IRIs.
pub fn count_by_class_and_properties(
    conn: &Connection,
    class_iri: &str,
    properties: &[(&str, &str)],
) -> Result<usize> {
    if properties.is_empty() {
        return Ok(0);
    }

    let use_current_indexes = has_current_count_indexes(conn)?;
    count_by_class_and_properties_with_index_choice(
        conn,
        class_iri,
        properties,
        use_current_indexes,
    )
}

fn count_by_class_and_properties_with_index_choice(
    conn: &Connection,
    class_iri: &str,
    properties: &[(&str, &str)],
    use_current_indexes: bool,
) -> Result<usize> {
    let mut sql = if use_current_indexes {
        String::from(
            "SELECT COUNT(DISTINCT t0.subject) FROM triples t0 INDEXED BY idx_cur_pos \
             WHERE t0.is_current = 1 AND t0.retracted = 0 \
             AND t0.predicate = 'rdf:type' AND t0.object = ?",
        )
    } else {
        String::from(
            "SELECT COUNT(DISTINCT t0.subject) FROM triples_current t0 \
             WHERE t0.predicate = 'rdf:type' AND t0.object = ?",
        )
    };
    let mut params = vec![SqlValue::Text(class_iri.to_owned())];
    for (predicate, value) in properties {
        sql.push_str(if use_current_indexes {
            " AND EXISTS (SELECT 1 FROM triples p INDEXED BY idx_cur_spo \
             WHERE p.is_current = 1 AND p.retracted = 0 \
             AND p.subject = t0.subject AND p.predicate = ? \
             AND (p.object_value = ? OR p.object = ?"
        } else {
            " AND EXISTS (SELECT 1 FROM triples_current p \
             WHERE p.subject = t0.subject AND p.predicate = ? \
             AND (p.object_value = ? OR p.object = ?"
        });
        params.push(SqlValue::Text((*predicate).to_owned()));
        params.push(SqlValue::Text((*value).to_owned()));
        params.push(SqlValue::Text((*value).to_owned()));
        if *value == "true" || *value == "false" {
            sql.push_str(" OR p.object_boolean = ?");
            params.push(SqlValue::Integer(i64::from(*value == "true")));
        }
        sql.push_str("))");
    }
    let started = std::time::Instant::now();
    let count: i64 = conn.query_row(&sql, rusqlite::params_from_iter(params.iter()), |row| {
        row.get(0)
    })?;
    let query_ms = started.elapsed().as_millis();
    if query_ms >= 500 && !cfg!(test) {
        let plan = (|| -> rusqlite::Result<String> {
            let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
            let rows = statement.query_map(rusqlite::params_from_iter(params.iter()), |row| {
                row.get::<_, String>(3)
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
                .map(|steps| steps.join(" | "))
        })()
        .unwrap_or_else(|_| "unavailable".to_owned());
        crate::diagnostics::log_backend(
            "info",
            &format!(
                "[EAVTO] exact_class_filter_count query_ms={query_ms} filter_count={} current_indexes={use_current_indexes} plan={plan}",
                properties.len(),
            ),
        );
    }
    Ok(usize::try_from(count)?)
}

fn has_current_count_indexes(conn: &Connection) -> Result<bool> {
    let mut stmt = conn.prepare_cached(
        "SELECT name, sql FROM sqlite_master WHERE type = 'index' AND name IN ('idx_cur_pos', 'idx_cur_spo')",
    )?;
    let mut pos = false;
    let mut spo = false;
    let rows = stmt.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
    })?;
    for row in rows {
        let (name, sql) = row?;
        let Some(sql) = sql else { continue };
        let normalized: String = sql
            .chars()
            .filter(|c| !c.is_whitespace() && !matches!(c, '"' | '`' | '[' | ']'))
            .flat_map(char::to_lowercase)
            .collect();
        match name.as_str() {
            "idx_cur_pos" => {
                pos = normalized.trim_end_matches(';').ends_with(
                    "ontriples(predicate,object,object_value)whereis_current=1andretracted=0",
                )
            }
            "idx_cur_spo" => {
                spo = normalized
                    .trim_end_matches(';')
                    .ends_with("ontriples(subject,predicate)whereis_current=1andretracted=0")
            }
            _ => {}
        }
    }
    Ok(pos && spo)
}

#[cfg(test)]
mod exact_count_tests {
    use super::*;
    use crate::eavto::{store, test_helpers::setup_test_db, Object, Triple};

    fn literal(value: &str) -> Object {
        Object::Literal {
            value: value.to_owned(),
            datatype: None,
            language: None,
        }
    }

    fn assert_equivalent(conn: &Connection, class: &str, filters: &[(&str, &str)]) {
        assert_eq!(
            count_by_class_and_properties(conn, class, filters).unwrap(),
            find_by_class_and_properties(conn, class, filters)
                .unwrap()
                .len()
        );
    }

    #[test]
    fn exact_count_matches_existing_direct_class_query_across_current_facts() {
        let mut conn = setup_test_db();
        let t = |s: &str, p: &str, o: Object| Triple::new(s, p, o);
        store::assert_triples(
            &mut conn,
            &[
                t("ex:a", "rdf:type", Object::Iri("ex:Class".into())),
                t("ex:a", "ex:tag", literal("red")),
                t("ex:a", "ex:tag", literal("blue")),
                t("ex:a", "ex:enabled", Object::Boolean(true)),
                t("ex:b", "rdf:type", Object::Iri("ex:Class".into())),
                t("ex:b", "ex:tag", Object::Iri("ex:ref".into())),
                t("ex:b", "ex:enabled", Object::Boolean(false)),
                t("ex:c", "rdf:type", Object::Iri("ex:Subclass".into())),
                t("ex:c", "ex:tag", literal("red")),
                t(
                    "ex:Subclass",
                    "rdfs:subClassOf",
                    Object::Iri("ex:Class".into()),
                ),
            ],
            "test",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO triples(subject,predicate,object,object_type,tx,origin_id,created_at,is_current,retracted) \
             SELECT subject,predicate,object,object_type,tx,origin_id,created_at,is_current,retracted \
             FROM triples WHERE subject='ex:a' AND predicate='rdf:type'",
            [],
        ).unwrap();
        assert!(!has_current_count_indexes(&conn).unwrap());
        for with_indexes in [false, true] {
            if with_indexes {
                conn.execute_batch("CREATE INDEX idx_cur_spo ON triples(subject, predicate) WHERE is_current = 1 AND retracted = 0; CREATE INDEX idx_cur_pos ON triples(predicate, object, object_value) WHERE is_current = 1 AND retracted = 0;").unwrap();
                assert!(has_current_count_indexes(&conn).unwrap());
            }
            for filters in [
                vec![],
                vec![("ex:tag", "red")],
                vec![("ex:tag", "ex:ref")],
                vec![("ex:enabled", "true")],
                vec![("ex:enabled", "false")],
                vec![("ex:tag", "red"), ("ex:enabled", "true")],
                vec![("ex:tag", "missing")],
            ] {
                assert_equivalent(&conn, "ex:Class", &filters);
            }
        }
        assert_eq!(
            count_by_class_and_properties(&conn, "ex:Class", &[("ex:tag", "red")]).unwrap(),
            1
        );
        store::assert_triples(&mut conn, &[t("ex:a", "ex:tag", literal("green"))], "test").unwrap();
        assert_equivalent(&conn, "ex:Class", &[("ex:tag", "red")]);
        assert_eq!(
            count_by_class_and_properties(&conn, "ex:Class", &[("ex:tag", "red")]).unwrap(),
            0
        );
        store::retract_triples(
            &mut conn,
            &[t("ex:b", "ex:tag", Object::Iri("ex:ref".into()))],
            "test",
        )
        .unwrap();
        assert_equivalent(&conn, "ex:Class", &[("ex:tag", "ex:ref")]);
        assert_eq!(
            count_by_class_and_properties(&conn, "ex:Class", &[("ex:tag", "ex:ref")]).unwrap(),
            0
        );
        // Bound parameters handle values with SQL metacharacters safely.
        assert_eq!(
            count_by_class_and_properties(&conn, "ex:Class", &[("ex:tag", "'")]).unwrap(),
            0
        );
        conn.execute_batch("DROP INDEX idx_cur_pos;").unwrap();
        assert!(!has_current_count_indexes(&conn).unwrap());
        assert_equivalent(&conn, "ex:Class", &[("ex:tag", "green")]);
        conn.execute_batch("CREATE INDEX idx_cur_pos ON triples(predicate, object, object_value) WHERE is_current = 1 AND retracted = 0; DROP INDEX idx_cur_spo;").unwrap();
        assert!(!has_current_count_indexes(&conn).unwrap());
        assert_equivalent(&conn, "ex:Class", &[("ex:tag", "green")]);
        conn.execute_batch(
            "CREATE INDEX idx_cur_spo ON triples(subject) WHERE is_current = 1 AND retracted = 0;",
        )
        .unwrap();
        assert!(!has_current_count_indexes(&conn).unwrap());
        assert_equivalent(&conn, "ex:Class", &[("ex:tag", "green")]);
        conn.execute_batch("DROP INDEX idx_cur_spo; CREATE INDEX idx_cur_spo ON triples(subject, predicate) WHERE is_current = 1 AND retracted = 0; DROP INDEX idx_cur_pos; CREATE INDEX idx_cur_pos ON triples(predicate, object) WHERE is_current = 1 AND retracted = 0;").unwrap();
        assert!(!has_current_count_indexes(&conn).unwrap());
        assert_equivalent(&conn, "ex:Class", &[("ex:tag", "green")]);
        conn.execute_batch("DROP INDEX idx_cur_pos; CREATE INDEX idx_cur_pos ON triples(predicate, object, object_value) WHERE is_current = 1;").unwrap();
        assert!(!has_current_count_indexes(&conn).unwrap());
        assert_equivalent(&conn, "ex:Class", &[("ex:tag", "green")]);
        conn.execute_batch("DROP VIEW triples_current;").unwrap();
        assert!(count_by_class_and_properties(&conn, "ex:Class", &[("ex:tag", "green")]).is_err());
    }

    #[test]
    fn exact_count_uses_the_readers_consistent_snapshot_during_concurrent_commit() {
        let initial = setup_test_db();
        initial.execute_batch("CREATE INDEX idx_cur_spo ON triples(subject, predicate) WHERE is_current = 1 AND retracted = 0; CREATE INDEX idx_cur_pos ON triples(predicate, object, object_value) WHERE is_current = 1 AND retracted = 0;").unwrap();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("snapshot.db");
        initial
            .execute("VACUUM INTO ?1", [path.to_str().unwrap()])
            .unwrap();
        let reader = Connection::open(&path).unwrap();
        reader.pragma_update(None, "journal_mode", "WAL").unwrap();
        let mut writer = Connection::open(&path).unwrap();
        reader.execute_batch("BEGIN").unwrap();
        let filters = [("ex:channel", "ex:Source")];
        assert_equivalent(&reader, "ex:Class", &filters);
        assert_eq!(
            count_by_class_and_properties(&reader, "ex:Class", &filters).unwrap(),
            0
        );
        store::assert_triples(
            &mut writer,
            &[
                Triple::new("ex:new", "rdf:type", Object::Iri("ex:Class".into())),
                Triple::new("ex:new", "ex:channel", Object::Iri("ex:Source".into())),
            ],
            "test",
        )
        .unwrap();
        assert_equivalent(&reader, "ex:Class", &filters);
        assert_eq!(
            count_by_class_and_properties(&reader, "ex:Class", &filters).unwrap(),
            0
        );
        reader.execute_batch("COMMIT").unwrap();
        assert_equivalent(&reader, "ex:Class", &filters);
        assert_eq!(
            count_by_class_and_properties(&reader, "ex:Class", &filters).unwrap(),
            1
        );
    }

    #[test]
    #[ignore = "synthetic 55k-row performance measurement"]
    fn count_55k_fixture_compares_existing_query_and_index_plan() {
        let mut conn = setup_test_db();
        conn.execute_batch("CREATE INDEX idx_cur_spo ON triples(subject, predicate) WHERE is_current = 1 AND retracted = 0; CREATE INDEX idx_cur_pos ON triples(predicate, object, object_value) WHERE is_current = 1 AND retracted = 0;").unwrap();
        let tx = conn.transaction().unwrap();
        tx.execute(
            "INSERT INTO transactions(origin, created_at) VALUES ('test', 0)",
            [],
        )
        .unwrap();
        let tx_id = tx.last_insert_rowid();
        {
            let mut stmt = tx.prepare("INSERT INTO triples(subject,predicate,object,object_type,tx,origin_id,created_at) VALUES (?1,?2,?3,'iri',?4,1,0)").unwrap();
            for i in 0..55_000 {
                let subject = format!("ex:item{i}");
                stmt.execute(rusqlite::params![subject, "rdf:type", "ex:Class", tx_id])
                    .unwrap();
                stmt.execute(rusqlite::params![subject, "ex:channel", "ex:Source", tx_id])
                    .unwrap();
            }
        }
        tx.commit().unwrap();
        let plan = conn.prepare("EXPLAIN QUERY PLAN SELECT COUNT(DISTINCT t.subject) FROM triples_current t WHERE t.predicate='rdf:type' AND t.object=?1 AND EXISTS (SELECT 1 FROM triples_current p WHERE p.subject=t.subject AND p.predicate=?2 AND (p.object_value=?3 OR p.object=?3))").unwrap()
            .query_map(rusqlite::params!["ex:Class", "ex:channel", "ex:Source"], |r| r.get::<_, String>(3)).unwrap()
            .collect::<std::result::Result<Vec<_>,_>>().unwrap().join(" | ");
        assert!(
            plan.contains("idx_cur_pos")
                && (plan.contains("idx_cur_spo") || plan.contains("idx_spr")),
            "{plan}"
        );
        let start = std::time::Instant::now();
        let old = find_by_class_and_properties(&conn, "ex:Class", &[("ex:channel", "ex:Source")])
            .unwrap();
        let old_ms = start.elapsed().as_millis();
        let start = std::time::Instant::now();
        let count =
            count_by_class_and_properties(&conn, "ex:Class", &[("ex:channel", "ex:Source")])
                .unwrap();
        let count_ms = start.elapsed().as_millis();
        assert_eq!(count, old.len());
        assert_eq!(count, 55_000);
        eprintln!("count_55k old_ms={old_ms} count_ms={count_ms} plan={plan}");
    }

    #[test]
    #[ignore = "synthetic 55k subjects with historical versions"]
    fn count_55k_with_history_compares_current_indexes() {
        let mut conn = setup_test_db();
        conn.execute_batch("CREATE INDEX idx_cur_spo ON triples(subject, predicate) WHERE is_current = 1 AND retracted = 0; CREATE INDEX idx_cur_pos ON triples(predicate, object, object_value) WHERE is_current = 1 AND retracted = 0;").unwrap();
        let tx = conn.transaction().unwrap();
        tx.execute(
            "INSERT INTO transactions(origin, created_at) VALUES ('test', 0)",
            [],
        )
        .unwrap();
        let tx_id = tx.last_insert_rowid();
        {
            let mut stmt = tx.prepare("INSERT INTO triples(subject,predicate,object,object_value,object_type,tx,origin_id,created_at,is_current) VALUES (?1,?2,?3,?4,?5,?6,1,0,?7)").unwrap();
            for i in 0..55_000 {
                let s = format!("ex:item{i}");
                stmt.execute(rusqlite::params![
                    s,
                    "rdf:type",
                    Some("ex:Class"),
                    None::<&str>,
                    "iri",
                    tx_id,
                    1
                ])
                .unwrap();
                stmt.execute(rusqlite::params![
                    s,
                    "ex:origin",
                    None::<&str>,
                    Some("history"),
                    "literal",
                    tx_id,
                    1
                ])
                .unwrap();
                if i % 100 == 0 {
                    stmt.execute(rusqlite::params![
                        s,
                        "rdf:type",
                        Some("ex:Class"),
                        None::<&str>,
                        "iri",
                        tx_id,
                        1
                    ])
                    .unwrap();
                    stmt.execute(rusqlite::params![
                        s,
                        "ex:origin",
                        None::<&str>,
                        Some("history"),
                        "literal",
                        tx_id,
                        1
                    ])
                    .unwrap();
                    stmt.execute(rusqlite::params![
                        s,
                        "ex:rare",
                        None::<&str>,
                        Some("rare"),
                        "literal",
                        tx_id,
                        1
                    ])
                    .unwrap();
                }
                if i == 0 {
                    stmt.execute(rusqlite::params![
                        s,
                        "rdf:type",
                        Some("ex:RareClass"),
                        None::<&str>,
                        "iri",
                        tx_id,
                        1
                    ])
                    .unwrap();
                }
                for _ in 0..8 {
                    stmt.execute(rusqlite::params![
                        s,
                        "ex:origin",
                        None::<&str>,
                        Some("previous"),
                        "literal",
                        tx_id,
                        0
                    ])
                    .unwrap();
                }
            }
            for i in 0..100_000 {
                let s = format!("ex:other{i}");
                stmt.execute(rusqlite::params![
                    s,
                    "rdf:type",
                    Some("ex:OtherClass"),
                    None::<&str>,
                    "iri",
                    tx_id,
                    1
                ])
                .unwrap();
                stmt.execute(rusqlite::params![
                    s,
                    "ex:other",
                    None::<&str>,
                    Some("other"),
                    "literal",
                    tx_id,
                    1
                ])
                .unwrap();
            }
        }
        tx.commit().unwrap();
        conn.execute_batch("ANALYZE triples").unwrap();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("count-55k.db");
        conn.execute("VACUUM INTO ?1", [path.to_str().unwrap()])
            .unwrap();
        drop(conn);
        let filters = [("ex:origin", "history")];
        let forced_sql = "SELECT COUNT(DISTINCT t.subject) FROM triples t INDEXED BY idx_cur_pos WHERE t.is_current=1 AND t.retracted=0 AND t.predicate='rdf:type' AND t.object=?1 AND EXISTS (SELECT 1 FROM triples p INDEXED BY idx_cur_spo WHERE p.is_current=1 AND p.retracted=0 AND p.subject=t.subject AND p.predicate=?2 AND (p.object_value=?3 OR p.object=?3))";
        let join_sql = "SELECT COUNT(DISTINCT t.subject) FROM triples t INDEXED BY idx_cur_pos JOIN triples p INDEXED BY idx_cur_spo ON p.subject=t.subject WHERE t.is_current=1 AND t.retracted=0 AND t.predicate='rdf:type' AND t.object=?1 AND p.is_current=1 AND p.retracted=0 AND p.predicate=?2 AND (p.object_value=?3 OR p.object=?3)";
        let grouped_class_sql = "SELECT COUNT(*) FROM (SELECT t.subject FROM triples t INDEXED BY idx_cur_spo WHERE t.is_current=1 AND t.retracted=0 AND t.predicate='rdf:type' AND t.object=?1 AND EXISTS (SELECT 1 FROM triples p INDEXED BY idx_cur_spo WHERE p.is_current=1 AND p.retracted=0 AND p.subject=t.subject AND p.predicate=?2 AND (p.object_value=?3 OR p.object=?3)) GROUP BY t.subject)";
        let filter_first_sql = "SELECT COUNT(DISTINCT p.subject) FROM triples p INDEXED BY idx_cur_pos WHERE p.is_current=1 AND p.retracted=0 AND p.predicate=?2 AND (p.object_value=?3 OR p.object=?3) AND EXISTS (SELECT 1 FROM triples t INDEXED BY idx_cur_spo WHERE t.is_current=1 AND t.retracted=0 AND t.subject=p.subject AND t.predicate='rdf:type' AND t.object=?1)";
        let grouped_filter_sql = "SELECT COUNT(*) FROM (SELECT p.subject FROM triples p INDEXED BY idx_cur_spo WHERE p.is_current=1 AND p.retracted=0 AND p.predicate=?2 AND (p.object_value=?3 OR p.object=?3) AND EXISTS (SELECT 1 FROM triples t INDEXED BY idx_cur_spo WHERE t.is_current=1 AND t.retracted=0 AND t.subject=p.subject AND t.predicate='rdf:type' AND t.object=?1) GROUP BY p.subject)";
        let default_sql = "SELECT COUNT(DISTINCT t.subject) FROM triples_current t WHERE t.predicate='rdf:type' AND t.object=?1 AND EXISTS (SELECT 1 FROM triples_current p WHERE p.subject=t.subject AND p.predicate=?2 AND (p.object_value=?3 OR p.object=?3))";
        let conn = Connection::open(&path).unwrap();
        for (name, sql) in [
            ("default", default_sql),
            ("forced_exists", forced_sql),
            ("forced_join", join_sql),
            ("grouped_class", grouped_class_sql),
            ("filter_first", filter_first_sql),
            ("grouped_filter", grouped_filter_sql),
        ] {
            let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
            let plan = statement
                .query_map(rusqlite::params!["ex:Class", "ex:origin", "history"], |r| {
                    r.get::<_, String>(3)
                })
                .unwrap()
                .collect::<std::result::Result<Vec<_>, _>>()
                .unwrap();
            eprintln!("count_55k_history_disk strategy={name} plan={plan:?}");
        }
        drop(conn);
        let mut values = vec![Vec::new(); 6];
        for round in 0..6 {
            let order = if round % 2 == 0 {
                [0, 1, 2, 3, 4, 5]
            } else {
                [5, 4, 3, 2, 1, 0]
            };
            for strategy in order {
                // Reopen to clear the SQLite page cache; this does not flush the OS cache.
                let conn = Connection::open(&path).unwrap();
                for warm in [false, true] {
                    let started = std::time::Instant::now();
                    let result = match strategy {
                        0 => count_by_class_and_properties_with_index_choice(
                            &conn, "ex:Class", &filters, false,
                        )
                        .unwrap(),
                        1 => count_by_class_and_properties(&conn, "ex:Class", &filters).unwrap(),
                        _ => conn
                            .query_row(
                                [
                                    join_sql,
                                    grouped_class_sql,
                                    filter_first_sql,
                                    grouped_filter_sql,
                                ][strategy - 2],
                                rusqlite::params!["ex:Class", "ex:origin", "history"],
                                |r| r.get::<_, i64>(0),
                            )
                            .unwrap() as usize,
                    };
                    assert_eq!(result, 55_000);
                    values[strategy].push((warm, started.elapsed().as_micros()));
                }
            }
        }
        for (name, samples) in [
            "default",
            "forced_exists",
            "forced_join",
            "grouped_class",
            "filter_first",
            "grouped_filter",
        ]
        .into_iter()
        .zip(values)
        {
            eprintln!("count_55k_history_disk strategy={name} elapsed_us={samples:?}");
        }
        let mut rare_values = vec![Vec::new(); 4];
        for round in 0..6 {
            let order = if round % 2 == 0 {
                [0, 1, 2, 3]
            } else {
                [3, 2, 1, 0]
            };
            for strategy in order {
                let conn = Connection::open(&path).unwrap();
                for warm in [false, true] {
                    let started = std::time::Instant::now();
                    let sql = [
                        forced_sql,
                        grouped_class_sql,
                        filter_first_sql,
                        grouped_filter_sql,
                    ][strategy];
                    let count: i64 = conn
                        .query_row(
                            sql,
                            rusqlite::params!["ex:Class", "ex:rare", "rare"],
                            |row| row.get(0),
                        )
                        .unwrap();
                    assert_eq!(count, 550);
                    rare_values[strategy].push((warm, started.elapsed().as_micros()));
                }
            }
        }
        for (name, samples) in [
            "forced_exists",
            "grouped_class",
            "filter_first",
            "grouped_filter",
        ]
        .into_iter()
        .zip(rare_values)
        {
            eprintln!("count_550_rare strategy={name} elapsed_us={samples:?}");
        }
        let mut rare_class_values = vec![Vec::new(), Vec::new()];
        for round in 0..6 {
            let order = if round % 2 == 0 { [0, 1] } else { [1, 0] };
            for strategy in order {
                let conn = Connection::open(&path).unwrap();
                for warm in [false, true] {
                    let started = std::time::Instant::now();
                    let sql = if strategy == 0 {
                        forced_sql
                    } else {
                        filter_first_sql
                    };
                    let count: i64 = conn
                        .query_row(
                            sql,
                            rusqlite::params!["ex:RareClass", "ex:origin", "history"],
                            |row| row.get(0),
                        )
                        .unwrap();
                    assert_eq!(count, 1);
                    rare_class_values[strategy].push((warm, started.elapsed().as_micros()));
                }
            }
        }
        for (name, samples) in ["class_first", "filter_first"]
            .into_iter()
            .zip(rare_class_values)
        {
            eprintln!("count_one_rare_class strategy={name} elapsed_us={samples:?}");
        }
        let mut no_history = vec![Vec::new(), Vec::new()];
        for round in 0..8 {
            let order = if round % 2 == 0 { [0, 1] } else { [1, 0] };
            for strategy in order {
                let conn = Connection::open(&path).unwrap();
                for warm in [false, true] {
                    let start = std::time::Instant::now();
                    let result = if strategy == 0 {
                        count_by_class_and_properties_with_index_choice(
                            &conn,
                            "ex:OtherClass",
                            &[("ex:other", "other")],
                            false,
                        )
                        .unwrap()
                    } else {
                        count_by_class_and_properties(
                            &conn,
                            "ex:OtherClass",
                            &[("ex:other", "other")],
                        )
                        .unwrap()
                    };
                    assert_eq!(result, 100_000);
                    no_history[strategy].push((warm, start.elapsed().as_micros()));
                }
            }
        }
        for (name, samples) in ["default", "forced_exists"].into_iter().zip(no_history) {
            eprintln!("count_100k_no_history strategy={name} elapsed_us={samples:?}");
        }
        {
            let conn = Connection::open(&path).unwrap();
            conn.pragma_update(None, "journal_mode", "WAL").unwrap();
        }
        for round in 0..6 {
            let use_indexes = round % 2 == 1;
            let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
            let read_barrier = barrier.clone();
            let read_path = path.clone();
            let reader = std::thread::spawn(move || {
                let conn = Connection::open(read_path).unwrap();
                read_barrier.wait();
                let start = std::time::Instant::now();
                let count = count_by_class_and_properties_with_index_choice(
                    &conn,
                    "ex:Class",
                    &[("ex:origin", "history")],
                    use_indexes,
                )
                .unwrap();
                (count, start.elapsed().as_micros())
            });
            let mut writer = Connection::open(&path).unwrap();
            writer
                .busy_timeout(std::time::Duration::from_secs(10))
                .unwrap();
            barrier.wait();
            let start = std::time::Instant::now();
            for i in 0..50 {
                let subject = format!("ex:write-{round}-{i}");
                store::assert_triples(
                    &mut writer,
                    &[
                        Triple::new(&subject, "rdf:type", Object::Iri("ex:WriteClass".into())),
                        Triple::new(&subject, "ex:value", Object::Integer(i)),
                    ],
                    "test",
                )
                .unwrap();
            }
            let write_us = start.elapsed().as_micros();
            let (count, read_us) = reader.join().unwrap();
            assert_eq!(count, 55_000);
            eprintln!("count_concurrent_write round={round} current_indexes={use_indexes} writes=50 write_us={write_us} read_us={read_us}");
        }
    }
}

pub fn find_entities_by_class_with_date_range(
    conn: &Connection,
    class_iri: &str,
    from_millis: Option<i64>,
    to_millis: Option<i64>,
    include_retracted: bool,
) -> Result<Vec<String>> {
    let table = if include_retracted {
        "triples"
    } else {
        "triples_current"
    };

    let mut conditions = String::from("predicate = 'rdf:type' AND object = ?1");

    if from_millis.is_some() {
        conditions.push_str(" AND created_at >= ?2");
    }
    if to_millis.is_some() {
        let param_num = if from_millis.is_some() { 3 } else { 2 };
        conditions.push_str(&format!(" AND created_at <= ?{}", param_num));
    }

    let sql = format!("SELECT DISTINCT subject FROM {table} WHERE {}", conditions);

    let mut stmt = conn.prepare(&sql)?;

    let entities: Vec<String> = match (from_millis, to_millis) {
        (Some(from), Some(to)) => stmt
            .query_map(rusqlite::params![class_iri, from, to], |row| row.get(0))?
            .collect::<std::result::Result<Vec<_>, _>>()?,
        (Some(from), None) => stmt
            .query_map(rusqlite::params![class_iri, from], |row| row.get(0))?
            .collect::<std::result::Result<Vec<_>, _>>()?,
        (None, Some(to)) => stmt
            .query_map(rusqlite::params![class_iri, to], |row| row.get(0))?
            .collect::<std::result::Result<Vec<_>, _>>()?,
        (None, None) => stmt
            .query_map(rusqlite::params![class_iri], |row| row.get(0))?
            .collect::<std::result::Result<Vec<_>, _>>()?,
    };

    Ok(entities)
}

pub fn find_by_class_iris_and_properties_with_options(
    conn: &Connection,
    class_iris: &[&str],
    properties: &[PropertyFilter<'_>],
    include_retracted: bool,
    limit: usize,
    offset: usize,
    sort: Option<&SortSpec>,
) -> Result<(Vec<String>, usize)> {
    if properties.is_empty() || class_iris.is_empty() {
        return Ok((Vec::new(), 0));
    }

    let table = if include_retracted {
        "triples"
    } else {
        "triples_current"
    };

    let class_placeholders = class_iris
        .iter()
        .map(|_| "?")
        .collect::<Vec<_>>()
        .join(", ");
    let mut joins = String::new();
    let mut join_params: Vec<SqlValue> = Vec::new();
    let mut where_clause = format!(
        "WHERE t0.predicate = 'rdf:type' \
         AND t0.object IN ({class_placeholders})"
    );
    let mut where_params: Vec<SqlValue> = class_iris
        .iter()
        .map(|iri| SqlValue::Text(iri.to_string()))
        .collect();

    for (i, filter) in properties.iter().enumerate() {
        let n = i + 1;
        let optional = filter.is_optional();

        if optional {
            joins.push_str(&format!(
                "\n         LEFT JOIN {table} t{n} ON t0.subject = t{n}.subject \
                 AND t{n}.predicate = ?"
            ));
            join_params.push(SqlValue::Text(filter.prop_iri().to_string()));
        } else {
            joins.push_str(&format!(
                "\n         INNER JOIN {table} t{n} ON t0.subject = t{n}.subject"
            ));
            where_clause.push_str(&format!("\n           AND t{n}.predicate = ?"));
            where_params.push(SqlValue::Text(filter.prop_iri().to_string()));
        }
    }

    for (i, filter) in properties.iter().enumerate() {
        let n = i + 1;
        match filter {
            PropertyFilter::Compare(_, value, op) => {
                let base = base_op(op);
                if base == "exists" {
                    // INNER JOIN already ensures the property exists — no value condition needed
                } else if base == "not_exists" {
                    where_clause.push_str(&format!("\n           AND t{n}.predicate IS NULL"));
                } else {
                    let optional = is_optional_op(op);
                    let value_cond =
                        build_value_condition_fragment(n, value, base, &mut where_params)?;
                    if optional {
                        where_clause.push_str(&format!(
                            "\n           AND (t{n}.predicate IS NULL OR {value_cond})"
                        ));
                    } else {
                        where_clause.push_str(&format!("\n           AND {value_cond}"));
                    }
                }
            }
            PropertyFilter::NotIn(_, values) if !values.is_empty() => {
                let phs = values.iter().map(|_| "?").collect::<Vec<_>>().join(", ");
                for v in *values {
                    where_params.push(SqlValue::Text(v.to_string()));
                }
                for v in *values {
                    where_params.push(SqlValue::Text(v.to_string()));
                }
                where_clause.push_str(&format!(
                    "\n           AND (t{n}.object IS NULL OR t{n}.object NOT IN ({phs})) \
                     AND (t{n}.object_value IS NULL OR t{n}.object_value NOT IN ({phs}))"
                ));
            }
            PropertyFilter::NotIn(_, _) => {}
        }
    }

    // Sort join (comes before filter joins in SQL so its param is first)
    let sort_join = if sort.is_some() {
        format!(
            "\n         LEFT JOIN {table} tsort ON t0.subject = tsort.subject \
             AND tsort.predicate = ?"
        )
    } else {
        String::new()
    };
    let mut sort_join_param: Vec<SqlValue> = sort
        .map(|s| vec![SqlValue::Text(s.property_iri.clone())])
        .unwrap_or_default();

    // params order: sort join param, filter join params, where params
    sort_join_param.extend(join_params);
    let params: Vec<SqlValue> = sort_join_param.into_iter().chain(where_params).collect();

    let count_query = format!(
        "SELECT COUNT(*) FROM \
         (SELECT DISTINCT t0.subject FROM {table} t0{sort_join}{joins}\n         {where_clause})"
    );
    let total: usize = conn.query_row(
        &count_query,
        rusqlite::params_from_iter(params.iter()),
        |row| row.get::<_, i64>(0),
    )? as usize;

    let limit_val: i64 = if limit == usize::MAX {
        -1
    } else {
        limit as i64
    };
    let mut data_params = params;
    data_params.push(SqlValue::Integer(limit_val));
    data_params.push(SqlValue::Integer(offset as i64));

    let entities: Vec<String> = if let Some(s) = sort {
        let dir = match s.direction {
            SortDirection::Asc => "ASC",
            SortDirection::Desc => "DESC",
        };
        let inner = format!(
            "SELECT DISTINCT t0.subject, COALESCE(tsort.object_value, tsort.object) AS _sort \
             FROM {table} t0{sort_join}{joins}\n         {where_clause}"
        );
        let data_query =
            format!("SELECT subject FROM ({inner}) ORDER BY _sort {dir} LIMIT ? OFFSET ?");
        let mut stmt = conn.prepare(&data_query)?;
        let rows: std::result::Result<Vec<_>, _> = stmt
            .query_map(rusqlite::params_from_iter(data_params.iter()), |row| {
                row.get(0)
            })?
            .collect();
        rows?
    } else {
        let data_query = format!(
            "SELECT DISTINCT t0.subject FROM {table} t0{joins}\n         \
             {where_clause}\n         LIMIT ? OFFSET ?"
        );
        let mut stmt = conn.prepare(&data_query)?;
        let rows: std::result::Result<Vec<_>, _> = stmt
            .query_map(rusqlite::params_from_iter(data_params.iter()), |row| {
                row.get(0)
            })?
            .collect();
        rows?
    };

    Ok((entities, total))
}

/// Find entities matching all given property filters, without any class restriction.
pub fn find_by_properties_with_options(
    conn: &Connection,
    properties: &[PropertyFilter<'_>],
    include_retracted: bool,
    limit: usize,
    offset: usize,
) -> Result<(Vec<String>, usize)> {
    if properties.is_empty() {
        return Ok((Vec::new(), 0));
    }

    let table = if include_retracted {
        "triples"
    } else {
        "triples_current"
    };

    let mut joins = String::new();
    let mut join_params: Vec<SqlValue> = Vec::new();
    let mut where_clause = String::new();
    let mut where_params: Vec<SqlValue> = Vec::new();

    for (i, filter) in properties.iter().enumerate() {
        let optional = filter.is_optional();

        let base = if let PropertyFilter::Compare(_, _, op) = filter {
            base_op(op)
        } else {
            "="
        };

        if i == 0 && base == "not_exists" {
            where_clause.push_str(&format!(
                "\n         WHERE t0.predicate = 'rdf:type'\
                 \n           AND NOT EXISTS (\
                 \n               SELECT 1 FROM {table} t_ne\
                 \n               WHERE t_ne.subject = t0.subject\
                 \n               AND t_ne.predicate = ?)"
            ));
            where_params.push(SqlValue::Text(filter.prop_iri().to_string()));
        } else if i == 0 {
            where_clause.push_str(&format!("\n         WHERE t{i}.predicate = ?"));
            where_params.push(SqlValue::Text(filter.prop_iri().to_string()));
        } else if optional {
            joins.push_str(&format!(
                "\n         LEFT JOIN {table} t{i} ON t0.subject = t{i}.subject \
                 AND t{i}.predicate = ?"
            ));
            join_params.push(SqlValue::Text(filter.prop_iri().to_string()));
        } else {
            joins.push_str(&format!(
                "\n         INNER JOIN {table} t{i} ON t0.subject = t{i}.subject"
            ));
            where_clause.push_str(&format!("\n           AND t{i}.predicate = ?"));
            where_params.push(SqlValue::Text(filter.prop_iri().to_string()));
        }
    }

    for (i, filter) in properties.iter().enumerate() {
        match filter {
            PropertyFilter::Compare(_, value, op) => {
                let base = base_op(op);
                if base == "exists" {
                    // INNER JOIN (or first-filter WHERE) already ensures the property exists
                } else if base == "not_exists" {
                    if i > 0 {
                        where_clause.push_str(&format!("\n           AND t{i}.predicate IS NULL"));
                    }
                    // i == 0: handled in the first loop via NOT EXISTS subquery
                } else {
                    let optional = is_optional_op(op);
                    let value_cond =
                        build_value_condition_fragment(i, value, base, &mut where_params)?;
                    if optional && i > 0 {
                        where_clause.push_str(&format!(
                            "\n           AND (t{i}.predicate IS NULL OR {value_cond})"
                        ));
                    } else {
                        where_clause.push_str(&format!("\n           AND {value_cond}"));
                    }
                }
            }
            PropertyFilter::NotIn(_, values) if !values.is_empty() => {
                let phs = values.iter().map(|_| "?").collect::<Vec<_>>().join(", ");
                for v in *values {
                    where_params.push(SqlValue::Text(v.to_string()));
                }
                for v in *values {
                    where_params.push(SqlValue::Text(v.to_string()));
                }
                where_clause.push_str(&format!(
                    "\n           AND (t{i}.object IS NULL OR t{i}.object NOT IN ({phs})) \
                     AND (t{i}.object_value IS NULL OR t{i}.object_value NOT IN ({phs}))"
                ));
            }
            PropertyFilter::NotIn(_, _) => {}
        }
    }

    // params order must match SQL: JOIN params appear before WHERE params in the query
    let params: Vec<SqlValue> = join_params.into_iter().chain(where_params).collect();

    let count_query = format!(
        "SELECT COUNT(*) FROM (SELECT DISTINCT t0.subject FROM {table} t0{joins}{where_clause})"
    );
    let total: usize = conn.query_row(
        &count_query,
        rusqlite::params_from_iter(params.iter()),
        |row| row.get::<_, i64>(0),
    )? as usize;

    let limit_val: i64 = if limit == usize::MAX {
        -1
    } else {
        limit as i64
    };
    let mut data_params = params;
    data_params.push(SqlValue::Integer(limit_val));
    data_params.push(SqlValue::Integer(offset as i64));

    let data_query = format!(
        "SELECT DISTINCT t0.subject FROM {table} t0{joins}{where_clause}\n         LIMIT ? OFFSET ?"
    );
    let mut stmt = conn.prepare(&data_query)?;
    let entities: Vec<String> = stmt
        .query_map(rusqlite::params_from_iter(data_params.iter()), |row| {
            row.get(0)
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;

    Ok((entities, total))
}

/// Generic: find the most recent instance of `class_iri` that has `guard_predicate` set,
/// ordered by the latest `child_ts_predicate` among its children linked via
/// `child_link_predicate` whose `child_filter_predicate` equals `child_filter_value`.
///
/// Domain-specific predicate names and values are supplied by the caller (OWL layer),
/// keeping this function free of Foundation-specific IRIs.
pub fn find_class_instance_ordered_by_child_timestamp(
    conn: &Connection,
    class_iri: &str,
    guard_predicate: &str,
    child_link_predicate: &str,
    child_ts_predicate: &str,
    child_filter_predicate: &str,
    child_filter_value: &str,
) -> Result<Option<String>> {
    let sql = "
        SELECT conv.subject
        FROM triples_current conv
        WHERE conv.predicate = 'rdf:type'
          AND conv.object = ?1
          AND EXISTS (
              SELECT 1 FROM triples_current h
              WHERE h.subject = conv.subject
                AND h.predicate = ?2
          )
        ORDER BY (
            SELECT MAX(t_sent.object_value)
            FROM triples_current t_conv
            JOIN triples_current t_sent ON t_sent.subject = t_conv.subject
              AND t_sent.predicate = ?4
            JOIN triples_current t_role ON t_role.subject = t_conv.subject
              AND t_role.predicate = ?5
              AND t_role.object_value = ?6
            WHERE t_conv.predicate = ?3
              AND t_conv.object = conv.subject
        ) DESC NULLS LAST
        LIMIT 1
    ";
    let mut stmt = conn.prepare(sql)?;
    let mut rows = stmt.query(rusqlite::params![
        class_iri,
        guard_predicate,
        child_link_predicate,
        child_ts_predicate,
        child_filter_predicate,
        child_filter_value,
    ])?;
    Ok(rows
        .next()?
        .map(|row| row.get::<_, String>(0))
        .transpose()?)
}

/// Generic: find subjects that are linked to `parent_iri` via `link_predicate`,
/// ordered newest-first by `order_predicate` on those subjects.
///
/// Domain-specific predicate names are supplied by the caller (OWL layer),
/// keeping this function free of Foundation-specific IRIs.
pub fn find_subjects_linked_to_ordered_by(
    conn: &Connection,
    parent_iri: &str,
    link_predicate: &str,
    order_predicate: &str,
    limit: usize,
    offset: usize,
) -> Result<Vec<String>> {
    // Seek the current reverse links first, then inspect the ordering property
    // only for matching subjects. IRI/blank objects and literal values occupy
    // separate EAVTO columns. Both branches can use the current predicate index.
    let sql = "
        WITH matches(subject) AS (
            SELECT subject FROM triples_current WHERE predicate = ?1 AND object = ?2
            UNION
            SELECT subject FROM triples_current
             WHERE predicate = ?1 AND object IS NULL AND object_value = ?2
        )
        SELECT m.subject FROM matches m
        INNER JOIN triples_current t_sent ON t_sent.subject = m.subject AND t_sent.predicate = ?3
        GROUP BY m.subject
        ORDER BY MAX(t_sent.object_value) DESC, m.subject ASC
        LIMIT ?4 OFFSET ?5
    ";
    let limit_i64: i64 = limit.try_into().unwrap_or(-1);
    let mut stmt = conn.prepare(sql)?;
    let iris = stmt
        .query_map(
            rusqlite::params![
                link_predicate,
                parent_iri,
                order_predicate,
                limit_i64,
                offset as i64
            ],
            |row| row.get(0),
        )?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(iris)
}

fn is_optional_op(op: &str) -> bool {
    op.starts_with('?')
}

fn base_op<'a>(op: &'a str) -> &'a str {
    op.strip_prefix('?').unwrap_or(op)
}

fn build_value_condition_fragment(
    n: usize,
    value: &str,
    base_op: &str,
    params: &mut Vec<SqlValue>,
) -> Result<String> {
    let sql_op = validate_operator(base_op)
        .map_err(|_| format!("Invalid operator '{base_op}': must be one of =, !=, >=, <=, >, <"))?;

    if let Some(date_filter) = normalize_date_filter(value) {
        match date_filter {
            DateFilter::Date(date_str) => {
                params.push(SqlValue::Text(date_str));
                Ok(format!("substr(t{n}.object_value, 1, 10) {sql_op} ?"))
            }
            DateFilter::DateTime(epoch) => {
                params.push(SqlValue::Integer(epoch));
                Ok(format!("unixepoch(t{n}.object_value) {sql_op} ?"))
            }
        }
    } else if value == "true" || value == "false" {
        let bool_val: i64 = if value == "true" { 1 } else { 0 };
        if base_op == "!=" {
            params.push(SqlValue::Text(value.to_string()));
            params.push(SqlValue::Text(value.to_string()));
            params.push(SqlValue::Integer(bool_val));
            Ok(format!(
                "(t{n}.object_value IS NULL OR t{n}.object_value != ?) \
                 AND (t{n}.object IS NULL OR t{n}.object != ?) \
                 AND (t{n}.object_boolean IS NULL OR t{n}.object_boolean != ?)"
            ))
        } else {
            params.push(SqlValue::Text(value.to_string()));
            params.push(SqlValue::Text(value.to_string()));
            params.push(SqlValue::Integer(bool_val));
            Ok(format!(
                "(t{n}.object_value = ? OR t{n}.object = ? OR t{n}.object_boolean = ?)"
            ))
        }
    } else if let Ok(num) = value.parse::<f64>() {
        // Numeric values are stored in object_number (decimal) or object_integer, with
        // the text representation in object_value. Use CAST so that comparisons like >=
        // are numeric rather than lexicographic.
        let param = SqlValue::Real(num);
        params.push(param.clone());
        params.push(param.clone());
        params.push(param);
        Ok(format!(
            "(CAST(t{n}.object_value AS REAL) {sql_op} ? \
             OR t{n}.object_number {sql_op} ? \
             OR CAST(t{n}.object_integer AS REAL) {sql_op} ?)"
        ))
    } else if base_op == "!=" {
        params.push(SqlValue::Text(value.to_string()));
        params.push(SqlValue::Text(value.to_string()));
        Ok(format!(
            "(t{n}.object_value IS NULL OR t{n}.object_value != ?) \
             AND (t{n}.object IS NULL OR t{n}.object != ?)"
        ))
    } else {
        params.push(SqlValue::Text(value.to_string()));
        params.push(SqlValue::Text(value.to_string()));
        Ok(format!(
            "(t{n}.object_value {sql_op} ? OR t{n}.object {sql_op} ?)"
        ))
    }
}

enum DateFilter {
    Date(String),
    DateTime(i64),
}

fn normalize_date_filter(value: &str) -> Option<DateFilter> {
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(value) {
        return Some(DateFilter::DateTime(dt.timestamp()));
    }
    if let Ok(ndt) = chrono::NaiveDateTime::parse_from_str(value, "%Y-%m-%dT%H:%M:%S") {
        use chrono::TimeZone;
        let epoch = chrono::Local
            .from_local_datetime(&ndt)
            .single()
            .map(|dt| dt.timestamp())
            .unwrap_or_else(|| ndt.and_utc().timestamp());
        return Some(DateFilter::DateTime(epoch));
    }
    if chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d").is_ok() {
        return Some(DateFilter::Date(value.to_string()));
    }
    None
}

fn validate_operator(op: &str) -> std::result::Result<&str, ()> {
    match op {
        "=" | "!=" | ">=" | "<=" | ">" | "<" => Ok(op),
        _ => Err(()),
    }
}

#[allow(dead_code)]
pub fn find_entities_by_attribute_value(
    conn: &Connection,
    attribute: &str,
    value: &str,
) -> Result<Vec<String>> {
    let mut stmt = conn.prepare(
        "SELECT DISTINCT subject
         FROM triples_current
         WHERE predicate = ? AND object_value = ?",
    )?;

    let entities: Vec<String> = stmt
        .query_map([attribute, value], |row| row.get(0))?
        .collect::<std::result::Result<Vec<_>, _>>()?;

    Ok(entities)
}

#[cfg(test)]
mod sort_tests {
    use super::*;
    use crate::eavto::test_helpers::setup_test_db;

    fn ensure_tx(conn: &Connection) -> i64 {
        if let Ok(id) = conn.query_row(
            "SELECT id FROM transactions WHERE origin = 'test' LIMIT 1",
            [],
            |row| row.get::<_, i64>(0),
        ) {
            return id;
        }
        conn.execute(
            "INSERT INTO transactions (origin, created_at) VALUES ('test', 0)",
            [],
        )
        .unwrap();
        conn.last_insert_rowid()
    }

    fn insert_triple(conn: &Connection, subject: &str, predicate: &str, value: &str) {
        let tx = ensure_tx(conn);
        conn.execute(
            "INSERT INTO triples (subject, predicate, object_value, object_type, tx, origin_id, retracted, created_at) \
             VALUES (?1, ?2, ?3, 'literal', ?4, 1, 0, 0)",
            rusqlite::params![subject, predicate, value, tx],
        ).unwrap();
    }

    fn insert_type(conn: &Connection, subject: &str, class: &str) {
        let tx = ensure_tx(conn);
        conn.execute(
            "INSERT INTO triples (subject, predicate, object, object_type, tx, origin_id, retracted, created_at) \
             VALUES (?1, 'rdf:type', ?2, 'iri', ?3, 1, 0, 0)",
            rusqlite::params![subject, class, tx],
        ).unwrap();
    }

    #[test]
    fn sort_by_string_property_ascending_returns_ordered_results() {
        let conn = setup_test_db();
        insert_type(&conn, "ex:B", "ex:Thing");
        insert_type(&conn, "ex:A", "ex:Thing");
        insert_type(&conn, "ex:C", "ex:Thing");
        insert_triple(&conn, "ex:B", "rdfs:label", "B");
        insert_triple(&conn, "ex:A", "rdfs:label", "A");
        insert_triple(&conn, "ex:C", "rdfs:label", "C");

        let sort = SortSpec {
            property_iri: "rdfs:label".to_string(),
            direction: SortDirection::Asc,
        };
        let (results, _) = find_by_class_iris_and_properties_with_options(
            &conn,
            &["ex:Thing"],
            &[PropertyFilter::Compare("rdfs:label", "A", "?>=")],
            false,
            usize::MAX,
            0,
            Some(&sort),
        )
        .unwrap();

        assert_eq!(results, vec!["ex:A", "ex:B", "ex:C"]);
    }

    #[test]
    fn sort_by_string_property_descending_returns_reverse_order() {
        let conn = setup_test_db();
        insert_type(&conn, "ex:B", "ex:Thing");
        insert_type(&conn, "ex:A", "ex:Thing");
        insert_type(&conn, "ex:C", "ex:Thing");
        insert_triple(&conn, "ex:B", "rdfs:label", "B");
        insert_triple(&conn, "ex:A", "rdfs:label", "A");
        insert_triple(&conn, "ex:C", "rdfs:label", "C");

        let sort = SortSpec {
            property_iri: "rdfs:label".to_string(),
            direction: SortDirection::Desc,
        };
        let (results, _) = find_by_class_iris_and_properties_with_options(
            &conn,
            &["ex:Thing"],
            &[PropertyFilter::Compare("rdfs:label", "A", "?>=")],
            false,
            usize::MAX,
            0,
            Some(&sort),
        )
        .unwrap();

        assert_eq!(results, vec!["ex:C", "ex:B", "ex:A"]);
    }

    #[test]
    fn missing_sort_property_value_sorts_last_for_desc() {
        let conn = setup_test_db();
        insert_type(&conn, "ex:HasLabel", "ex:Thing");
        insert_type(&conn, "ex:NoLabel", "ex:Thing");
        insert_triple(&conn, "ex:HasLabel", "rdfs:label", "Z");

        let sort = SortSpec {
            property_iri: "rdfs:label".to_string(),
            direction: SortDirection::Desc,
        };
        let (results, _) = find_by_class_iris_and_properties_with_options(
            &conn,
            &["ex:Thing"],
            &[PropertyFilter::Compare("rdf:type", "ex:Thing", "exists")],
            false,
            usize::MAX,
            0,
            Some(&sort),
        )
        .unwrap();

        assert_eq!(results.last().unwrap(), "ex:NoLabel");
    }

    #[test]
    fn missing_sort_property_value_sorts_first_for_asc() {
        let conn = setup_test_db();
        insert_type(&conn, "ex:HasLabel", "ex:Thing");
        insert_type(&conn, "ex:NoLabel", "ex:Thing");
        insert_triple(&conn, "ex:HasLabel", "rdfs:label", "A");

        let sort = SortSpec {
            property_iri: "rdfs:label".to_string(),
            direction: SortDirection::Asc,
        };
        let (results, _) = find_by_class_iris_and_properties_with_options(
            &conn,
            &["ex:Thing"],
            &[PropertyFilter::Compare("rdf:type", "ex:Thing", "exists")],
            false,
            usize::MAX,
            0,
            Some(&sort),
        )
        .unwrap();

        assert_eq!(results.first().unwrap(), "ex:NoLabel");
    }

    #[test]
    fn no_sort_spec_preserves_existing_behavior() {
        let conn = setup_test_db();
        insert_type(&conn, "ex:X", "ex:Thing");
        insert_triple(&conn, "ex:X", "rdfs:label", "X");

        let (results, total) = find_by_class_iris_and_properties_with_options(
            &conn,
            &["ex:Thing"],
            &[PropertyFilter::Compare("rdfs:label", "X", "=")],
            false,
            usize::MAX,
            0,
            None,
        )
        .unwrap();

        assert_eq!(total, 1);
        assert_eq!(results, vec!["ex:X"]);
    }

    #[test]
    fn sort_by_datetime_property_orders_by_epoch() {
        let conn = setup_test_db();
        insert_type(&conn, "ex:Early", "ex:Thing");
        insert_type(&conn, "ex:Late", "ex:Thing");
        insert_triple(
            &conn,
            "ex:Early",
            "foundation:createdAt",
            "2020-01-01T00:00:00Z",
        );
        insert_triple(
            &conn,
            "ex:Late",
            "foundation:createdAt",
            "2025-06-01T00:00:00Z",
        );

        let sort = SortSpec {
            property_iri: "foundation:createdAt".to_string(),
            direction: SortDirection::Asc,
        };
        let (results, _) = find_by_class_iris_and_properties_with_options(
            &conn,
            &["ex:Thing"],
            &[PropertyFilter::Compare("rdf:type", "ex:Thing", "exists")],
            false,
            usize::MAX,
            0,
            Some(&sort),
        )
        .unwrap();

        assert_eq!(results, vec!["ex:Early", "ex:Late"]);
    }
}

#[cfg(test)]
mod filter_tests {
    use super::*;
    use crate::eavto::test_helpers::setup_test_db;

    fn ensure_tx(conn: &Connection) -> i64 {
        if let Ok(id) = conn.query_row(
            "SELECT id FROM transactions WHERE origin = 'test' LIMIT 1",
            [],
            |row| row.get::<_, i64>(0),
        ) {
            return id;
        }
        conn.execute(
            "INSERT INTO transactions (origin, created_at) VALUES ('test', 0)",
            [],
        )
        .unwrap();
        conn.last_insert_rowid()
    }

    fn insert_type(conn: &Connection, subject: &str, class: &str) {
        let tx = ensure_tx(conn);
        conn.execute(
            "INSERT INTO triples (subject, predicate, object, object_type, tx, origin_id, retracted, created_at) \
             VALUES (?1, 'rdf:type', ?2, 'iri', ?3, 1, 0, 0)",
            rusqlite::params![subject, class, tx],
        ).unwrap();
    }

    fn insert_decimal(conn: &Connection, subject: &str, predicate: &str, value: f64) {
        let tx = ensure_tx(conn);
        conn.execute(
            "INSERT INTO triples (subject, predicate, object_value, object_datatype, object_number, \
             object_type, tx, origin_id, retracted, created_at) \
             VALUES (?1, ?2, ?3, 'xsd:decimal', ?4, 'literal', ?5, 1, 0, 0)",
            rusqlite::params![subject, predicate, value.to_string(), value, tx],
        ).unwrap();
    }

    fn insert_integer(conn: &Connection, subject: &str, predicate: &str, value: i64) {
        let tx = ensure_tx(conn);
        conn.execute(
            "INSERT INTO triples (subject, predicate, object_value, object_datatype, object_integer, \
             object_type, tx, origin_id, retracted, created_at) \
             VALUES (?1, ?2, ?3, 'xsd:integer', ?4, 'literal', ?5, 1, 0, 0)",
            rusqlite::params![subject, predicate, value.to_string(), value, tx],
        ).unwrap();
    }

    #[test]
    fn numeric_eq_matches_decimal_stored_in_object_number() {
        let conn = setup_test_db();
        insert_type(&conn, "ex:P1", "ex:Payment");
        insert_decimal(&conn, "ex:P1", "ex:amount", 128.7);
        insert_type(&conn, "ex:P2", "ex:Payment");
        insert_decimal(&conn, "ex:P2", "ex:amount", 200.0);

        let (results, total) = find_by_class_iris_and_properties_with_options(
            &conn,
            &["ex:Payment"],
            &[PropertyFilter::Compare("ex:amount", "128.7", "=")],
            false,
            100,
            0,
            None,
        )
        .unwrap();

        assert_eq!(total, 1);
        assert!(results.contains(&"ex:P1".to_string()));
        assert!(!results.contains(&"ex:P2".to_string()));
    }

    #[test]
    fn numeric_gte_uses_numeric_comparison_not_lexicographic() {
        // Lexicographic: "9" > "128.7" (wrong). Numeric: 9.0 < 128.7 (correct).
        let conn = setup_test_db();
        insert_type(&conn, "ex:A", "ex:Thing");
        insert_decimal(&conn, "ex:A", "ex:val", 9.0);
        insert_type(&conn, "ex:B", "ex:Thing");
        insert_decimal(&conn, "ex:B", "ex:val", 100.0);
        insert_type(&conn, "ex:C", "ex:Thing");
        insert_decimal(&conn, "ex:C", "ex:val", 200.0);

        let (results, _) = find_by_class_iris_and_properties_with_options(
            &conn,
            &["ex:Thing"],
            &[PropertyFilter::Compare("ex:val", "100.0", ">=")],
            false,
            100,
            0,
            None,
        )
        .unwrap();

        assert!(
            !results.contains(&"ex:A".to_string()),
            "9 < 100, must be excluded"
        );
        assert!(
            results.contains(&"ex:B".to_string()),
            "100 >= 100, must be included"
        );
        assert!(
            results.contains(&"ex:C".to_string()),
            "200 >= 100, must be included"
        );
    }

    #[test]
    fn numeric_eq_matches_integer_stored_in_object_integer() {
        let conn = setup_test_db();
        insert_type(&conn, "ex:X", "ex:Thing");
        insert_integer(&conn, "ex:X", "ex:count", 42);
        insert_type(&conn, "ex:Y", "ex:Thing");
        insert_integer(&conn, "ex:Y", "ex:count", 99);

        let (results, total) = find_by_class_iris_and_properties_with_options(
            &conn,
            &["ex:Thing"],
            &[PropertyFilter::Compare("ex:count", "42", "=")],
            false,
            100,
            0,
            None,
        )
        .unwrap();

        assert_eq!(total, 1);
        assert!(results.contains(&"ex:X".to_string()));
        assert!(!results.contains(&"ex:Y".to_string()));
    }

    #[test]
    fn exists_filter_includes_only_entities_with_property() {
        let conn = setup_test_db();
        insert_type(&conn, "ex:WithProp", "ex:Thing");
        insert_decimal(&conn, "ex:WithProp", "ex:amount", 100.0);
        insert_type(&conn, "ex:NoProp", "ex:Thing");

        let (results, _) = find_by_class_iris_and_properties_with_options(
            &conn,
            &["ex:Thing"],
            &[PropertyFilter::Compare("ex:amount", "", "exists")],
            false,
            100,
            0,
            None,
        )
        .unwrap();

        assert!(results.contains(&"ex:WithProp".to_string()));
        assert!(!results.contains(&"ex:NoProp".to_string()));
    }

    #[test]
    fn not_exists_filter_includes_only_entities_without_property() {
        let conn = setup_test_db();
        insert_type(&conn, "ex:WithProp", "ex:Thing");
        insert_decimal(&conn, "ex:WithProp", "ex:amount", 100.0);
        insert_type(&conn, "ex:NoProp", "ex:Thing");

        let (results, _) = find_by_class_iris_and_properties_with_options(
            &conn,
            &["ex:Thing"],
            &[PropertyFilter::Compare("ex:amount", "", "not_exists")],
            false,
            100,
            0,
            None,
        )
        .unwrap();

        assert!(!results.contains(&"ex:WithProp".to_string()));
        assert!(results.contains(&"ex:NoProp".to_string()));
    }
}
