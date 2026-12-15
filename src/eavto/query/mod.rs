mod action_observations;
mod bounded_properties;
mod entity_revision;
mod execution_history;
mod fact_existence;
mod filtered_references;
mod find;
mod historical_identity;
mod history_selection;
mod integrity_batch;
mod integrity_candidates;
mod literal_candidates;
mod observation_aggregate;
mod predicate_replay;
mod records;
mod reference_pairs;
mod reference_single;
mod related_projection;
mod relation_integer_page;
mod type_batch;
mod union_page;

pub use action_observations::*;
pub use bounded_properties::*;
pub use entity_revision::*;
pub use execution_history::*;
pub use fact_existence::*;
pub use filtered_references::*;
pub use find::*;
pub use historical_identity::*;
pub use history_selection::*;
pub use integrity_batch::*;
pub use integrity_candidates::*;
pub use literal_candidates::*;
pub use observation_aggregate::*;
pub use predicate_replay::*;
pub use records::*;
pub use reference_pairs::*;
pub use reference_single::*;
pub use related_projection::*;
pub use relation_integer_page::*;
pub use type_batch::*;
pub use union_page::*;

pub fn current_snapshot_tx(conn: &Connection) -> Result<i64> {
    Ok(
        conn.query_row("SELECT COALESCE(MAX(tx), 0) FROM triples", [], |row| {
            row.get(0)
        })?,
    )
}

/// Returns the registered provenance name for an EAVTO origin identifier.
pub fn get_origin_name(conn: &Connection, origin_id: i64) -> Result<Option<String>> {
    match conn.query_row(
        "SELECT name FROM origins WHERE id = ?1",
        [origin_id],
        |row| row.get(0),
    ) {
        Ok(name) => Ok(Some(name)),
        Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
        Err(error) => Err(Box::new(error)),
    }
}

#[cfg(test)]
mod related_projection_tests {
    use super::*;
    use crate::eavto::{store, test_helpers::setup_test_db, Object, Triple};

    unsafe extern "C" fn capture_sql(
        _: u32,
        ctx: *mut std::ffi::c_void,
        stmt: *mut std::ffi::c_void,
        _: *mut std::ffi::c_void,
    ) -> i32 {
        let expanded =
            rusqlite::ffi::sqlite3_expanded_sql(stmt as *mut rusqlite::ffi::sqlite3_stmt);
        if !expanded.is_null() {
            let sql = std::ffi::CStr::from_ptr(expanded)
                .to_string_lossy()
                .into_owned();
            if sql.contains("latest_relation AS") {
                *(ctx as *mut String) = sql;
            }
            rusqlite::ffi::sqlite3_free(expanded as *mut _);
        }
        0
    }

    fn print_baseline_plan(conn: &rusqlite::Connection, sql: &str) {
        assert!(!sql.is_empty());
        for row in conn
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap()
            .query_map([], |r| r.get::<_, String>(3))
            .unwrap()
        {
            println!("baseline plan: {}", row.unwrap());
        }
    }

    #[test]
    fn outgoing_sender_reference_candidate_matches_historical_projection() {
        use rusqlite::StatementStatus::VmStep;
        let mut conn = setup_test_db();
        conn.execute_batch("CREATE INDEX IF NOT EXISTS idx_pos ON triples(predicate,object,object_value,subject,tx,origin_id); CREATE INDEX IF NOT EXISTS idx_spo ON triples(subject,predicate,object,object_value,tx,origin_id);").unwrap();
        let iri = |s: &str, p: &str, o: &str| Triple::new(s, p, Object::Iri(o.into()));
        let lit = |s: &str, p: &str, v: &str| {
            Triple::new(
                s,
                p,
                Object::Literal {
                    value: v.into(),
                    datatype: Some("xsd:string".into()),
                    language: None,
                },
            )
        };
        let mut facts = Vec::new();
        let mut parents = Vec::new();
        for i in 0..20 {
            let m = format!("test:m{i:02}");
            parents.push(m.clone());
            for j in 0..if i == 0 { 100 } else { 2 } {
                let person = format!("test:p{i:02}_{j}");
                facts.extend([
                    iri(&m, "test:sender", &person),
                    iri(&person, "rdf:type", "test:Person"),
                    lit(&person, "rdfs:label", if j == 0 { "Alice" } else { "Bob" }),
                ]);
            }
        }
        store::assert_triples(&mut conn, &facts, "test").unwrap();
        let historical_tx = current_snapshot_tx(&conn).unwrap();
        store::assert_triples(
            &mut conn,
            &[
                lit("test:p00_0", "rdfs:label", "Zed"),
                lit("test:p00_0", "rdfs:label", "Zed2"),
            ],
            "test",
        )
        .unwrap();
        store::retract_triples(
            &mut conn,
            &[iri("test:m01", "test:sender", "test:p01_0")],
            "test",
        )
        .unwrap();
        store::assert_triples(
            &mut conn,
            &[iri("test:m02", "test:sender", "test:p03_0")],
            "test",
        )
        .unwrap();
        store::assert_triples(
            &mut conn,
            &[Triple::new(
                "test:p04_0",
                "rdfs:label",
                Object::Literal {
                    value: "Ada".into(),
                    datatype: Some("xsd:token".into()),
                    language: None,
                },
            )],
            "test",
        )
        .unwrap();
        store::retract_triples(
            &mut conn,
            &[
                lit("test:p19_0", "rdfs:label", "Alice"),
                lit("test:p19_1", "rdfs:label", "Bob"),
            ],
            "test",
        )
        .unwrap();
        conn.execute_batch("BEGIN").unwrap();
        let current_tx = current_snapshot_tx(&conn).unwrap();
        for tx in [historical_tx, current_tx] {
            let fields = [
                RelatedProjectionField {
                    key: "label".into(),
                    predicate: "rdfs:label".into(),
                },
                RelatedProjectionField {
                    key: "optional".into(),
                    predicate: "test:missing".into(),
                },
            ];
            let baseline_steps = std::sync::atomic::AtomicUsize::new(0);
            unsafe extern "C" fn progress(p: *mut std::ffi::c_void) -> i32 {
                (*(p as *const std::sync::atomic::AtomicUsize))
                    .fetch_add(1000, std::sync::atomic::Ordering::Relaxed);
                0
            }
            unsafe {
                rusqlite::ffi::sqlite3_progress_handler(
                    conn.handle(),
                    1000,
                    Some(progress),
                    &baseline_steps as *const _ as *mut _,
                );
            }
            let mut baseline_sql = String::new();
            unsafe {
                rusqlite::ffi::sqlite3_trace_v2(
                    conn.handle(),
                    rusqlite::ffi::SQLITE_TRACE_STMT,
                    Some(capture_sql),
                    &mut baseline_sql as *mut _ as *mut _,
                );
            }
            super::related_projection::FORCE_GENERIC_PROJECTION.with(|v| v.set(true));
            let started = std::time::Instant::now();
            let baseline = get_related_projection_page(
                &conn,
                &parents,
                "test:sender",
                "outgoing",
                "test:Person",
                "rdfs:label",
                "asc",
                &fields,
                1,
                tx,
            )
            .unwrap();
            let baseline_us = started.elapsed().as_micros();
            super::related_projection::FORCE_GENERIC_PROJECTION.with(|v| v.set(false));
            unsafe {
                rusqlite::ffi::sqlite3_progress_handler(
                    conn.handle(),
                    0,
                    None,
                    std::ptr::null_mut(),
                );
                rusqlite::ffi::sqlite3_trace_v2(conn.handle(), 0, None, std::ptr::null_mut());
            }
            print_baseline_plan(&conn, &baseline_sql);
            let fast_steps = std::sync::atomic::AtomicUsize::new(0);
            let mut fast_generic_sql = String::new();
            unsafe {
                rusqlite::ffi::sqlite3_progress_handler(
                    conn.handle(),
                    1000,
                    Some(progress),
                    &fast_steps as *const _ as *mut _,
                );
                rusqlite::ffi::sqlite3_trace_v2(
                    conn.handle(),
                    rusqlite::ffi::SQLITE_TRACE_STMT,
                    Some(capture_sql),
                    &mut fast_generic_sql as *mut _ as *mut _,
                );
            }
            let fast_start = std::time::Instant::now();
            let optimized = get_related_projection_page(
                &conn,
                &parents,
                "test:sender",
                "outgoing",
                "test:Person",
                "rdfs:label",
                "asc",
                &fields,
                1,
                tx,
            )
            .unwrap();
            let fast_us = fast_start.elapsed().as_micros();
            unsafe {
                rusqlite::ffi::sqlite3_progress_handler(
                    conn.handle(),
                    0,
                    None,
                    std::ptr::null_mut(),
                );
                rusqlite::ffi::sqlite3_trace_v2(conn.handle(), 0, None, std::ptr::null_mut());
            }
            assert!(
                fast_generic_sql.is_empty(),
                "must use outgoing top-one route"
            );
            assert_eq!(optimized, baseline);
            println!("actual_api snapshot={} baseline_us={} baseline_steps_approx={} fast_us={} fast_steps_approx={}",tx,baseline_us,baseline_steps.load(std::sync::atomic::Ordering::Relaxed),fast_us,fast_steps.load(std::sync::atomic::Ordering::Relaxed));
            let sql="SELECT r.object, (SELECT MIN(o.object_value) FROM triples o WHERE o.subject=r.object AND o.predicate='rdfs:label' AND o.tx=(SELECT MAX(o2.tx) FROM triples o2 WHERE o2.subject=o.subject AND o2.predicate=o.predicate AND o2.tx<=?2) AND o.retracted=0) AS label FROM triples r WHERE r.subject=?1 AND r.predicate='test:sender' AND r.tx=(SELECT MAX(r2.tx) FROM triples r2 WHERE r2.subject=r.subject AND r2.predicate=r.predicate AND r2.tx<=?2) AND r.retracted=0 AND r.object_type='iri' AND EXISTS(SELECT 1 FROM triples typ WHERE typ.subject=r.object AND typ.predicate='rdf:type' AND typ.object='test:Person' AND typ.object_type='iri' AND typ.retracted=0 AND typ.tx=(SELECT MAX(t2.tx) FROM triples t2 WHERE t2.subject=typ.subject AND t2.predicate=typ.predicate AND t2.tx<=?2)) AND EXISTS(SELECT 1 FROM triples o WHERE o.subject=r.object AND o.predicate='rdfs:label' AND o.retracted=0 AND o.tx=(SELECT MAX(o2.tx) FROM triples o2 WHERE o2.subject=o.subject AND o2.predicate=o.predicate AND o2.tx<=?2)) ORDER BY label ASC,r.object ASC LIMIT 1";
            let mut stmt = conn.prepare(sql).unwrap();
            let mut steps = 0;
            let start = std::time::Instant::now();
            let mut hydrate=conn.prepare("SELECT object_value,object_datatype FROM triples WHERE subject=?1 AND predicate='rdfs:label' AND object_type='literal' AND tx=(SELECT MAX(tx) FROM triples WHERE subject=?1 AND predicate='rdfs:label' AND tx<=?2) AND retracted=0 ORDER BY object_value LIMIT 1").unwrap();
            for parent in &parents {
                use rusqlite::OptionalExtension;
                stmt.reset_status(VmStep);
                let selected: Option<(String, String)> = stmt
                    .query_row(rusqlite::params![parent, tx], |r| {
                        Ok((r.get(0)?, r.get(1)?))
                    })
                    .optional()
                    .unwrap();
                steps += stmt.get_status(VmStep);
                let original = baseline.iter().find(|x| x.parent_iri == *parent);
                assert_eq!(selected.is_some(), original.is_some());
                if let Some((id, _sort)) = selected {
                    hydrate.reset_status(VmStep);
                    let (label, datatype): (String, Option<String>) = hydrate
                        .query_row(rusqlite::params![&id, tx], |r| Ok((r.get(0)?, r.get(1)?)))
                        .unwrap();
                    steps += hydrate.get_status(VmStep);
                    let original = original.unwrap();
                    assert_eq!(id, original.related_entity_iri);
                    assert_eq!(label, original.fields["label"].value);
                    assert_eq!(datatype, original.fields["label"].datatype);
                    assert!(!original.fields.contains_key("optional"));
                    let absent:Option<String>=conn.query_row("SELECT object_value FROM triples WHERE subject=?1 AND predicate='test:missing' AND tx=(SELECT MAX(tx) FROM triples WHERE subject=?1 AND predicate='test:missing' AND tx<=?2) AND retracted=0 AND object_type='literal' ORDER BY object_value LIMIT 1",rusqlite::params![id,tx],|r|r.get(0)).optional().unwrap();
                    assert_eq!(absent, None);
                }
            }
            println!("sender_parents={} largest_fanout=100 other_fanout=2 baseline_steps_approx={} candidate_steps={} baseline_us={} candidate_us={}",parents.len(),baseline_steps.load(std::sync::atomic::Ordering::Relaxed),steps,baseline_us,start.elapsed().as_micros());
            for row in conn
                .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
                .unwrap()
                .query_map(rusqlite::params![&parents[0], tx], |r| {
                    r.get::<_, String>(3)
                })
                .unwrap()
            {
                println!("sender plan: {}", row.unwrap());
            }
        }
        conn.execute_batch("ROLLBACK").unwrap();
    }

    #[test]
    fn outgoing_top_one_matches_generic_for_rdf_values_and_fallbacks() {
        let mut conn = setup_test_db();
        let iri = |s: &str, p: &str, o: &str| Triple::new(s, p, Object::Iri(o.into()));
        let literal = |s: &str, p: &str, v: &str, dt: &str| {
            Triple::new(
                s,
                p,
                Object::Literal {
                    value: v.into(),
                    datatype: Some(dt.into()),
                    language: None,
                },
            )
        };
        store::assert_triples(
            &mut conn,
            &[
                iri("t:owner", "t:sender", "t:a"),
                iri("t:owner", "t:sender", "t:b"),
                iri("t:a", "rdf:type", "t:Person"),
                iri("t:b", "rdf:type", "t:Person"),
                literal("t:a", "t:sort", "same", "xsd:string"),
                literal("t:b", "t:sort", "same", "xsd:token"),
                literal("t:a", "t:field", "same", "xsd:string"),
                literal("t:a", "t:field", "same", "xsd:token"),
                iri("t:b", "t:field", "t:reference"),
                Triple::new("t:a", "t:sort2", Object::Boolean(true)),
                iri("t:b", "t:sort2", "t:lexical"),
                Triple::new("t:a", "t:sort3", Object::Integer(42)),
                Triple::new("t:b", "t:sort3", Object::Number(3.25)),
                Triple::new("t:a", "t:sort4", Object::Blank("_:sort".into())),
                literal("t:b", "t:sort4", "lexical", "xsd:string"),
                Triple::new("t:a", "t:mixed", Object::Blank("_:projected".into())),
                iri("t:a", "t:mixed", "t:reference"),
                Triple::new("t:a", "t:mixed", Object::Integer(42)),
                Triple::new("t:a", "t:mixed", Object::Number(3.25)),
            ],
            "test",
        )
        .unwrap();
        let historical_tx = current_snapshot_tx(&conn).unwrap();
        store::retract_triples(&mut conn, &[iri("t:owner", "t:sender", "t:a")], "test").unwrap();
        store::assert_triples(
            &mut conn,
            &[literal("t:b", "t:sort", "later", "xsd:string")],
            "test",
        )
        .unwrap();
        conn.execute_batch("BEGIN").unwrap();
        let current_tx = current_snapshot_tx(&conn).unwrap();
        let fields = [
            RelatedProjectionField {
                key: "field".into(),
                predicate: "t:field".into(),
            },
            RelatedProjectionField {
                key: "absent".into(),
                predicate: "t:missing".into(),
            },
            RelatedProjectionField {
                key: "mixed".into(),
                predicate: "t:mixed".into(),
            },
        ];
        for tx in [historical_tx, current_tx] {
            for order in ["t:sort", "t:sort2", "t:sort3", "t:sort4"] {
                for direction in ["asc", "desc"] {
                    for parents in [
                        vec!["t:owner".to_owned()],
                        vec!["t:owner".to_owned(), "t:owner".to_owned()],
                    ] {
                        for limit in [1, 2] {
                            super::related_projection::FORCE_GENERIC_PROJECTION
                                .with(|v| v.set(true));
                            let reference = get_related_projection_page(
                                &conn, &parents, "t:sender", "outgoing", "t:Person", order,
                                direction, &fields, limit, tx,
                            )
                            .unwrap();
                            super::related_projection::FORCE_GENERIC_PROJECTION
                                .with(|v| v.set(false));
                            let mut generic_sql = String::new();
                            unsafe {
                                rusqlite::ffi::sqlite3_trace_v2(
                                    conn.handle(),
                                    rusqlite::ffi::SQLITE_TRACE_STMT,
                                    Some(capture_sql),
                                    &mut generic_sql as *mut _ as *mut _,
                                );
                            }
                            let result = get_related_projection_page(
                                &conn, &parents, "t:sender", "outgoing", "t:Person", order,
                                direction, &fields, limit, tx,
                            )
                            .unwrap();
                            unsafe {
                                rusqlite::ffi::sqlite3_trace_v2(
                                    conn.handle(),
                                    0,
                                    None,
                                    std::ptr::null_mut(),
                                );
                            }
                            assert_eq!(generic_sql.is_empty(), parents.len() == 1 && limit == 1);
                            assert_eq!(result, reference);
                        }
                    }
                }
            }
        }
        conn.execute_batch("ROLLBACK").unwrap();
        let mut generic_sql = String::new();
        unsafe {
            rusqlite::ffi::sqlite3_trace_v2(
                conn.handle(),
                rusqlite::ffi::SQLITE_TRACE_STMT,
                Some(capture_sql),
                &mut generic_sql as *mut _ as *mut _,
            );
        }
        get_related_projection_page(
            &conn,
            &["t:owner".into()],
            "t:sender",
            "outgoing",
            "t:Person",
            "t:sort",
            "asc",
            &fields,
            1,
            current_tx,
        )
        .unwrap();
        unsafe {
            rusqlite::ffi::sqlite3_trace_v2(conn.handle(), 0, None, std::ptr::null_mut());
        }
        assert!(
            !generic_sql.is_empty(),
            "autocommit must use the generic snapshot path"
        );
    }

    #[test]
    fn incoming_latest_projection_is_batched_bounded_and_snapshot_scoped() {
        let mut conn = setup_test_db();
        let triples = [
            Triple::new(
                "test:item-a",
                "rdf:type",
                Object::Iri("test:IngestionItem".into()),
            ),
            Triple::new(
                "test:item-b",
                "rdf:type",
                Object::Iri("test:IngestionItem".into()),
            ),
            Triple::new(
                "test:item-c",
                "rdf:type",
                Object::Iri("test:IngestionItem".into()),
            ),
            Triple::new(
                "test:item-other-class",
                "rdf:type",
                Object::Iri("test:Other".into()),
            ),
            Triple::new(
                "test:item-a",
                "test:source",
                Object::Iri("test:message-a".into()),
            ),
            Triple::new(
                "test:item-b",
                "test:source",
                Object::Iri("test:message-a".into()),
            ),
            Triple::new(
                "test:item-c",
                "test:source",
                Object::Iri("test:message-b".into()),
            ),
            Triple::new(
                "test:item-other-class",
                "test:source",
                Object::Iri("test:message-a".into()),
            ),
            Triple::new(
                "test:message-a",
                "test:relatedItem",
                Object::Iri("test:item-a".into()),
            ),
            Triple::new(
                "test:item-a",
                "test:receivedAt",
                Object::Literal {
                    value: "2026-01-01T00:00:00Z".into(),
                    datatype: Some("xsd:dateTime".into()),
                    language: None,
                },
            ),
            Triple::new(
                "test:item-b",
                "test:receivedAt",
                Object::Literal {
                    value: "2026-01-02T00:00:00Z".into(),
                    datatype: Some("xsd:dateTime".into()),
                    language: None,
                },
            ),
            Triple::new(
                "test:item-c",
                "test:receivedAt",
                Object::Literal {
                    value: "2026-01-03T00:00:00Z".into(),
                    datatype: Some("xsd:dateTime".into()),
                    language: None,
                },
            ),
            Triple::new(
                "test:item-a",
                "test:status",
                Object::Literal {
                    value: "Pending".into(),
                    datatype: Some("xsd:string".into()),
                    language: None,
                },
            ),
            Triple::new(
                "test:item-b",
                "test:status",
                Object::Literal {
                    value: "Completed".into(),
                    datatype: Some("xsd:string".into()),
                    language: None,
                },
            ),
            Triple::new(
                "test:item-c",
                "test:status",
                Object::Literal {
                    value: "Failed".into(),
                    datatype: Some("xsd:string".into()),
                    language: None,
                },
            ),
        ];
        store::assert_triples(&mut conn, &triples, "related-projection-test").unwrap();
        let snapshot_tx = current_snapshot_tx(&conn).unwrap();

        let page = get_related_projection_page(
            &conn,
            &["test:message-a".to_string(), "test:message-b".to_string()],
            "test:source",
            "incoming",
            "test:IngestionItem",
            "test:receivedAt",
            "desc",
            &[RelatedProjectionField {
                key: "status".into(),
                predicate: "test:status".into(),
            }],
            1,
            snapshot_tx,
        )
        .unwrap();

        assert_eq!(page.len(), 2);
        let message_a = page
            .iter()
            .find(|row| row.parent_iri == "test:message-a")
            .unwrap();
        assert_eq!(message_a.related_entity_iri, "test:item-b");
        assert_eq!(
            message_a
                .fields
                .get("status")
                .map(|value| value.value.as_str()),
            Some("Completed")
        );
        let message_b = page
            .iter()
            .find(|row| row.parent_iri == "test:message-b")
            .unwrap();
        assert_eq!(message_b.related_entity_iri, "test:item-c");

        let outgoing = get_related_projection_page(
            &conn,
            &["test:message-a".to_string()],
            "test:relatedItem",
            "outgoing",
            "test:IngestionItem",
            "test:receivedAt",
            "desc",
            &[RelatedProjectionField {
                key: "status".into(),
                predicate: "test:status".into(),
            }],
            1,
            snapshot_tx,
        )
        .unwrap();
        assert_eq!(outgoing.len(), 1);
        assert_eq!(outgoing[0].related_entity_iri, "test:item-a");

        store::assert_triples(
            &mut conn,
            &[Triple::new(
                "test:item-b",
                "test:status",
                Object::Literal {
                    value: "Failed".into(),
                    datatype: Some("xsd:string".into()),
                    language: None,
                },
            )],
            "related-projection-test",
        )
        .unwrap();
        let frozen_page = get_related_projection_page(
            &conn,
            &["test:message-a".to_string()],
            "test:source",
            "incoming",
            "test:IngestionItem",
            "test:receivedAt",
            "desc",
            &[RelatedProjectionField {
                key: "status".into(),
                predicate: "test:status".into(),
            }],
            1,
            snapshot_tx,
        )
        .unwrap();
        assert_eq!(
            frozen_page[0]
                .fields
                .get("status")
                .map(|value| value.value.as_str()),
            Some("Completed")
        );
    }

    #[test]
    fn related_projection_rejects_unbounded_page_or_per_parent_limit() {
        let conn = setup_test_db();
        let result = get_related_projection_page(
            &conn,
            &["test:parent".to_string()],
            "test:related",
            "incoming",
            "test:Related",
            "test:date",
            "desc",
            &[RelatedProjectionField {
                key: "status".into(),
                predicate: "test:status".into(),
            }],
            MAX_RELATED_PROJECTION_PER_PARENT + 1,
            0,
        );
        assert!(result.is_err());
    }

    #[test]
    fn related_collection_pages_keep_exact_parent_counts_cursors_and_snapshot_retractions() {
        let mut conn = setup_test_db();
        conn.execute_batch(
            "CREATE INDEX idx_cur_spo ON triples(subject, predicate) WHERE is_current = 1 AND retracted = 0;
             CREATE INDEX idx_cur_pos ON triples(predicate, object, object_value) WHERE is_current = 1 AND retracted = 0;",
        )
        .unwrap();
        let iri = |subject: &str, predicate: &str, object: &str| {
            Triple::new(subject, predicate, Object::Iri(object.into()))
        };
        let literal = |subject: &str, predicate: &str, value: &str| {
            Triple::new(
                subject,
                predicate,
                Object::Literal {
                    value: value.into(),
                    datatype: Some("xsd:string".into()),
                    language: None,
                },
            )
        };
        let datetime = |subject: &str, predicate: &str, value: &str| {
            Triple::new(
                subject,
                predicate,
                Object::Literal {
                    value: value.into(),
                    datatype: Some("xsd:dateTime".into()),
                    language: None,
                },
            )
        };

        store::assert_triples(
            &mut conn,
            &[
                iri("test:item-old", "rdf:type", "test:Message"),
                iri("test:item-middle", "rdf:type", "test:Message"),
                iri("test:item-new", "rdf:type", "test:Message"),
                iri("test:item-other-parent", "rdf:type", "test:Message"),
                iri("test:item-without-date", "rdf:type", "test:Message"),
                iri("test:item-old", "test:belongsTo", "test:parent-a"),
                iri("test:item-middle", "test:belongsTo", "test:parent-a"),
                iri("test:item-new", "test:belongsTo", "test:parent-a"),
                iri("test:item-other-parent", "test:belongsTo", "test:parent-b"),
                iri("test:item-without-date", "test:belongsTo", "test:parent-a"),
                datetime("test:item-old", "test:sentAt", "2026-01-01T00:00:00Z"),
                datetime("test:item-middle", "test:sentAt", "2026-01-02T00:00:00Z"),
                datetime("test:item-new", "test:sentAt", "2026-01-03T00:00:00Z"),
                datetime(
                    "test:item-other-parent",
                    "test:sentAt",
                    "2026-01-04T00:00:00Z",
                ),
                iri("test:item-new", "test:sender", "test:person-a"),
                literal("test:item-new", "test:content", "first version"),
            ],
            "related-collection-test",
        )
        .unwrap();
        let snapshot_tx = current_snapshot_tx(&conn).unwrap();
        let parents = vec!["test:parent-a".to_string(), "test:parent-b".to_string()];
        let fields = vec![
            RelatedCollectionField {
                key: "sender".into(),
                predicate: "test:sender".into(),
                kind: RelatedCollectionFieldKind::Iri,
            },
            RelatedCollectionField {
                key: "content".into(),
                predicate: "test:content".into(),
                kind: RelatedCollectionFieldKind::Literal,
            },
        ];
        let first_page = get_related_collection_pages(
            &conn,
            &parents,
            "test:belongsTo",
            "incoming",
            "test:Message",
            "test:sentAt",
            "desc",
            &[],
            &fields,
            1,
            snapshot_tx,
        )
        .unwrap();
        let page_a = first_page
            .iter()
            .find(|page| page.parent_iri == "test:parent-a")
            .unwrap();
        assert_eq!(page_a.total_count, 3);
        assert_eq!(page_a.items[0].related_entity_iri, "test:item-new");
        assert!(page_a.has_more);
        assert_eq!(
            page_a.items[0].fields.get("sender"),
            Some(&RelatedCollectionValue::Iri("test:person-a".into()))
        );
        assert_eq!(
            page_a.items[0].fields.get("content"),
            Some(&RelatedCollectionValue::Literal {
                value: "first version".into(),
                datatype: Some("xsd:string".into())
            })
        );
        let page_b = first_page
            .iter()
            .find(|page| page.parent_iri == "test:parent-b")
            .unwrap();
        assert_eq!(page_b.total_count, 1);
        assert_eq!(page_b.items[0].related_entity_iri, "test:item-other-parent");
        assert!(!page_b.has_more);
        assert!(page_b.next_cursor.is_none());

        let next_page = get_related_collection_pages(
            &conn,
            &parents,
            "test:belongsTo",
            "incoming",
            "test:Message",
            "test:sentAt",
            "desc",
            page_a
                .next_cursor
                .as_ref()
                .map(std::slice::from_ref)
                .unwrap_or(&[]),
            &fields,
            1,
            snapshot_tx,
        )
        .unwrap();
        let next_a = next_page
            .iter()
            .find(|page| page.parent_iri == "test:parent-a")
            .unwrap();
        assert_eq!(
            next_a.total_count, 3,
            "cursor must not shrink the exact total"
        );
        assert_eq!(next_a.items[0].related_entity_iri, "test:item-middle");
        assert!(next_a.has_more);
        let unpaged_b = next_page
            .iter()
            .find(|page| page.parent_iri == "test:parent-b")
            .unwrap();
        assert_eq!(
            unpaged_b.items[0].related_entity_iri,
            "test:item-other-parent"
        );

        // A later append, field update, and relation retraction must not mutate the
        // earlier immutable snapshot. A new snapshot must observe the retraction.
        store::assert_triples(
            &mut conn,
            &[
                iri("test:item-later", "rdf:type", "test:Message"),
                iri("test:item-later", "test:belongsTo", "test:parent-a"),
                datetime("test:item-later", "test:sentAt", "2026-01-05T00:00:00Z"),
                literal("test:item-new", "test:content", "edited after snapshot"),
            ],
            "related-collection-test",
        )
        .unwrap();
        store::retract_triples(
            &mut conn,
            &[iri("test:item-new", "test:belongsTo", "test:parent-a")],
            "related-collection-test",
        )
        .unwrap();

        let frozen = get_related_collection_pages(
            &conn,
            &parents[..1],
            "test:belongsTo",
            "incoming",
            "test:Message",
            "test:sentAt",
            "desc",
            &[],
            &fields,
            1,
            snapshot_tx,
        )
        .unwrap();
        assert_eq!(frozen[0].total_count, 3);
        assert_eq!(frozen[0].items[0].related_entity_iri, "test:item-new");
        assert_eq!(
            frozen[0].items[0].fields.get("content"),
            Some(&RelatedCollectionValue::Literal {
                value: "first version".into(),
                datatype: Some("xsd:string".into())
            })
        );

        let next_snapshot = current_snapshot_tx(&conn).unwrap();
        let current = get_related_collection_pages(
            &conn,
            &parents[..1],
            "test:belongsTo",
            "incoming",
            "test:Message",
            "test:sentAt",
            "desc",
            &[],
            &fields,
            1,
            next_snapshot,
        )
        .unwrap();
        assert_eq!(current[0].total_count, 3);
        assert_eq!(current[0].items[0].related_entity_iri, "test:item-later");
        assert!(current[0].items[0].fields.get("content").is_none());
    }
}

use super::object_type::Object;
use super::query_result_type::QueryResult;
use super::triple_type::Triple;
use rusqlite::{types::Value as SqlValue, Connection, Row};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// Generic: given a literal `needle` stored under `id_predicate` on a source node S,
/// traverse three hops: S →[via_predicate]→ M →[block_predicate]→ P, where P also
/// has `scope_predicate` pointing to `scope_iri`. Returns the IRI of P.
///
/// Domain-specific predicate names are supplied by the caller (OWL layer),
/// keeping this function free of Foundation-specific IRIs.
pub fn find_parent_by_linked_id_and_scope(
    conn: &Connection,
    needle: &str,
    id_predicate: &str,
    via_predicate: &str,
    block_predicate: &str,
    scope_predicate: &str,
    scope_iri: &str,
) -> Option<String> {
    conn.query_row(
        "SELECT t_msg.subject
         FROM triples t_use_id
         JOIN triples t_result_of
           ON t_result_of.predicate = ?3
          AND t_result_of.object = t_use_id.subject
          AND t_result_of.retracted = 0
         JOIN triples t_has_block
           ON t_has_block.predicate = ?4
          AND t_has_block.object = t_result_of.subject
          AND t_has_block.retracted = 0
         JOIN triples t_msg
           ON t_msg.subject = t_has_block.subject
          AND t_msg.predicate = ?5
          AND t_msg.object = ?6
          AND t_msg.retracted = 0
         WHERE t_use_id.predicate = ?2
           AND t_use_id.object_value = ?1
           AND t_use_id.retracted = 0
         LIMIT 1",
        rusqlite::params![
            needle,
            id_predicate,
            via_predicate,
            block_predicate,
            scope_predicate,
            scope_iri
        ],
        |row| row.get(0),
    )
    .ok()
}

/// SQL fragment that ensures the row is the latest assertion for its
/// (subject, predicate) group. The `is_current` flag is maintained eagerly by
/// the write path so no correlated subquery is needed.
const AND_IS_CURRENT: &str = "AND t.is_current = 1";

pub fn get_by_entity(conn: &Connection, entity: &str) -> Result<QueryResult> {
    let mut stmt = conn.prepare(
        "SELECT subject, predicate, object, object_value, object_datatype, object_language,
                object_type, object_number, object_integer, object_boolean,
                tx, origin_id, 0 AS retracted, created_at
         FROM triples_current
         WHERE subject = ?",
    )?;

    let triples: Vec<Triple> = stmt
        .query_map([entity], row_to_triple)?
        .collect::<std::result::Result<Vec<_>, _>>()?;

    Ok(QueryResult::new(triples))
}

/// Whether a subject has at least one current direct fact in the connection's snapshot.
pub fn entity_exists(conn: &Connection, entity: &str) -> Result<bool> {
    Ok(conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM triples_current WHERE subject = ?1 LIMIT 1)")?
        .query_row([entity], |row| row.get(0))?)
}

/// Returns one predicate's active values as they existed at `snapshot_tx`.
///
/// The selected value set is the latest transaction for `(entity, predicate)` at or before
/// the snapshot. A later retraction does not affect an earlier snapshot.
pub fn get_by_entity_predicate_as_of(
    conn: &Connection,
    entity: &str,
    predicate: &str,
    snapshot_tx: i64,
) -> Result<QueryResult> {
    let mut stmt = conn.prepare(
        "WITH latest_group AS (
             SELECT MAX(tx) AS group_tx
             FROM triples
             WHERE subject = ?1 AND predicate = ?2 AND tx <= ?3
         )
         SELECT t.subject, t.predicate, t.object, t.object_value, t.object_datatype,
                t.object_language, t.object_type, t.object_number, t.object_integer,
                t.object_boolean, t.tx, t.origin_id, t.retracted, t.created_at
         FROM triples t
         JOIN latest_group g ON t.tx = g.group_tx
         WHERE t.subject = ?1 AND t.predicate = ?2 AND t.retracted = 0
         ORDER BY COALESCE(t.object, t.object_value) ASC",
    )?;
    let triples = stmt
        .query_map(
            rusqlite::params![entity, predicate, snapshot_tx],
            row_to_triple,
        )?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(QueryResult::new(triples))
}

/// Returns the first active value in the property group at the requested snapshot.
pub fn first_by_entity_predicate_as_of(
    conn: &Connection,
    entity: &str,
    predicate: &str,
    snapshot_tx: i64,
) -> Result<Option<Triple>> {
    let result = conn.query_row(
        "SELECT t.subject, t.predicate, t.object, t.object_value, t.object_datatype,
                t.object_language, t.object_type, t.object_number, t.object_integer,
                t.object_boolean, t.tx, t.origin_id, t.retracted, t.created_at
         FROM triples t
         WHERE t.subject = ?1 AND t.predicate = ?2
           AND t.tx = (SELECT MAX(tx) FROM triples WHERE subject = ?1 AND predicate = ?2 AND tx <= ?3)
           AND t.retracted = 0
         ORDER BY t.tx DESC, COALESCE(t.object, t.object_value) ASC
         LIMIT 1",
        rusqlite::params![entity, predicate, snapshot_tx],
        row_to_triple,
    );
    match result {
        Ok(triple) => Ok(Some(triple)),
        Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
        Err(error) => Err(Box::new(error)),
    }
}

/// One fully typed value from an entity property group, together with the total active values
/// in that group at the requested snapshot.
#[derive(Debug, Clone)]
pub struct GroupedPropertyTriple {
    pub triple: Triple,
    pub group_total: usize,
}

/// Returns at most `limit_per_group` fully typed values per predicate for one entity at
/// `snapshot_tx`. Groups use the same order as [`get_property_values_page`]: `tx DESC`, then
/// `COALESCE(object, object_value) ASC`. The winning transaction for each predicate is selected
/// before filtering retracted rows, so a later retraction is invisible to an earlier snapshot.
///
/// The excluded predicates are supplied by the caller to keep EAVTO domain-agnostic.
pub fn get_entity_property_triples_grouped_limited_as_of(
    conn: &Connection,
    subject: &str,
    snapshot_tx: i64,
    limit_per_group: usize,
    excluded_predicates: &[&str],
) -> Result<Vec<GroupedPropertyTriple>> {
    let exclude_latest = if excluded_predicates.is_empty() {
        String::new()
    } else {
        let placeholders = excluded_predicates
            .iter()
            .enumerate()
            .map(|(index, _)| format!("?{}", index + 3))
            .collect::<Vec<_>>()
            .join(", ");
        format!("AND predicate NOT IN ({placeholders})")
    };
    let exclude_values = if excluded_predicates.is_empty() {
        String::new()
    } else {
        let placeholders = excluded_predicates
            .iter()
            .enumerate()
            .map(|(index, _)| format!("?{}", index + 3))
            .collect::<Vec<_>>()
            .join(", ");
        format!("AND t.predicate NOT IN ({placeholders})")
    };
    let limit_param = excluded_predicates.len() + 3;
    let sql = format!(
        "WITH latest_groups AS (
             SELECT predicate, MAX(tx) AS group_tx
             FROM triples
             WHERE subject = ?1 AND tx <= ?2 {exclude_latest}
             GROUP BY predicate
         ), active_values AS (
             SELECT t.subject, t.predicate, t.object, t.object_value, t.object_datatype,
                    t.object_language, t.object_type, t.object_number, t.object_integer,
                    t.object_boolean, t.tx, t.origin_id, t.retracted, t.created_at
             FROM triples t
             JOIN latest_groups g ON t.predicate = g.predicate AND t.tx = g.group_tx
             WHERE t.subject = ?1 AND t.tx <= ?2 AND t.retracted = 0 {exclude_values}
         ), ranked AS (
             SELECT active_values.*,
                    COUNT(*) OVER (PARTITION BY predicate) AS group_total,
                    ROW_NUMBER() OVER (
                        PARTITION BY predicate
                        ORDER BY tx DESC, COALESCE(object, object_value) ASC
                    ) AS row_in_group
             FROM active_values
         )
         SELECT subject, predicate, object, object_value, object_datatype, object_language,
                object_type, object_number, object_integer, object_boolean,
                tx, origin_id, retracted, created_at, group_total
         FROM ranked
         WHERE row_in_group <= ?{limit_param}
         ORDER BY tx DESC, COALESCE(object, object_value) ASC"
    );

    let mut params: Vec<SqlValue> = vec![
        SqlValue::Text(subject.to_string()),
        SqlValue::Integer(snapshot_tx),
    ];
    params.extend(
        excluded_predicates
            .iter()
            .map(|predicate| SqlValue::Text((*predicate).to_string())),
    );
    params.push(SqlValue::Integer(limit_per_group as i64));

    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt
        .query_map(rusqlite::params_from_iter(params.iter()), |row| {
            let triple = row_to_triple(row)?;
            let group_total = row.get::<_, i64>(14)?.max(0) as usize;
            Ok(GroupedPropertyTriple {
                triple,
                group_total,
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(rows)
}

pub fn get_retracted_by_entity(conn: &Connection, entity: &str) -> Result<QueryResult> {
    let mut stmt = conn.prepare(
        "SELECT subject, predicate, object, object_value, object_datatype, object_language,
                object_type, object_number, object_integer, object_boolean,
                tx, origin_id, retracted, created_at
         FROM triples
         WHERE subject = ? AND retracted = 1
         ORDER BY predicate, tx DESC",
    )?;

    let triples = stmt
        .query_map([entity], row_to_triple)?
        .collect::<std::result::Result<Vec<_>, _>>()?;

    Ok(QueryResult::new(triples))
}

pub fn get_retraction_tx(conn: &Connection, entity: &str) -> Result<Option<i64>> {
    conn.query_row(
        "SELECT MAX(tx) FROM triples WHERE subject = ? AND retracted = 1",
        [entity],
        |row| row.get::<_, Option<i64>>(0),
    )
    .map_err(Into::into)
}

/// Returns all active triples for a subject as they existed just before `before_tx`.
/// For each (subject, predicate), returns the group at MAX(tx) where retracted=0 AND tx < before_tx.
pub fn get_last_active_by_entity_before_tx(
    conn: &Connection,
    entity: &str,
    before_tx: i64,
) -> Result<QueryResult> {
    let mut stmt = conn.prepare(
        "SELECT subject, predicate, object, object_value, object_datatype, object_language,
                object_type, object_number, object_integer, object_boolean,
                tx, origin_id, 0 AS retracted, created_at
         FROM triples t
         WHERE t.subject = ?1
           AND t.retracted = 0
           AND t.tx < ?2
           AND t.tx = (
               SELECT MAX(tx) FROM triples t2
               WHERE t2.subject = ?1
                 AND t2.predicate = t.predicate
                 AND t2.retracted = 0
                 AND t2.tx < ?2
           )",
    )?;
    let triples = stmt
        .query_map(rusqlite::params![entity, before_tx], row_to_triple)?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(QueryResult::new(triples))
}

/// Returns all active triples with the given predicate as they existed just before `before_tx`.
/// For each (subject, predicate), returns the group at MAX(tx) where retracted=0 AND tx < before_tx.
pub fn get_last_active_by_predicate_before_tx(
    conn: &Connection,
    predicate: &str,
    before_tx: i64,
) -> Result<QueryResult> {
    let mut stmt = conn.prepare(
        "SELECT subject, predicate, object, object_value, object_datatype, object_language,
                object_type, object_number, object_integer, object_boolean,
                tx, origin_id, 0 AS retracted, created_at
         FROM triples t
         WHERE t.predicate = ?1
           AND t.retracted = 0
           AND t.tx < ?2
           AND t.tx = (
               SELECT MAX(tx) FROM triples t2
               WHERE t2.subject = t.subject
                 AND t2.predicate = ?1
                 AND t2.retracted = 0
                 AND t2.tx < ?2
           )",
    )?;
    let triples = stmt
        .query_map(rusqlite::params![predicate, before_tx], row_to_triple)?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(QueryResult::new(triples))
}

/// One row returned by [`page_as_of`]: the subject IRI and the tx at which its
/// ordering-key triple was written as-of the snapshot.
///
/// `order_tx` is `None` when the subject has no assertion for `order_predicate`
/// at or before `snapshot_tx`; those subjects sort last, broken by `subject` ASC.
#[derive(Debug, Clone)]
pub struct AsOfPageRow {
    pub subject: String,
    /// tx of the ordering-key triple as-of snapshot_tx; `None` when absent.
    pub order_tx: Option<i64>,
}

/// Returns a stable, as-of-snapshot page of subjects whose membership triple
/// (subject, `membership_predicate`, `membership_object`) was active at `snapshot_tx`.
///
/// **Membership as-of**: a subject belongs to the set iff its MAX(tx) ≤ snapshot_tx
/// for that (subject, membership_predicate, membership_object) triple is NOT retracted.
/// A retraction with tx ≤ snapshot_tx removes the subject; a retraction with
/// tx > snapshot_tx is invisible and does NOT remove it.
///
/// **Extra membership filter** (`extra_membership`): when `Some((pred2, obj2))`, the
/// subject must ALSO satisfy a second membership triple `(subject, pred2, obj2)` active
/// as-of snapshot_tx under the same MAX(tx) ≤ snapshot_tx / not-retracted rule. When
/// `None`, no additional filter is applied — SQL is identical to the single-membership
/// path (zero regression).
///
/// **Ordering key as-of**: for each member subject the function resolves the tx of the
/// winning assertion for `order_predicate` at MAX(tx) ≤ snapshot_tx. Tie-breaking by
/// `m.subject ASC` makes the order fully deterministic. Subjects with no assertion for
/// `order_predicate` as-of `snapshot_tx` sort last (NULLS LAST) and are broken by
/// `m.subject ASC`.
///
/// **Keyset pagination**: pass `after = Some((cursor_order_tx, cursor_subject))` where
/// the pair is taken from the last row of the previous page. The cursor is composite —
/// `(order_tx, subject)` — which eliminates two bugs that arise with a scalar cursor:
///
/// * **NULL-tail duplication**: a scalar `order_tx IS NULL` clause re-includes ALL
///   null-keyed subjects on every continuation page. The composite cursor tracks the
///   last delivered subject within the null tail and advances correctly.
/// * **Same-tx gap**: multiple subjects can share the same `order_tx` (batch writes in
///   one transaction). A strict `order_tx < cursor` skips the siblings that fall on the
///   page boundary. The composite cursor uses `(order_tx = cursor AND subject > cursor_subject)`
///   to include them.
///
/// Cursor semantics — "rows strictly AFTER (cursor_tx, cursor_subject)" under the
/// ordering `order_tx DESC NULLS LAST, subject ASC`:
///
/// * When `cursor_tx` is `Some(v)`:
///   `(ok.order_tx < v) OR (ok.order_tx = v AND m.subject > cursor_subject) OR (ok.order_tx IS NULL)`
///
/// * When `cursor_tx` is `None` (already inside the null tail):
///   `(ok.order_tx IS NULL AND m.subject > cursor_subject)`
///
/// Pass `after = None` to fetch from the beginning of the ordered set.
pub fn page_as_of(
    conn: &Connection,
    membership_predicate: &str,
    membership_object: &str,
    snapshot_tx: i64,
    order_predicate: &str,
    limit: i64,
    after: Option<(Option<i64>, &str)>,
    extra_membership: Option<(&str, &str)>,
) -> Result<Vec<AsOfPageRow>> {
    // The query proceeds in up to four logical steps expressed as a single SQL statement:
    //
    // 1. MEMBERS CTE — identify subjects whose primary membership triple was active
    //    as-of snapshot_tx (MAX(tx) ≤ snapshot_tx, winner not retracted).
    //
    // 2. MEMBERS2 CTE (only when extra_membership is Some) — same semantics for the
    //    secondary (predicate, object) pair. INNER JOIN with MEMBERS narrows the set.
    //
    // 3. ORDER_KEYS CTE — resolve the ordering-key tx as-of snapshot_tx for each
    //    remaining member. LEFT JOIN so members without the key are preserved (NULL).
    //
    // 4. Final SELECT — sort DESC by order_tx NULLS LAST, ASC by subject as
    //    deterministic tie-breaker; apply composite keyset filter + LIMIT.
    let (members2_cte, members2_join) = match extra_membership {
        Some((pred2, obj2)) => {
            let cte = format!(
                ",\n        members2 AS (\n\
                             SELECT t.subject\n\
                 FROM triples t\n\
                 WHERE t.predicate = '{pred2}'\n\
                   AND t.object = '{obj2}'\n\
                   AND t.tx <= ?3\n\
                   AND t.tx = (\n\
                       SELECT MAX(t2.tx) FROM triples t2\n\
                       WHERE t2.subject = t.subject\n\
                         AND t2.predicate = '{pred2}'\n\
                         AND t2.object = '{obj2}'\n\
                         AND t2.tx <= ?3\n\
                   )\n\
                   AND t.retracted = 0\n\
                 )"
            );
            let join = "\n        INNER JOIN members2 ON members2.subject = m.subject".to_string();
            (cte, join)
        }
        None => (String::new(), String::new()),
    };

    // Build the SQL for the final query.
    // Parameters are always: ?1=membership_predicate, ?2=membership_object,
    // ?3=snapshot_tx, ?4=order_predicate, then cursor fields (if any), then limit.
    let sql: String = match after {
        None => {
            // No cursor: full set from the top.
            let s = format!(
                "WITH members AS (\n\
                     SELECT t.subject\n\
                     FROM triples t\n\
                     WHERE t.predicate = ?1\n\
                       AND t.object = ?2\n\
                       AND t.tx <= ?3\n\
                       AND t.tx = (\n\
                           SELECT MAX(t2.tx) FROM triples t2\n\
                           WHERE t2.subject = t.subject\n\
                             AND t2.predicate = ?1\n\
                             AND t2.object = ?2\n\
                             AND t2.tx <= ?3\n\
                       )\n\
                       AND t.retracted = 0\n\
                 ){members2_cte},\n\
                 order_keys AS (\n\
                     SELECT t.subject,\n\
                            t.tx AS order_tx\n\
                     FROM triples t\n\
                     WHERE t.predicate = ?4\n\
                       AND t.retracted = 0\n\
                       AND t.tx <= ?3\n\
                       AND t.tx = (\n\
                           SELECT MAX(t2.tx) FROM triples t2\n\
                           WHERE t2.subject = t.subject\n\
                             AND t2.predicate = ?4\n\
                             AND t2.retracted = 0\n\
                             AND t2.tx <= ?3\n\
                       )\n\
                 )\n\
                 SELECT m.subject,\n\
                        ok.order_tx\n\
                 FROM members m{members2_join}\n\
                 LEFT JOIN order_keys ok ON ok.subject = m.subject\n\
                 ORDER BY ok.order_tx DESC NULLS LAST,\n\
                          m.subject ASC\n\
                 LIMIT ?5"
            );
            s
        }

        Some((Some(_cursor_tx), _cursor_subject)) => {
            // Cursor has a non-NULL order_tx: we are still in the keyed region or entering the null tail.
            // Composite predicate:
            //   (ok.order_tx < ?5)
            //   OR (ok.order_tx = ?5 AND m.subject > ?6)
            //   OR (ok.order_tx IS NULL)
            let kc = "AND (\n\
                           ok.order_tx < ?5\n\
                           OR (ok.order_tx = ?5 AND m.subject > ?6)\n\
                           OR ok.order_tx IS NULL\n\
                       )\n\
                       ";
            let s = format!(
                "WITH members AS (\n\
                     SELECT t.subject\n\
                     FROM triples t\n\
                     WHERE t.predicate = ?1\n\
                       AND t.object = ?2\n\
                       AND t.tx <= ?3\n\
                       AND t.tx = (\n\
                           SELECT MAX(t2.tx) FROM triples t2\n\
                           WHERE t2.subject = t.subject\n\
                             AND t2.predicate = ?1\n\
                             AND t2.object = ?2\n\
                             AND t2.tx <= ?3\n\
                       )\n\
                       AND t.retracted = 0\n\
                 ){members2_cte},\n\
                 order_keys AS (\n\
                     SELECT t.subject,\n\
                            t.tx AS order_tx\n\
                     FROM triples t\n\
                     WHERE t.predicate = ?4\n\
                       AND t.retracted = 0\n\
                       AND t.tx <= ?3\n\
                       AND t.tx = (\n\
                           SELECT MAX(t2.tx) FROM triples t2\n\
                           WHERE t2.subject = t.subject\n\
                             AND t2.predicate = ?4\n\
                             AND t2.retracted = 0\n\
                             AND t2.tx <= ?3\n\
                       )\n\
                 )\n\
                 SELECT m.subject,\n\
                        ok.order_tx\n\
                 FROM members m{members2_join}\n\
                 LEFT JOIN order_keys ok ON ok.subject = m.subject\n\
                 WHERE 1=1 {kc}\
                 ORDER BY ok.order_tx DESC NULLS LAST,\n\
                          m.subject ASC\n\
                 LIMIT ?7"
            );
            s
        }

        Some((None, _cursor_subject)) => {
            // Cursor is inside the null tail: only advance within null-keyed subjects.
            // Composite predicate:
            //   (ok.order_tx IS NULL AND m.subject > ?5)
            let kc = "AND ok.order_tx IS NULL\n\
                       AND m.subject > ?5\n\
                       ";
            let s = format!(
                "WITH members AS (\n\
                     SELECT t.subject\n\
                     FROM triples t\n\
                     WHERE t.predicate = ?1\n\
                       AND t.object = ?2\n\
                       AND t.tx <= ?3\n\
                       AND t.tx = (\n\
                           SELECT MAX(t2.tx) FROM triples t2\n\
                           WHERE t2.subject = t.subject\n\
                             AND t2.predicate = ?1\n\
                             AND t2.object = ?2\n\
                             AND t2.tx <= ?3\n\
                       )\n\
                       AND t.retracted = 0\n\
                 ){members2_cte},\n\
                 order_keys AS (\n\
                     SELECT t.subject,\n\
                            t.tx AS order_tx\n\
                     FROM triples t\n\
                     WHERE t.predicate = ?4\n\
                       AND t.retracted = 0\n\
                       AND t.tx <= ?3\n\
                       AND t.tx = (\n\
                           SELECT MAX(t2.tx) FROM triples t2\n\
                           WHERE t2.subject = t.subject\n\
                             AND t2.predicate = ?4\n\
                             AND t2.retracted = 0\n\
                             AND t2.tx <= ?3\n\
                       )\n\
                 )\n\
                 SELECT m.subject,\n\
                        ok.order_tx\n\
                 FROM members m{members2_join}\n\
                 LEFT JOIN order_keys ok ON ok.subject = m.subject\n\
                 WHERE 1=1 {kc}\
                 ORDER BY ok.order_tx DESC NULLS LAST,\n\
                          m.subject ASC\n\
                 LIMIT ?6"
            );
            s
        }
    };

    let mut stmt = conn.prepare(&sql)?;

    let map_row = |row: &rusqlite::Row<'_>| {
        Ok(AsOfPageRow {
            subject: row.get(0)?,
            order_tx: row.get(1)?,
        })
    };

    let rows = match after {
        None => stmt
            .query_map(
                rusqlite::params![
                    membership_predicate,
                    membership_object,
                    snapshot_tx,
                    order_predicate,
                    limit
                ],
                map_row,
            )?
            .collect::<std::result::Result<Vec<_>, _>>()?,

        Some((Some(cursor_tx), cursor_subject)) => stmt
            .query_map(
                rusqlite::params![
                    membership_predicate,
                    membership_object,
                    snapshot_tx,
                    order_predicate,
                    cursor_tx,
                    cursor_subject,
                    limit
                ],
                map_row,
            )?
            .collect::<std::result::Result<Vec<_>, _>>()?,

        Some((None, cursor_subject)) => stmt
            .query_map(
                rusqlite::params![
                    membership_predicate,
                    membership_object,
                    snapshot_tx,
                    order_predicate,
                    cursor_subject,
                    limit
                ],
                map_row,
            )?
            .collect::<std::result::Result<Vec<_>, _>>()?,
    };

    Ok(rows)
}

pub fn get_by_object_iri(conn: &Connection, object_iri: &str) -> Result<QueryResult> {
    let sql = format!(
        "SELECT subject, predicate, object, object_value, object_datatype, object_language,
                object_type, object_number, object_integer, object_boolean,
                tx, origin_id, retracted, created_at
         FROM triples t
         WHERE t.object = ? AND t.object_type = 'iri' AND t.retracted = 0
         {}",
        AND_IS_CURRENT
    );
    let mut stmt = conn.prepare(&sql)?;
    let triples = stmt
        .query_map([object_iri], row_to_triple)?
        .collect::<std::result::Result<Vec<_>, _>>()?;

    Ok(QueryResult::new(triples))
}

pub fn get_by_predicate(conn: &Connection, predicate: &str) -> Result<QueryResult> {
    let sql = format!(
        "SELECT subject, predicate, object, object_value, object_datatype, object_language,
                object_type, object_number, object_integer, object_boolean,
                tx, origin_id, retracted, created_at
         FROM triples t
         WHERE t.predicate = ? AND t.retracted = 0
         {}
         ORDER BY t.tx DESC",
        AND_IS_CURRENT
    );
    let mut stmt = conn.prepare(&sql)?;
    let triples = stmt
        .query_map([predicate], row_to_triple)?
        .collect::<std::result::Result<Vec<_>, _>>()?;

    Ok(QueryResult::new(triples))
}

pub fn get_by_entity_predicate(
    conn: &Connection,
    entity: &str,
    predicate: &str,
) -> Result<QueryResult> {
    get_by_entity_predicate_internal(conn, entity, predicate, true)
}

pub fn get_by_entity_predicate_internal(
    conn: &Connection,
    entity: &str,
    predicate: &str,
    check_functional: bool,
) -> Result<QueryResult> {
    let is_functional = if check_functional {
        crate::owl::Property::is_functional(conn, predicate).unwrap_or(false)
    } else {
        false
    };

    if is_functional {
        let mut stmt = conn.prepare(
            "SELECT subject, predicate, object, object_value, object_datatype, object_language,
                    object_type, object_number, object_integer, object_boolean,
                    tx, origin_id, retracted, created_at
             FROM triples
             WHERE subject = ? AND predicate = ?
             ORDER BY tx DESC
             LIMIT 1",
        )?;

        let triples: Vec<Triple> = stmt
            .query_map([entity, predicate], row_to_triple)?
            .collect::<std::result::Result<Vec<_>, _>>()?;

        let active: Vec<Triple> = triples.into_iter().filter(|t| !t.retracted).collect();
        Ok(QueryResult::new(active))
    } else {
        let mut stmt = conn.prepare(
            "SELECT subject, predicate, object, object_value, object_datatype, object_language,
                    object_type, object_number, object_integer, object_boolean,
                    tx, origin_id, 0 AS retracted, created_at
             FROM triples_current
             WHERE subject = ? AND predicate = ?",
        )?;

        let triples: Vec<Triple> = stmt
            .query_map([entity, predicate], row_to_triple)?
            .collect::<std::result::Result<Vec<_>, _>>()?;

        Ok(QueryResult::new(triples))
    }
}

pub fn get_by_predicate_object(
    conn: &Connection,
    predicate: &str,
    object: &str,
) -> Result<QueryResult> {
    let (where_clause, params): (&str, Vec<&dyn rusqlite::ToSql>) = if object == "true" {
        (
            "WHERE t.predicate = ?1 AND t.object_boolean = 1 AND t.retracted = 0",
            vec![&predicate as &dyn rusqlite::ToSql],
        )
    } else if object == "false" {
        (
            "WHERE t.predicate = ?1 AND t.object_boolean = 0 AND t.retracted = 0",
            vec![&predicate as &dyn rusqlite::ToSql],
        )
    } else {
        (
            "WHERE t.predicate = ?1 AND t.object = ?2 AND t.retracted = 0",
            vec![
                &predicate as &dyn rusqlite::ToSql,
                &object as &dyn rusqlite::ToSql,
            ],
        )
    };

    let query = format!(
        "SELECT subject, predicate, object, object_value, object_datatype, object_language,
                object_type, object_number, object_integer, object_boolean,
                tx, origin_id, retracted, created_at
         FROM triples t
         {}
         {}
         ORDER BY t.tx DESC",
        where_clause, AND_IS_CURRENT
    );

    let mut stmt = conn.prepare(&query)?;
    let triples = stmt
        .query_map(params.as_slice(), row_to_triple)?
        .collect::<std::result::Result<Vec<_>, _>>()?;

    Ok(QueryResult::new(triples))
}

/// Matches the current subject and predicate using the same physical-object
/// semantics as `get_by_predicate_object`, without enumerating other subjects.
pub(crate) fn subject_has_predicate_object(
    conn: &Connection,
    subject: &str,
    predicate: &str,
    object: &str,
) -> Result<bool> {
    let condition = match object {
        "true" => "t.object_boolean=1",
        "false" => "t.object_boolean=0",
        _ => "t.object=?3",
    };
    let sql = format!("SELECT subject, predicate, object, object_value, object_datatype, object_language, object_type, object_number, object_integer, object_boolean, tx, origin_id, retracted, created_at FROM triples t WHERE t.subject=?1 AND t.predicate=?2 AND {condition} AND t.retracted=0 AND t.is_current=1 ORDER BY t.tx DESC");
    let mut stmt = conn.prepare(&sql)?;
    let params: Vec<&dyn rusqlite::ToSql> = if object == "true" || object == "false" {
        vec![&subject, &predicate]
    } else {
        vec![&subject, &predicate, &object]
    };
    let mut found = false;
    for triple in stmt.query_map(params.as_slice(), row_to_triple)? {
        triple?;
        found = true;
    }
    Ok(found)
}

/// Returns current literal triples matching a predicate and literal value.
pub fn get_by_predicate_literal_value(
    conn: &Connection,
    predicate: &str,
    value: &str,
) -> Result<QueryResult> {
    let sql = format!(
        "SELECT subject, predicate, object, object_value, object_datatype, object_language,
                object_type, object_number, object_integer, object_boolean,
                tx, origin_id, retracted, created_at
         FROM triples t
         WHERE t.predicate = ?1 AND t.object_value = ?2 AND t.retracted = 0
         {} ORDER BY t.tx DESC",
        AND_IS_CURRENT
    );
    let mut stmt = conn.prepare(&sql)?;
    let triples = stmt
        .query_map([predicate, value], row_to_triple)?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(QueryResult::new(triples))
}

/// Maximum number of exact literal values accepted by a single batch lookup.
pub const MAX_PREDICATE_LITERAL_VALUES: usize = 500;

/// Returns current literal triples matching a predicate and any supplied lexical values.
///
/// The query is bounded to keep parameter count and result fanout controlled. Duplicate
/// input values are harmless and do not duplicate rows because matching uses SQL `IN`.
pub fn get_by_predicate_literal_values(
    conn: &Connection,
    predicate: &str,
    values: &[String],
) -> Result<QueryResult> {
    if values.is_empty() {
        return Ok(QueryResult::new(Vec::new()));
    }
    if values.len() > MAX_PREDICATE_LITERAL_VALUES {
        return Err(Box::new(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!(
                "literal batch contains {} values; maximum is {}",
                values.len(),
                MAX_PREDICATE_LITERAL_VALUES
            ),
        )));
    }

    let placeholders = (0..values.len())
        .map(|index| format!("?{}", index + 2))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "SELECT subject, predicate, object, object_value, object_datatype, object_language,
                object_type, object_number, object_integer, object_boolean,
                tx, origin_id, 0 AS retracted, created_at
         FROM triples_current
         WHERE predicate = ?1 AND object IS NULL AND object_type = 'literal'
           AND object_value IN ({})
         ORDER BY tx DESC, subject",
        placeholders
    );
    let mut params = Vec::with_capacity(values.len() + 1);
    params.push(SqlValue::Text(predicate.to_string()));
    params.extend(values.iter().cloned().map(SqlValue::Text));

    let mut stmt = conn.prepare(&sql)?;
    let triples = stmt
        .query_map(rusqlite::params_from_iter(params.iter()), row_to_triple)?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(QueryResult::new(triples))
}

/// Counts current subjects by their literal value for one predicate.
pub fn get_literal_value_counts_by_predicate(
    conn: &Connection,
    predicate: &str,
) -> Result<std::collections::HashMap<String, usize>> {
    let mut stmt = conn.prepare(
        "SELECT object_value, COUNT(DISTINCT subject)
         FROM triples_current
         WHERE predicate = ?1 AND object_type = 'literal' AND object_value IS NOT NULL
         GROUP BY object_value",
    )?;
    let counts = stmt
        .query_map([predicate], |row| {
            let count: i64 = row.get(1)?;
            let count = usize::try_from(count).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    1,
                    rusqlite::types::Type::Integer,
                    Box::new(error),
                )
            })?;
            Ok((row.get::<_, String>(0)?, count))
        })?
        .collect::<std::result::Result<std::collections::HashMap<_, _>, _>>()?;
    Ok(counts)
}

/// Sums current integer literal values for one predicate.
pub fn sum_integer_values_by_predicate(conn: &Connection, predicate: &str) -> Result<i64> {
    Ok(conn.query_row(
        "SELECT COALESCE(SUM(COALESCE(object_integer, CAST(object_value AS INTEGER))), 0)
         FROM triples_current
         WHERE predicate = ?1 AND object_type = 'literal'",
        [predicate],
        |row| row.get(0),
    )?)
}

#[derive(Debug, Clone)]
pub struct BacklinkRow {
    pub subject: String,
    pub predicate: String,
    pub source_class: Option<String>,
    pub group_total: usize,
    /// MAX(tx) of the backlink triple for this subject+predicate — same key
    /// `get_backlinks_page` orders by, so snapshot and paginated pages share
    /// the same cursor basis.
    pub last_tx: i64,
}

/// Returns up to `limit_per_group` backlinks per (predicate × source_class) group, ordered by
/// `last_tx DESC, subject ASC` — the same total order that `get_backlinks_page` uses so the
/// composite cursor derived from page-1 by the command layer is guaranteed to be contiguous with
/// subsequent paginated pages (no gap, no duplicate at the boundary).
///
/// **is_current = as-of snapshot_tx**: this function is always called inside the same
/// `executor.read` closure that computes `MAX(tx) = snapshot_tx`, so the WAL snapshot is
/// identical for both reads. Therefore `is_current = 1` is equivalent to `tx <= snapshot_tx`
/// on `triples_current` — no additional as-of filtering is needed.
pub fn get_backlinks_grouped_limited(
    conn: &Connection,
    object: &str,
    limit_per_group: usize,
) -> Result<Vec<BacklinkRow>> {
    use std::cmp::Reverse;
    use std::collections::{BinaryHeap, HashMap};

    if limit_per_group == 0 {
        return Ok(Vec::new());
    }
    if let Ok(Some(rows)) = super::current_relationships::grouped(conn, object, limit_per_group) {
        return Ok(rows);
    }
    let started = std::time::Instant::now();
    // The object-first historical index is cheap for sparse references. A popular
    // target can instead have many stale versions, so seek each active predicate's
    // current object range without visiting the old facts.
    const HISTORY_PROBE_LIMIT: i64 = 2_048;
    let dense_history: bool = conn
        .prepare_cached(
            "SELECT EXISTS(
                SELECT 1 FROM triples INDEXED BY idx_backlinks_active
                WHERE object = ?1 AND object_type='iri' AND retracted=0 AND predicate != 'rdf:type'
                LIMIT 1 OFFSET ?2
            )",
        )?
        .query_row(rusqlite::params![object, HISTORY_PROBE_LIMIT], |row| {
            row.get(0)
        })?;
    let source = if dense_history {
        "predicates(predicate) AS (
             SELECT MIN(predicate) FROM triples INDEXED BY idx_cur_pos
             WHERE is_current=1 AND retracted=0
             UNION ALL
             SELECT (
                 SELECT MIN(t.predicate) FROM triples t INDEXED BY idx_cur_pos
                 WHERE t.is_current=1 AND t.retracted=0 AND t.predicate > p.predicate
             )
             FROM predicates p WHERE p.predicate IS NOT NULL
         ),
         backlinks_raw AS MATERIALIZED (
             SELECT t.subject, t.predicate, MAX(t.tx) AS last_tx
             FROM predicates p
             CROSS JOIN triples t INDEXED BY idx_cur_pos
             WHERE p.predicate != 'rdf:type' AND t.predicate=p.predicate
               AND t.object=?1 AND t.subject!=?1 AND t.object_type='iri'
               AND t.is_current=1 AND t.retracted=0
             GROUP BY t.subject, t.predicate
         )"
    } else {
        "backlinks_raw AS MATERIALIZED (
             SELECT t.subject, t.predicate, MAX(t.tx) AS last_tx
             FROM triples t INDEXED BY idx_backlinks_active
             WHERE t.object=?1 AND t.subject!=?1 AND t.object_type='iri'
               AND t.predicate!='rdf:type' AND t.is_current=1 AND t.retracted=0
             GROUP BY t.subject, t.predicate
         )"
    };
    let type_index = if dense_history {
        "idx_cur_spo"
    } else {
        "idx_spr"
    };
    let sql = format!(
        "WITH RECURSIVE {source}
         SELECT br.subject, br.predicate, (
             SELECT MIN(tc.object) FROM triples tc INDEXED BY {type_index}
             WHERE tc.subject=br.subject AND tc.predicate='rdf:type'
               AND tc.object_type='iri' AND tc.retracted=0 AND tc.is_current=1
         ) AS source_class, br.last_tx
         FROM backlinks_raw br"
    );
    let mut stmt = conn.prepare_cached(&sql)?;
    use rusqlite::StatementStatus::{FullscanStep, VmStep};
    stmt.reset_status(FullscanStep);
    stmt.reset_status(VmStep);
    let execution_started = std::time::Instant::now();
    #[derive(Default)]
    struct Group {
        count: usize,
        newest: BinaryHeap<(Reverse<i64>, String)>,
    }

    // Keep the exact count of each group and only the rows that will be returned.
    // The heap's head is the oldest row, with the largest subject losing ties.
    let mut groups: HashMap<(String, Option<String>), Group> = HashMap::new();
    let mut candidates = 0;
    {
        let mut query_rows = stmt.query([object])?;
        while let Some(row) = query_rows.next()? {
            let group = groups.entry((row.get(1)?, row.get(2)?)).or_default();
            let candidate = (Reverse(row.get(3)?), row.get(0)?);
            candidates += 1;
            group.count += 1;
            if group.newest.len() < limit_per_group {
                group.newest.push(candidate);
            } else if let Some(mut oldest) = group.newest.peek_mut() {
                if candidate < *oldest {
                    *oldest = candidate;
                }
            }
        }
    }
    let mut rows: Vec<_> = groups
        .into_iter()
        .flat_map(|((predicate, source_class), group)| {
            group
                .newest
                .into_iter()
                .map(move |(Reverse(last_tx), subject)| BacklinkRow {
                    subject,
                    predicate: predicate.clone(),
                    source_class: source_class.clone(),
                    group_total: group.count,
                    last_tx,
                })
        })
        .collect();
    rows.sort_unstable_by(|a, b| {
        b.last_tx
            .cmp(&a.last_tx)
            .then_with(|| a.subject.cmp(&b.subject))
            .then_with(|| a.predicate.cmp(&b.predicate))
            .then_with(|| a.source_class.cmp(&b.source_class))
    });
    let elapsed_ms = started.elapsed().as_millis();
    if elapsed_ms >= 100 {
        crate::diagnostics::log_backend("debug", &format!(
            "[EAVTO] grouped_backlinks dense_history={dense_history} elapsed_ms={elapsed_ms} execution_ms={} candidates={candidates} rows={} fullscan_steps={} vm_steps={}",
            execution_started.elapsed().as_millis(), rows.len(), stmt.get_status(FullscanStep), stmt.get_status(VmStep),
        ));
    }

    Ok(rows)
}

/// Keyset-paginated backlinks page ordered by `last_tx DESC, subject ASC`, as-of `snapshot_tx`.
///
/// **As-of semantics**: a subject is a backlink iff its latest assertion of
/// (subject, `predicate`, `object`) with tx ≤ snapshot_tx is NOT retracted.
/// This matches page_as_of's membership model so the page-1 snapshot and the
/// "load more" calls share the same frozen set.
///
/// `source_class` is resolved as-of snapshot_tx using the same MAX(tx) rule.
///
/// **Composite cursor**: the caller supplies `after_cursor: Option<(i64, String)>` —
/// `(last_tx, subject)` of the last item returned on the previous page. The predicate
/// `(br.last_tx < cursor_tx) OR (br.last_tx = cursor_tx AND br.subject > cursor_subject)`
/// advances past items that share the same `last_tx`, eliminating the gap that a scalar
/// `last_tx` cursor produces when multiple backlinks land on the same transaction.
///
/// Returns `(subject_iri, last_tx)` pairs so the command layer can derive `next_cursor`
/// without a second query.
pub fn get_backlinks_page(
    conn: &Connection,
    object: &str,
    predicate: &str,
    source_class: Option<&str>,
    after_cursor: Option<(i64, String)>,
    limit: usize,
    snapshot_tx: i64,
) -> Result<Vec<(String, i64)>> {
    let base_ctes = format!(
        "
        WITH
        backlinks_raw AS (
            SELECT t.subject, t.tx AS last_tx
            FROM triples t
            WHERE t.object = ?1
              AND t.object_type = 'iri'
              AND t.predicate = ?2
              AND t.subject != ?1
              AND t.tx <= {snapshot_tx}
              AND t.tx = (
                  SELECT MAX(t2.tx) FROM triples t2
                  WHERE t2.subject = t.subject
                    AND t2.predicate = ?2
                    AND t2.object = ?1
                    AND t2.object_type = 'iri'
                    AND t2.tx <= {snapshot_tx}
              )
              AND t.retracted = 0
        ),
        subject_class AS (
            SELECT br.subject, MIN(tc.object) AS source_class
            FROM backlinks_raw br
            LEFT JOIN triples tc
              ON tc.subject = br.subject
             AND tc.predicate = 'rdf:type'
             AND tc.object_type = 'iri'
             AND tc.tx <= {snapshot_tx}
             AND tc.tx = (
                 SELECT MAX(t3.tx) FROM triples t3
                 WHERE t3.subject = tc.subject
                   AND t3.predicate = 'rdf:type'
                   AND t3.object_type = 'iri'
                   AND t3.tx <= {snapshot_tx}
                   AND t3.retracted = 0
             )
             AND tc.retracted = 0
            GROUP BY br.subject
        )
        SELECT br.subject, br.last_tx
        FROM backlinks_raw br
        LEFT JOIN subject_class sc ON sc.subject = br.subject
        WHERE sc.source_class IS ?3
    "
    );
    let rows: Vec<(String, i64)> = if let Some((cursor_tx, ref cursor_subject)) = after_cursor {
        let sql = format!(
            "{base_ctes}
          AND (br.last_tx < ?4 OR (br.last_tx = ?4 AND br.subject > ?5))
          ORDER BY br.last_tx DESC, br.subject ASC
          LIMIT ?6"
        );
        let mut stmt = conn.prepare(&sql)?;
        let x = stmt
            .query_map(
                rusqlite::params![
                    object,
                    predicate,
                    source_class,
                    cursor_tx,
                    cursor_subject,
                    limit as i64
                ],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
            )?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        x
    } else {
        let sql = format!(
            "{base_ctes}
          ORDER BY br.last_tx DESC, br.subject ASC
          LIMIT ?4"
        );
        let mut stmt = conn.prepare(&sql)?;
        let x = stmt
            .query_map(
                rusqlite::params![object, predicate, source_class, limit as i64],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
            )?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        x
    };
    Ok(rows)
}

/// A current inbound IRI reference to an object at a frozen transaction snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BacklinkReference {
    pub subject: String,
    pub predicate: String,
    /// Transaction of the complete subject/predicate value set at the snapshot.
    pub last_tx: i64,
}

/// Keyset-paginated inbound IRI references to `object`, across every predicate, as of
/// `snapshot_tx`.
///
/// Membership follows EAVTO's property-set semantics: the reference must be present in the
/// latest complete `(subject, predicate)` transaction at or before the snapshot, and that
/// assertion must not be retracted. Ordering is `last_tx DESC, subject ASC, predicate ASC`.
/// The cursor contains those same three ordering values from the final row of the previous
/// page, so ties remain stable and pages neither overlap nor skip entries.
pub fn get_all_backlinks_page(
    conn: &Connection,
    object: &str,
    snapshot_tx: i64,
    after_cursor: Option<(i64, String, String)>,
    limit: usize,
) -> Result<Vec<BacklinkReference>> {
    let base_ctes = "WITH target_groups AS (
         SELECT DISTINCT subject, predicate
         FROM triples
         WHERE object = ?1 AND object_type = 'iri' AND tx <= ?2
     ), latest_groups AS (
         SELECT t.subject, t.predicate, MAX(t.tx) AS group_tx
         FROM triples t
         JOIN target_groups target
           ON target.subject = t.subject AND target.predicate = t.predicate
         WHERE t.tx <= ?2
         GROUP BY t.subject, t.predicate
     ), active_links AS (
         SELECT DISTINCT t.subject, t.predicate, t.tx AS last_tx
         FROM triples t
         JOIN latest_groups latest
           ON latest.subject = t.subject
          AND latest.predicate = t.predicate
          AND latest.group_tx = t.tx
         WHERE t.object = ?1
           AND t.object_type = 'iri'
           AND t.retracted = 0
     )
     SELECT subject, predicate, last_tx FROM active_links";

    let sql = if after_cursor.is_some() {
        format!(
            "{base_ctes}
             WHERE last_tx < ?3
                OR (last_tx = ?3 AND subject > ?4)
                OR (last_tx = ?3 AND subject = ?4 AND predicate > ?5)
             ORDER BY last_tx DESC, subject ASC, predicate ASC
             LIMIT ?6"
        )
    } else {
        format!(
            "{base_ctes}
             ORDER BY last_tx DESC, subject ASC, predicate ASC
             LIMIT ?3"
        )
    };

    let mut stmt = conn.prepare(&sql)?;
    let rows = if let Some((cursor_tx, cursor_subject, cursor_predicate)) = after_cursor {
        stmt.query_map(
            rusqlite::params![
                object,
                snapshot_tx,
                cursor_tx,
                cursor_subject,
                cursor_predicate,
                limit as i64
            ],
            |row| {
                Ok(BacklinkReference {
                    subject: row.get(0)?,
                    predicate: row.get(1)?,
                    last_tx: row.get(2)?,
                })
            },
        )?
        .collect::<std::result::Result<Vec<_>, _>>()?
    } else {
        stmt.query_map(
            rusqlite::params![object, snapshot_tx, limit as i64],
            |row| {
                Ok(BacklinkReference {
                    subject: row.get(0)?,
                    predicate: row.get(1)?,
                    last_tx: row.get(2)?,
                })
            },
        )?
        .collect::<std::result::Result<Vec<_>, _>>()?
    };
    Ok(rows)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncomingRelationPage {
    pub items: Vec<(String, String)>,
    pub total_count: usize,
    pub has_more: bool,
}

/// Lists entities that point to `target` through `link_predicate`, ordered by a
/// literal sort property and stable subject IRI tie-breaker. All membership and
/// ordering values are read as of the same immutable store snapshot.
pub fn get_incoming_relation_page(
    conn: &Connection,
    target: &str,
    link_predicate: &str,
    source_class: &str,
    sort_predicate: &str,
    direction: &str,
    after_cursor: Option<(String, String)>,
    total_count_hint: Option<usize>,
    limit: usize,
    snapshot_tx: i64,
) -> Result<IncomingRelationPage> {
    if !matches!(direction, "asc" | "desc") {
        return Err("direction must be 'asc' or 'desc'".into());
    }
    if limit == 0 {
        return Err("limit must be positive".into());
    }
    if snapshot_tx < 0 {
        return Err("snapshot_tx must be non-negative".into());
    }

    let sort_operator = if direction == "asc" { ">" } else { "<" };
    let sort_order = if direction == "asc" { "ASC" } else { "DESC" };
    // Start from the requested target's incoming links. Grouping every subject in
    // the EAVTO history before applying the target predicate makes a small page
    // scale with the entire graph. idx_pos narrows candidates to this target;
    // idx_spr resolves each candidate's latest value at the immutable snapshot.
    let matching_ctes = format!(
        "WITH links AS (
            SELECT l.subject FROM triples l INDEXED BY idx_pos
            WHERE l.predicate = ?1 AND l.object = ?2 AND l.object_type = 'iri'
              AND l.tx <= ?5
              AND l.tx = (
                  SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr
                  WHERE x.subject = l.subject AND x.predicate = ?1 AND x.tx <= ?5
              )
              AND l.retracted = 0
        ), current_type_tx AS (
            SELECT t.subject, MAX(t.tx) AS tx FROM links l
            JOIN triples t INDEXED BY idx_spr ON t.subject = l.subject
            WHERE t.predicate = 'rdf:type' AND t.tx <= ?5 GROUP BY t.subject
        ), typed AS (
            SELECT t.subject FROM current_type_tx ty
            JOIN triples t ON t.subject = ty.subject AND t.predicate = 'rdf:type' AND t.tx = ty.tx
            WHERE t.object = ?3 AND t.object_type = 'iri' AND t.retracted = 0
        ), current_sort_tx AS (
            SELECT t.subject, MAX(t.tx) AS tx FROM typed ty
            JOIN triples t INDEXED BY idx_spr ON t.subject = ty.subject
            WHERE t.predicate = ?4 AND t.tx <= ?5 GROUP BY t.subject
        ), keyed AS (
            SELECT s.subject,
                   COALESCE(s.object_value, CAST(s.object_integer AS TEXT),
                            CAST(s.object_number AS TEXT), s.object) AS sort_value
            FROM current_sort_tx st
            JOIN triples s ON s.subject = st.subject AND s.predicate = ?4 AND s.tx = st.tx
            WHERE s.retracted = 0
              AND COALESCE(s.object_value, CAST(s.object_integer AS TEXT),
                           CAST(s.object_number AS TEXT), s.object) IS NOT NULL
        )"
    );

    let total_count = if let Some(total_count) = total_count_hint {
        total_count
    } else {
        let count_sql = format!("{matching_ctes} SELECT COUNT(*) FROM keyed");
        let count: i64 = conn.query_row(
            &count_sql,
            rusqlite::params![
                link_predicate,
                target,
                source_class,
                sort_predicate,
                snapshot_tx
            ],
            |row| row.get(0),
        )?;
        usize::try_from(count)?
    };

    let fetch_limit = limit
        .checked_add(1)
        .and_then(|value| i64::try_from(value).ok())
        .ok_or("limit is too large")?;
    let page_sql = if after_cursor.is_some() {
        format!(
            "{matching_ctes}
             SELECT subject, sort_value FROM keyed
             WHERE sort_value {sort_operator} ?6
                OR (sort_value = ?6 AND subject {sort_operator} ?7)
             ORDER BY sort_value {sort_order}, subject {sort_order}
             LIMIT ?8"
        )
    } else {
        format!(
            "{matching_ctes}
             SELECT subject, sort_value FROM keyed
             ORDER BY sort_value {sort_order}, subject {sort_order}
             LIMIT ?6"
        )
    };
    let mut stmt = conn.prepare(&page_sql)?;
    let mut items = if let Some((cursor_value, cursor_subject)) = after_cursor {
        stmt.query_map(
            rusqlite::params![
                link_predicate,
                target,
                source_class,
                sort_predicate,
                snapshot_tx,
                cursor_value,
                cursor_subject,
                fetch_limit
            ],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )?
        .collect::<std::result::Result<Vec<_>, _>>()?
    } else {
        stmt.query_map(
            rusqlite::params![
                link_predicate,
                target,
                source_class,
                sort_predicate,
                snapshot_tx,
                fetch_limit
            ],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )?
        .collect::<std::result::Result<Vec<_>, _>>()?
    };
    let has_more = items.len() > limit;
    if has_more {
        items.pop();
    }
    Ok(IncomingRelationPage {
        items,
        total_count,
        has_more,
    })
}

#[cfg(test)]
mod incoming_relation_page_tests {
    use super::*;
    use crate::eavto::{store, test_helpers::setup_test_db, Object, Triple};

    fn setup_relation_db() -> Connection {
        let conn = setup_test_db();
        conn.execute_batch(
            "CREATE INDEX idx_pos ON triples(predicate, object, object_value, subject, tx, origin_id)",
        )
        .unwrap();
        conn
    }

    #[test]
    fn keyset_pages_are_chronological_stable_and_snapshot_scoped() {
        let mut conn = setup_relation_db();
        let triples = [
            Triple::new("test:m1", "rdf:type", Object::Iri("test:Message".into())),
            Triple::new("test:m2", "rdf:type", Object::Iri("test:Message".into())),
            Triple::new("test:m3", "rdf:type", Object::Iri("test:Message".into())),
            Triple::new("test:ignored", "rdf:type", Object::Iri("test:Other".into())),
            Triple::new("test:m1", "test:conversation", Object::Iri("test:c".into())),
            Triple::new("test:m2", "test:conversation", Object::Iri("test:c".into())),
            Triple::new("test:m3", "test:conversation", Object::Iri("test:c".into())),
            Triple::new(
                "test:ignored",
                "test:conversation",
                Object::Iri("test:c".into()),
            ),
            Triple::new(
                "test:m1",
                "test:sentAt",
                Object::Literal {
                    value: "2026-01-01T00:00:00Z".into(),
                    datatype: Some("xsd:dateTime".into()),
                    language: None,
                },
            ),
            Triple::new(
                "test:m2",
                "test:sentAt",
                Object::Literal {
                    value: "2026-01-02T00:00:00Z".into(),
                    datatype: Some("xsd:dateTime".into()),
                    language: None,
                },
            ),
            Triple::new(
                "test:m3",
                "test:sentAt",
                Object::Literal {
                    value: "2026-01-03T00:00:00Z".into(),
                    datatype: Some("xsd:dateTime".into()),
                    language: None,
                },
            ),
            Triple::new(
                "test:ignored",
                "test:sentAt",
                Object::Literal {
                    value: "2026-01-04T00:00:00Z".into(),
                    datatype: Some("xsd:dateTime".into()),
                    language: None,
                },
            ),
        ];
        store::assert_triples(&mut conn, &triples, "incoming-relation-page-test").unwrap();
        let snapshot_tx = current_snapshot_tx(&conn).unwrap();
        let first = get_incoming_relation_page(
            &conn,
            "test:c",
            "test:conversation",
            "test:Message",
            "test:sentAt",
            "asc",
            None,
            None,
            2,
            snapshot_tx,
        )
        .unwrap();
        assert_eq!(first.total_count, 3);
        assert!(first.has_more);
        assert_eq!(
            first
                .items
                .iter()
                .map(|(iri, _)| iri.as_str())
                .collect::<Vec<_>>(),
            vec!["test:m1", "test:m2"]
        );

        let second = get_incoming_relation_page(
            &conn,
            "test:c",
            "test:conversation",
            "test:Message",
            "test:sentAt",
            "asc",
            first
                .items
                .last()
                .map(|(iri, value)| (value.clone(), iri.clone())),
            Some(first.total_count),
            2,
            snapshot_tx,
        )
        .unwrap();
        assert_eq!(second.total_count, 3);
        assert!(!second.has_more);
        assert_eq!(
            second
                .items
                .iter()
                .map(|(iri, _)| iri.as_str())
                .collect::<Vec<_>>(),
            vec!["test:m3"]
        );
    }

    #[test]
    fn large_incoming_relation_has_accurate_count_and_no_page_gaps_or_duplicates() {
        const MESSAGE_COUNT: usize = 4_672;
        const PAGE_SIZE: usize = 25;
        let mut conn = setup_relation_db();
        let mut triples = Vec::with_capacity(MESSAGE_COUNT * 3);
        for index in 0..MESSAGE_COUNT {
            let subject = format!("test:message-{index:04}");
            let hour = index / 3_600;
            let minute = (index % 3_600) / 60;
            let second = index % 60;
            triples.push(Triple::new(
                &subject,
                "rdf:type",
                Object::Iri("test:Message".into()),
            ));
            triples.push(Triple::new(
                &subject,
                "test:conversation",
                Object::Iri("test:conversation-1".into()),
            ));
            triples.push(Triple::new(
                &subject,
                "test:sentAt",
                Object::Literal {
                    value: format!("2026-01-01T{hour:02}:{minute:02}:{second:02}Z"),
                    datatype: Some("xsd:dateTime".into()),
                    language: None,
                },
            ));
        }
        store::assert_triples(&mut conn, &triples, "incoming-relation-page-test").unwrap();
        let snapshot_tx = current_snapshot_tx(&conn).unwrap();
        let mut cursor = None;
        let mut total_count_hint = None;
        let mut seen = Vec::with_capacity(MESSAGE_COUNT);
        loop {
            let page = get_incoming_relation_page(
                &conn,
                "test:conversation-1",
                "test:conversation",
                "test:Message",
                "test:sentAt",
                "asc",
                cursor,
                total_count_hint,
                PAGE_SIZE,
                snapshot_tx,
            )
            .unwrap();
            assert_eq!(page.total_count, MESSAGE_COUNT);
            assert_eq!(page.has_more, seen.len() + page.items.len() < MESSAGE_COUNT);
            total_count_hint = Some(page.total_count);
            seen.extend(page.items.iter().map(|(subject, _)| subject.clone()));
            if !page.has_more {
                break;
            }
            cursor = page
                .items
                .last()
                .map(|(subject, value)| (value.clone(), subject.clone()));
        }
        assert_eq!(seen.len(), MESSAGE_COUNT);
        assert_eq!(seen.first().map(String::as_str), Some("test:message-0000"));
        assert_eq!(seen.last().map(String::as_str), Some("test:message-4671"));
        let unique = seen.iter().collect::<std::collections::HashSet<_>>();
        assert_eq!(unique.len(), MESSAGE_COUNT);
    }
}

/// One row returned by [`get_property_values_grouped_limited`] and [`get_property_values_page`].
/// Covers both IRI/blank values (`object` column) and literal values (`object_value` column).
#[derive(Debug, Clone)]
pub struct PropertyValueRow {
    pub predicate: String,
    pub object: Option<String>,
    pub object_value: Option<String>,
    pub object_datatype: Option<String>,
    pub object_type: String,
    pub object_language: Option<String>,
    /// MAX(tx) of this value's triple — used as the `value_tx` ordering key and cursor field.
    pub value_tx: i64,
    /// Total count of current values for this predicate on the subject.
    pub group_total: usize,
}

/// Returns up to `limit_per_group` forward property values per predicate group, ordered by
/// `value_tx DESC, COALESCE(object, object_value) ASC` — the same total order that
/// `get_property_values_page` uses, ensuring the composite cursor derived from page-1 is
/// contiguous with subsequent paginated pages.
///
/// **is_current = as-of snapshot_tx**: called inside the same `executor.read` closure that
/// computes `MAX(tx) = snapshot_tx`; `is_current = 1` is equivalent to `tx <= snapshot_tx`
/// without an additional filter.
///
/// `excluded_predicates`: slice of predicate IRIs to skip (system predicates handled separately
/// — e.g. `rdf:type`, `rdfs:label`, `rdfs:comment`, `foundation:hasIcon`). The caller supplies
/// these so this function remains free of Foundation-specific IRIs.
pub fn get_property_values_grouped_limited(
    conn: &Connection,
    subject: &str,
    limit_per_group: usize,
    excluded_predicates: &[&str],
) -> Result<Vec<PropertyValueRow>> {
    let excl_phs = if excluded_predicates.is_empty() {
        String::new()
    } else {
        let phs = excluded_predicates
            .iter()
            .map(|_| "?")
            .collect::<Vec<_>>()
            .join(", ");
        format!("AND t.predicate NOT IN ({phs})")
    };

    let sql = format!(
        "WITH
         vals_raw AS (
             SELECT t.predicate,
                    t.object,
                    t.object_value,
                    t.object_datatype,
                    t.object_type,
                    t.object_language,
                    t.tx AS value_tx
             FROM triples t
             WHERE t.subject = ?1
               AND t.retracted = 0
               AND t.is_current = 1
               {excl_phs}
         ),
         group_counts AS (
             SELECT predicate, COUNT(*) AS total
             FROM vals_raw
             GROUP BY predicate
         ),
         ranked AS (
             SELECT
                 vr.predicate,
                 vr.object,
                 vr.object_value,
                 vr.object_datatype,
                 vr.object_type,
                 vr.object_language,
                 vr.value_tx,
                 gc.total AS group_total,
                 ROW_NUMBER() OVER (
                     PARTITION BY vr.predicate
                     ORDER BY vr.value_tx DESC, COALESCE(vr.object, vr.object_value) ASC
                 ) AS rn
             FROM vals_raw vr
             JOIN group_counts gc ON gc.predicate = vr.predicate
         )
         SELECT predicate, object, object_value, object_datatype, object_type, object_language,
                value_tx, group_total
         FROM ranked
         WHERE rn <= {limit_per_group}
         ORDER BY value_tx DESC, COALESCE(object, object_value) ASC"
    );

    let mut params: Vec<rusqlite::types::Value> =
        vec![rusqlite::types::Value::Text(subject.to_string())];
    for p in excluded_predicates {
        params.push(rusqlite::types::Value::Text(p.to_string()));
    }

    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt
        .query_map(rusqlite::params_from_iter(params.iter()), |row| {
            let group_total: i64 = row.get(7)?;
            Ok(PropertyValueRow {
                predicate: row.get(0)?,
                object: row.get(1)?,
                object_value: row.get(2)?,
                object_datatype: row.get(3)?,
                object_type: row.get::<_, String>(4)?,
                object_language: row.get(5)?,
                value_tx: row.get(6)?,
                group_total: group_total as usize,
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(rows)
}

/// Keyset-paginated property values page ordered by `value_tx DESC, COALESCE(object, object_value) ASC`,
/// as-of `snapshot_tx`.
///
/// **As-of semantics**: the complete value set is the latest transaction for the
/// (subject, predicate) pair at or before `snapshot_tx`. Assertions replace the set,
/// while append operations write the complete appended set in one transaction.
///
/// **Composite cursor**: `after_cursor = Some((cursor_tx, cursor_obj_key))` where
/// `cursor_obj_key = COALESCE(object, object_value)` of the last returned row.
/// Predicate: `(value_tx < cursor_tx) OR (value_tx = cursor_tx AND COALESCE(object, object_value) > cursor_obj_key)`
/// — advances past rows sharing the same `value_tx` without gaps.
///
/// `excluded_predicates`: same set as in `get_property_values_grouped_limited` — passed by caller,
/// not hardcoded here.
///
/// Returns `PropertyValueRow` (without `group_total`, set to 0) so the command layer can derive
/// `next_cursor` from the last row's `(value_tx, COALESCE(object, object_value))`.
pub fn get_property_values_page(
    conn: &Connection,
    subject: &str,
    predicate: &str,
    after_cursor: Option<(i64, String)>,
    limit: usize,
    snapshot_tx: i64,
) -> Result<Vec<PropertyValueRow>> {
    const BASE_CTE: &str = "
        WITH vals_raw AS (
            SELECT t.object,
                   t.object_value,
                   t.object_datatype,
                   t.object_type,
                   t.object_language,
                   t.tx AS value_tx
            FROM triples t INDEXED BY idx_spr
            WHERE t.subject = ?1
              AND t.predicate = ?2
              AND t.retracted = 0
              AND t.tx = (
                  SELECT MAX(tx)
                  FROM triples INDEXED BY idx_spr
                  WHERE subject = ?1 AND predicate = ?2 AND tx <= ?3
              )
        )
        SELECT object, object_value, object_datatype, object_type, object_language, value_tx
        FROM vals_raw
    ";
    static CURSOR_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        format!(
        "{BASE_CTE}\nWHERE (value_tx < ?4 OR (value_tx = ?4 AND COALESCE(object, object_value) > ?5))\nORDER BY value_tx DESC, COALESCE(object, object_value) ASC\nLIMIT ?6"
    )
    });
    static FIRST_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        format!("{BASE_CTE}\nORDER BY value_tx DESC, COALESCE(object, object_value) ASC\nLIMIT ?4")
    });

    let rows: Vec<PropertyValueRow> = if let Some((cursor_tx, ref cursor_obj_key)) = after_cursor {
        let mut stmt = conn.prepare_cached(&CURSOR_SQL)?;
        let x = stmt
            .query_map(
                rusqlite::params![
                    subject,
                    predicate,
                    snapshot_tx,
                    cursor_tx,
                    cursor_obj_key,
                    limit as i64
                ],
                |row| {
                    Ok(PropertyValueRow {
                        predicate: predicate.to_string(),
                        object: row.get(0)?,
                        object_value: row.get(1)?,
                        object_datatype: row.get(2)?,
                        object_type: row.get::<_, String>(3)?,
                        object_language: row.get(4)?,
                        value_tx: row.get(5)?,
                        group_total: 0,
                    })
                },
            )?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        x
    } else {
        let mut stmt = conn.prepare_cached(&FIRST_SQL)?;
        let x = stmt
            .query_map(
                rusqlite::params![subject, predicate, snapshot_tx, limit as i64],
                |row| {
                    Ok(PropertyValueRow {
                        predicate: predicate.to_string(),
                        object: row.get(0)?,
                        object_value: row.get(1)?,
                        object_datatype: row.get(2)?,
                        object_type: row.get::<_, String>(3)?,
                        object_language: row.get(4)?,
                        value_tx: row.get(5)?,
                        group_total: 0,
                    })
                },
            )?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        x
    };
    Ok(rows)
}

#[cfg(test)]
mod property_values_page_snapshot_tests {
    use super::*;
    use crate::eavto::test_helpers::setup_test_db;

    fn insert_group(conn: &Connection, values: &[&str]) -> i64 {
        conn.execute(
            "INSERT INTO transactions (origin, created_at) VALUES ('test', 0)",
            [],
        )
        .unwrap();
        let tx = conn.last_insert_rowid();
        for value in values {
            conn.execute(
                "INSERT INTO triples \
                 (subject, predicate, object_value, object_type, tx, origin_id, retracted, created_at, is_current) \
                 VALUES ('ex:Subject', 'ex:values', ?1, 'literal', ?2, 1, 0, 0, 1)",
                rusqlite::params![value, tx],
            )
            .unwrap();
        }
        tx
    }

    fn page(
        conn: &Connection,
        snapshot_tx: i64,
        after: Option<(i64, String)>,
        limit: usize,
    ) -> Vec<PropertyValueRow> {
        get_property_values_page(conn, "ex:Subject", "ex:values", after, limit, snapshot_tx)
            .unwrap()
    }

    fn page_values(rows: &[PropertyValueRow]) -> Vec<String> {
        rows.iter()
            .map(|row| row.object_value.clone().unwrap())
            .collect()
    }

    #[test]
    fn cached_page_preserves_groups_retractions_duplicates_and_cursor() {
        let conn = setup_test_db();
        let first = insert_group(&conn, &["A", "A", "B", "C"]);
        let second = insert_group(&conn, &["B", "C"]);
        conn.execute(
            "INSERT INTO transactions (origin, created_at) VALUES ('test', 0)",
            [],
        )
        .unwrap();
        let retracted = conn.last_insert_rowid();
        conn.execute("INSERT INTO triples (subject,predicate,object_value,object_type,tx,origin_id,retracted,created_at,is_current) VALUES ('ex:Subject','ex:values','B','literal',?1,1,1,0,1)", [retracted]).unwrap();
        for _ in 0..2 {
            let old = page(&conn, first, None, 10);
            assert_eq!(page_values(&old), ["A", "A", "B", "C"]);
            assert!(old.iter().all(|row| row.value_tx == first
                && row.object_type == "literal"
                && row.object_datatype.is_none()));
            assert_eq!(
                page_values(&page(&conn, first, Some((first, "A".into())), 10)),
                ["B", "C"]
            );
            assert_eq!(page_values(&page(&conn, second, None, 1)), ["B"]);
            assert_eq!(
                page_values(&page(&conn, second, Some((second, "B".into())), 10)),
                ["C"]
            );
            assert!(page(&conn, retracted, None, 10).is_empty());
        }
    }

    #[test]
    fn replaced_multivalue_set_does_not_resurrect_removed_values_across_pages() {
        let conn = setup_test_db();
        let tx_abc = insert_group(&conn, &["A", "B", "C"]);
        let tx_ab = insert_group(&conn, &["A", "B"]);

        let first = page(&conn, tx_ab, None, 1);
        assert_eq!(page_values(&first), ["A"]);
        let cursor = (first[0].value_tx, first[0].object_value.clone().unwrap());
        let second = page(&conn, tx_ab, Some(cursor), 2);
        assert_eq!(page_values(&second), ["B"]);
        assert_eq!(second.len(), 1, "removed historical C must not reappear");

        let historical = page(&conn, tx_abc, None, 10);
        assert_eq!(page_values(&historical), ["A", "B", "C"]);
    }

    #[test]
    fn later_write_does_not_change_pages_pinned_to_prior_snapshot() {
        let conn = setup_test_db();
        let _tx_abc = insert_group(&conn, &["A", "B", "C"]);
        let tx_ab = insert_group(&conn, &["A", "B"]);

        let first = page(&conn, tx_ab, None, 1);
        let cursor = (first[0].value_tx, first[0].object_value.clone().unwrap());
        insert_group(&conn, &["A"]);

        let second = page(&conn, tx_ab, Some(cursor), 10);
        assert_eq!(page_values(&second), ["B"]);
        assert_eq!(page(&conn, tx_ab, None, 10).len(), 2);
    }
}

pub fn get_predicates_for_subjects(
    conn: &Connection,
    subjects: &[String],
    predicates: &[&str],
) -> Result<Vec<(String, String, Object)>> {
    if subjects.is_empty() || predicates.is_empty() {
        return Ok(Vec::new());
    }
    let subject_phs = subjects.iter().map(|_| "?").collect::<Vec<_>>().join(", ");
    let predicate_phs = predicates
        .iter()
        .map(|_| "?")
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "SELECT subject, predicate, object, object_value, object_datatype, object_language,
                object_type, object_number, object_integer, object_boolean,
                tx, origin_id, retracted, created_at
         FROM triples t
         WHERE t.subject IN ({}) AND t.predicate IN ({}) AND t.retracted = 0
         {}
         ORDER BY t.subject, t.predicate, t.tx DESC",
        subject_phs, predicate_phs, AND_IS_CURRENT
    );
    let mut params: Vec<SqlValue> = subjects.iter().map(|s| SqlValue::Text(s.clone())).collect();
    params.extend(predicates.iter().map(|p| SqlValue::Text(p.to_string())));
    let mut stmt = conn.prepare(&sql)?;
    let triples = stmt
        .query_map(rusqlite::params_from_iter(params.iter()), row_to_triple)?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(triples
        .into_iter()
        .map(|t| (t.subject, t.predicate, t.object))
        .collect())
}

pub fn get_first_iri_property_batch(
    conn: &Connection,
    subjects: &[String],
    predicate: &str,
) -> Result<std::collections::HashMap<String, String>> {
    if subjects.is_empty() {
        return Ok(std::collections::HashMap::new());
    }
    let placeholders = subjects.iter().map(|_| "?").collect::<Vec<_>>().join(", ");
    let sql = format!(
        "SELECT subject, object FROM triples t
         WHERE t.subject IN ({}) AND t.predicate = ? AND t.object_type = 'iri'
           AND t.retracted = 0
           {}
         ORDER BY t.subject, t.tx DESC",
        placeholders, AND_IS_CURRENT
    );
    let mut params: Vec<SqlValue> = subjects.iter().map(|s| SqlValue::Text(s.clone())).collect();
    params.push(SqlValue::Text(predicate.to_string()));
    let mut stmt = conn.prepare(&sql)?;
    let mut map = std::collections::HashMap::new();
    let rows = stmt.query_map(rusqlite::params_from_iter(params.iter()), |row| {
        let subject: String = row.get(0)?;
        let object: String = row.get(1)?;
        Ok((subject, object))
    })?;
    for row in rows {
        let (subject, object) = row?;
        map.entry(subject).or_insert(object);
    }
    Ok(map)
}

#[allow(dead_code)]
pub fn get_at_time(conn: &Connection, entity: &str, tx: i64) -> Result<QueryResult> {
    let mut stmt = conn.prepare(
        "SELECT subject, predicate, object, object_value, object_datatype, object_language,
                object_type, object_number, object_integer, object_boolean,
                tx, origin_id, retracted, created_at
         FROM triples
         WHERE subject = ? AND tx <= ? AND retracted = 0
         ORDER BY predicate, tx DESC",
    )?;

    let triples = stmt
        .query_map([entity, tx.to_string().as_str()], row_to_triple)?
        .collect::<std::result::Result<Vec<_>, _>>()?;

    let mut seen_predicates = std::collections::HashSet::new();
    let snapshot: Vec<Triple> = triples
        .into_iter()
        .filter(|t| seen_predicates.insert(t.predicate.clone()))
        .collect();

    Ok(QueryResult::new(snapshot))
}

#[allow(dead_code)]
pub fn get_by_origin(conn: &Connection, origin_id: i64) -> Result<QueryResult> {
    let mut stmt = conn.prepare(
        "SELECT subject, predicate, object, object_value, object_datatype, object_language,
                object_type, object_number, object_integer, object_boolean,
                tx, origin_id, retracted, created_at
         FROM triples
         WHERE origin_id = ? AND retracted = 0
         ORDER BY tx DESC",
    )?;

    let triples = stmt
        .query_map([origin_id], row_to_triple)?
        .collect::<std::result::Result<Vec<_>, _>>()?;

    Ok(QueryResult::new(triples))
}

#[allow(dead_code)]
pub fn get_history(conn: &Connection, entity: &str) -> Result<Vec<(i64, Vec<Triple>)>> {
    let mut stmt = conn.prepare(
        "SELECT subject, predicate, object, object_value, object_datatype, object_language,
                object_type, object_number, object_integer, object_boolean,
                tx, origin_id, retracted, created_at
         FROM triples
         WHERE subject = ?
         ORDER BY tx ASC",
    )?;

    let all_triples: Vec<Triple> = stmt
        .query_map([entity], row_to_triple)?
        .collect::<std::result::Result<Vec<_>, _>>()?;

    let mut history: std::collections::HashMap<i64, Vec<Triple>> = std::collections::HashMap::new();
    for triple in all_triples {
        history
            .entry(triple.tx)
            .or_insert_with(Vec::new)
            .push(triple);
    }

    let mut result: Vec<(i64, Vec<Triple>)> = history.into_iter().collect();
    result.sort_by_key(|(tx, _)| *tx);

    Ok(result)
}

/// For each (subject, predicate) pair in `pairs`, returns the MAX(tx) of the triple
/// where that subject→predicate points to `object`. This is the `last_tx` of the
/// backlink triple — the same key `get_backlinks_page` orders by, ensuring the
/// snapshot sort and page-2+ sort use the same cursor basis.
pub fn get_backlink_last_tx_batch(
    conn: &Connection,
    object: &str,
    pairs: &[(String, String)],
) -> Result<std::collections::HashMap<(String, String), i64>> {
    if pairs.is_empty() {
        return Ok(std::collections::HashMap::new());
    }
    let placeholders = pairs.iter().map(|_| "(?,?)").collect::<Vec<_>>().join(", ");
    let sql = format!(
        "SELECT subject, predicate, MAX(tx) \
         FROM triples \
         WHERE retracted = 0 \
           AND object = ? \
           AND object_type = 'iri' \
           AND (subject, predicate) IN ({}) \
         GROUP BY subject, predicate",
        placeholders
    );
    let mut params: Vec<Box<dyn rusqlite::ToSql>> = Vec::with_capacity(1 + pairs.len() * 2);
    params.push(Box::new(object.to_string()));
    for (subj, pred) in pairs {
        params.push(Box::new(subj.clone()));
        params.push(Box::new(pred.clone()));
    }
    let param_refs: Vec<&dyn rusqlite::ToSql> = params.iter().map(|b| b.as_ref()).collect();
    let mut stmt = conn.prepare(&sql)?;
    let result = stmt
        .query_map(param_refs.as_slice(), |row| {
            let subject: String = row.get(0)?;
            let predicate: String = row.get(1)?;
            let max_tx: i64 = row.get(2)?;
            Ok(((subject, predicate), max_tx))
        })?
        .collect::<std::result::Result<std::collections::HashMap<_, _>, _>>()?;
    Ok(result)
}

pub fn batch_load_triples_for_subjects(
    conn: &Connection,
    subjects: &[String],
) -> Result<std::collections::HashMap<String, Vec<Triple>>> {
    if subjects.is_empty() {
        return Ok(std::collections::HashMap::new());
    }

    // SQLite limits bound variables per statement. Chunking at 500 keeps well below
    // the default SQLITE_LIMIT_VARIABLE_NUMBER (999) even when other params are present.
    const CHUNK_SIZE: usize = 500;

    if subjects.len() <= CHUNK_SIZE {
        return batch_load_triples_chunk(conn, subjects);
    }

    let t0 = std::time::Instant::now();
    let mut map: std::collections::HashMap<String, Vec<Triple>> = std::collections::HashMap::new();
    for chunk in subjects.chunks(CHUNK_SIZE) {
        let chunk_map = batch_load_triples_chunk(conn, chunk)?;
        for (subj, triples) in chunk_map {
            map.entry(subj).or_default().extend(triples);
        }
    }
    let elapsed = t0.elapsed().as_millis();
    if elapsed > 10 || subjects.len() > 50 {
        crate::diagnostics::log_backend(
            "debug",
            &format!(
                "[EAVTO] batch_load({} subjects, chunked) → {} triples {}ms",
                subjects.len(),
                map.len(),
                elapsed
            ),
        );
    }
    Ok(map)
}

fn batch_load_triples_chunk(
    conn: &Connection,
    subjects: &[String],
) -> Result<std::collections::HashMap<String, Vec<Triple>>> {
    let placeholders = subjects.iter().map(|_| "?").collect::<Vec<_>>().join(", ");
    // Window function (single pass over the filtered rows) instead of a correlated subquery
    // per row — avoids N re-executions of the inner MAX query when batching many subjects.
    let sql = format!(
        "SELECT subject, predicate, object, object_value, object_datatype, object_language,
                object_type, object_number, object_integer, object_boolean,
                tx, origin_id, retracted, created_at
         FROM (
             SELECT subject, predicate, object, object_value, object_datatype, object_language,
                    object_type, object_number, object_integer, object_boolean,
                    tx, origin_id, retracted, created_at,
                    MAX(tx) OVER (PARTITION BY subject, predicate) AS max_tx
             FROM triples
             WHERE subject IN ({}) AND retracted = 0
         )
         WHERE tx = max_tx
         ORDER BY subject, predicate, tx DESC",
        placeholders
    );
    let params: Vec<SqlValue> = subjects.iter().map(|s| SqlValue::Text(s.clone())).collect();
    let t0 = std::time::Instant::now();
    let mut stmt = conn.prepare(&sql)?;
    let triples = stmt
        .query_map(rusqlite::params_from_iter(params.iter()), row_to_triple)?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let mut map: std::collections::HashMap<String, Vec<Triple>> = std::collections::HashMap::new();
    for triple in triples {
        map.entry(triple.subject.clone()).or_default().push(triple);
    }
    let elapsed = t0.elapsed().as_millis();
    if elapsed > 10 || subjects.len() > 50 {
        crate::diagnostics::log_backend(
            "debug",
            &format!(
                "[EAVTO] batch_load({} subjects) → {} triples {}ms",
                subjects.len(),
                map.len(),
                elapsed
            ),
        );
    }
    Ok(map)
}

pub fn batch_load_retracted_triples_for_subjects(
    conn: &Connection,
    subjects: &[String],
) -> Result<std::collections::HashMap<String, Vec<Triple>>> {
    if subjects.is_empty() {
        return Ok(std::collections::HashMap::new());
    }
    let placeholders = subjects.iter().map(|_| "?").collect::<Vec<_>>().join(", ");
    let sql = format!(
        "SELECT subject, predicate, object, object_value, object_datatype, object_language,
                object_type, object_number, object_integer, object_boolean,
                tx, origin_id, retracted, created_at
         FROM triples
         WHERE subject IN ({}) AND retracted = 1
         ORDER BY subject, predicate, tx DESC",
        placeholders
    );
    let params: Vec<SqlValue> = subjects.iter().map(|s| SqlValue::Text(s.clone())).collect();
    let mut stmt = conn.prepare(&sql)?;
    let triples = stmt
        .query_map(rusqlite::params_from_iter(params.iter()), row_to_triple)?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let mut map: std::collections::HashMap<String, Vec<Triple>> = std::collections::HashMap::new();
    for triple in triples {
        map.entry(triple.subject.clone()).or_default().push(triple);
    }
    Ok(map)
}

pub(crate) fn row_to_triple(row: &Row) -> rusqlite::Result<Triple> {
    let subject: String = row.get(0)?;
    let predicate: String = row.get(1)?;
    let object_opt: Option<String> = row.get(2)?;
    let object_value: Option<String> = row.get(3)?;
    let object_datatype: Option<String> = row.get(4)?;
    let object_language: Option<String> = row.get(5)?;
    let object_type: String = row.get(6)?;
    let object_number: Option<f64> = row.get(7)?;
    let object_integer: Option<i64> = row.get(8)?;
    let object_boolean: Option<i64> = row.get(9)?;
    let tx: i64 = row.get(10)?;
    let origin_id: i64 = row.get(11)?;
    let retracted: i64 = row.get(12)?;
    let created_at: i64 = row.get(13)?;

    let object = match object_type.as_str() {
        "iri" => Object::Iri(object_opt.ok_or(rusqlite::Error::InvalidQuery)?),
        "blank" => Object::Blank(object_opt.ok_or(rusqlite::Error::InvalidQuery)?),
        "literal" => {
            if let Some(int) = object_integer {
                Object::Integer(int)
            } else if let Some(num) = object_number {
                Object::Number(num)
            } else if object_datatype.as_deref() == Some("xsd:dateTime") {
                Object::DateTime(object_value.ok_or(rusqlite::Error::InvalidQuery)?)
            } else if object_datatype.as_deref() == Some("xsd:date") {
                Object::Literal {
                    value: object_value.ok_or(rusqlite::Error::InvalidQuery)?,
                    datatype: object_datatype,
                    language: object_language,
                }
            } else if let Some(bool_val) = object_boolean {
                Object::Boolean(bool_val != 0)
            } else {
                Object::Literal {
                    value: object_value.ok_or(rusqlite::Error::InvalidQuery)?,
                    datatype: object_datatype,
                    language: object_language,
                }
            }
        }
        _ => unreachable!("Invalid object_type in database"),
    };

    Ok(Triple {
        subject,
        predicate,
        object,
        tx,
        origin_id,
        retracted: retracted != 0,
        created_at,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eavto::store::assert_triples;
    use crate::eavto::test_helpers::{create_test_triples, setup_test_db};

    fn setup_test_data(conn: &mut Connection) -> i64 {
        let triples = create_test_triples();
        assert_triples(conn, &triples, "test").unwrap()
    }

    #[test]
    fn test_get_by_entity() {
        let mut conn = setup_test_db();
        setup_test_data(&mut conn);

        let result = get_by_entity(&conn, "foundation:TestClass").unwrap();
        assert_eq!(result.triples.len(), 2);
    }

    #[test]
    fn test_get_by_entity_nonexistent() {
        let mut conn = setup_test_db();
        setup_test_data(&mut conn);

        let result = get_by_entity(&conn, "foundation:NonExistent").unwrap();
        assert_eq!(result.triples.len(), 0);
    }

    #[test]
    fn test_get_by_predicate() {
        let mut conn = setup_test_db();
        setup_test_data(&mut conn);

        let result = get_by_predicate(&conn, "rdf:type").unwrap();
        assert_eq!(result.triples.len(), 1);
    }

    #[test]
    fn predicate_literal_query_matches_current_literal_values() {
        let mut conn = setup_test_db();
        assert_triples(
            &mut conn,
            &[
                Triple::new(
                    "test:message",
                    "test:key",
                    crate::eavto::Object::Literal {
                        value: "message-1|participant@lid|false".into(),
                        datatype: Some("xsd:string".into()),
                        language: None,
                    },
                ),
                Triple::new(
                    "test:other",
                    "test:key",
                    crate::eavto::Object::Literal {
                        value: "message-2|participant@lid|false".into(),
                        datatype: Some("xsd:string".into()),
                        language: None,
                    },
                ),
            ],
            "test",
        )
        .unwrap();

        let result =
            get_by_predicate_literal_value(&conn, "test:key", "message-1|participant@lid|false")
                .unwrap();
        assert_eq!(result.triples.len(), 1);
        assert_eq!(result.triples[0].subject, "test:message");
    }

    #[test]
    fn predicate_literal_batch_handles_empty_values_and_matches_multiple_values_once() {
        let mut conn = setup_test_db();
        assert_triples(
            &mut conn,
            &[
                Triple::new(
                    "test:message-a",
                    "test:key",
                    Object::Literal {
                        value: "value-a".into(),
                        datatype: Some("xsd:string".into()),
                        language: None,
                    },
                ),
                Triple::new(
                    "test:message-b",
                    "test:key",
                    Object::Literal {
                        value: "value-b".into(),
                        datatype: Some("xsd:string".into()),
                        language: None,
                    },
                ),
                Triple::new(
                    "test:message-c",
                    "test:otherKey",
                    Object::Literal {
                        value: "value-a".into(),
                        datatype: Some("xsd:string".into()),
                        language: None,
                    },
                ),
                Triple::new("test:iri-object", "test:key", Object::Iri("value-a".into())),
            ],
            "test",
        )
        .unwrap();

        assert!(get_by_predicate_literal_values(&conn, "test:key", &[])
            .unwrap()
            .triples
            .is_empty());

        let values = vec!["value-b".into(), "value-a".into(), "value-a".into()];
        let result = get_by_predicate_literal_values(&conn, "test:key", &values).unwrap();
        assert_eq!(result.triples.len(), 2);
        assert!(result
            .triples
            .iter()
            .any(|triple| triple.subject == "test:message-a"));
        assert!(result
            .triples
            .iter()
            .any(|triple| triple.subject == "test:message-b"));

        let single =
            get_by_predicate_literal_values(&conn, "test:key", &["value-a".to_string()]).unwrap();
        assert_eq!(single.triples.len(), 1);
        assert_eq!(single.triples[0].subject, "test:message-a");

        let no_matches =
            get_by_predicate_literal_values(&conn, "test:key", &["missing".to_string()]).unwrap();
        assert!(no_matches.triples.is_empty());
    }

    #[test]
    fn predicate_literal_batch_preserves_typed_literal_values_and_current_snapshot() {
        let mut conn = setup_test_db();
        assert_triples(
            &mut conn,
            &[
                Triple::new("test:integer", "test:typedKey", Object::Integer(42)),
                Triple::new(
                    "test:date",
                    "test:typedKey",
                    Object::DateTime("2026-11-27T12:00:00Z".into()),
                ),
                Triple::new(
                    "test:changed",
                    "test:typedKey",
                    Object::Literal {
                        value: "old".into(),
                        datatype: Some("xsd:string".into()),
                        language: None,
                    },
                ),
            ],
            "test",
        )
        .unwrap();
        assert_triples(
            &mut conn,
            &[Triple::new(
                "test:changed",
                "test:typedKey",
                Object::Literal {
                    value: "new".into(),
                    datatype: Some("xsd:string".into()),
                    language: None,
                },
            )],
            "test",
        )
        .unwrap();

        let values = vec![
            "42".to_string(),
            "2026-11-27T12:00:00+00:00".to_string(),
            "old".into(),
        ];
        let result = get_by_predicate_literal_values(&conn, "test:typedKey", &values).unwrap();
        assert_eq!(result.triples.len(), 2);
        assert!(result.triples.iter().any(|triple| {
            triple.subject == "test:integer" && matches!(triple.object, Object::Integer(42))
        }));
        assert!(result.triples.iter().any(|triple| {
            triple.subject == "test:date"
                && matches!(&triple.object, Object::DateTime(value) if value == "2026-11-27T12:00:00+00:00")
        }));
    }

    #[test]
    fn predicate_literal_batch_uses_the_existing_current_predicate_object_index() {
        let conn = setup_test_db();
        conn.execute_batch(
            "CREATE INDEX idx_cur_pos ON triples(predicate, object, object_value)
             WHERE is_current = 1 AND retracted = 0;",
        )
        .unwrap();
        conn.execute_batch(
            "INSERT INTO transactions (tx, origin, created_at) VALUES (1, 'test', 0);
             WITH RECURSIVE numbers(value) AS (
                 SELECT 1 UNION ALL SELECT value + 1 FROM numbers WHERE value < 1000
             )
             INSERT INTO triples (subject, predicate, object_value, object_type, tx, origin_id, created_at)
             SELECT 'test:subject-' || value, 'test:key',
                    'value-' || value, 'literal', 1, 1, 0
             FROM numbers;
             ANALYZE;",
        )
        .unwrap();
        let plan = conn
            .prepare(
                "EXPLAIN QUERY PLAN
                 SELECT subject FROM triples_current
                 WHERE predicate = ?1 AND object IS NULL AND object_type = 'literal'
                   AND object_value IN (?2, ?3)",
            )
            .unwrap()
            .query_map(["test:key", "value-999", "value-1000"], |row| {
                row.get::<_, String>(3)
            })
            .unwrap()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap()
            .join(" ");
        assert!(plan.contains("idx_cur_pos"), "query plan: {plan}");
        assert!(!plan.contains("SCAN triples"), "query plan: {plan}");
    }

    #[test]
    fn predicate_literal_batch_rejects_value_lists_over_the_bound() {
        let conn = setup_test_db();
        let values = vec![String::new(); MAX_PREDICATE_LITERAL_VALUES + 1];
        assert!(get_by_predicate_literal_values(&conn, "test:key", &values).is_err());
    }

    #[test]
    fn literal_value_counts_only_include_current_subject_states() {
        let mut conn = setup_test_db();
        assert_triples(
            &mut conn,
            &[
                Triple::new(
                    "test:message-a",
                    "test:mediaStatus",
                    crate::eavto::Object::Literal {
                        value: "retry_pending_http_403".into(),
                        datatype: Some("xsd:string".into()),
                        language: None,
                    },
                ),
                Triple::new(
                    "test:message-b",
                    "test:mediaStatus",
                    crate::eavto::Object::Literal {
                        value: "downloaded".into(),
                        datatype: Some("xsd:string".into()),
                        language: None,
                    },
                ),
            ],
            "test",
        )
        .unwrap();
        assert_triples(
            &mut conn,
            &[Triple::new(
                "test:message-a",
                "test:mediaStatus",
                crate::eavto::Object::Literal {
                    value: "unavailable_not_found".into(),
                    datatype: Some("xsd:string".into()),
                    language: None,
                },
            )],
            "test",
        )
        .unwrap();

        let counts = get_literal_value_counts_by_predicate(&conn, "test:mediaStatus").unwrap();
        assert_eq!(counts.get("retry_pending_http_403"), None);
        assert_eq!(counts.get("downloaded"), Some(&1));
        assert_eq!(counts.get("unavailable_not_found"), Some(&1));
    }

    #[test]
    fn integer_value_sum_uses_current_values() {
        let mut conn = setup_test_db();
        assert_triples(
            &mut conn,
            &[Triple::new(
                "test:message",
                "test:attempts",
                crate::eavto::Object::Literal {
                    value: "2".into(),
                    datatype: Some("xsd:integer".into()),
                    language: None,
                },
            )],
            "test",
        )
        .unwrap();
        assert_eq!(
            sum_integer_values_by_predicate(&conn, "test:attempts").unwrap(),
            2
        );
        assert_triples(
            &mut conn,
            &[Triple::new(
                "test:message",
                "test:attempts",
                crate::eavto::Object::Literal {
                    value: "3".into(),
                    datatype: Some("xsd:integer".into()),
                    language: None,
                },
            )],
            "test",
        )
        .unwrap();
        assert_eq!(
            sum_integer_values_by_predicate(&conn, "test:attempts").unwrap(),
            3
        );
    }

    #[test]
    fn test_get_by_entity_predicate() {
        let mut conn = setup_test_db();
        setup_test_data(&mut conn);

        let result = get_by_entity_predicate(&conn, "foundation:TestClass", "rdfs:label").unwrap();
        assert_eq!(result.triples.len(), 1);

        let triple = &result.triples[0];
        match &triple.object {
            Object::Literal { value, .. } => assert_eq!(value, "Test Class"),
            _ => panic!("Expected literal object"),
        }
    }

    #[test]
    fn test_get_at_time() {
        let mut conn = setup_test_db();
        let tx_id = setup_test_data(&mut conn);

        let result = get_at_time(&conn, "foundation:TestClass", tx_id).unwrap();
        assert_eq!(result.triples.len(), 2);
    }

    #[test]
    fn test_get_at_time_temporal_snapshot() {
        let mut conn = setup_test_db();
        let _tx1 = setup_test_data(&mut conn);

        let updated_triple = vec![Triple {
            subject: "foundation:TestClass".to_string(),
            predicate: "rdfs:label".to_string(),
            object: Object::Literal {
                value: "Updated Label".to_string(),
                datatype: Some("xsd:string".to_string()),
                language: None,
            },
            tx: 0,
            created_at: 2000,
            origin_id: 1,
            retracted: false,
        }];
        let tx2 = assert_triples(&mut conn, &updated_triple, "test").unwrap();

        let result = get_at_time(&conn, "foundation:TestClass", tx2).unwrap();

        assert_eq!(result.triples.len(), 2);

        let label_triple = result
            .triples
            .iter()
            .find(|t| t.predicate == "rdfs:label")
            .expect("Should have label");

        match &label_triple.object {
            Object::Literal { value, .. } => assert_eq!(value, "Updated Label"),
            _ => panic!("Expected literal"),
        }
    }

    #[test]
    fn test_get_by_origin() {
        let mut conn = setup_test_db();
        setup_test_data(&mut conn);

        let result = get_by_origin(&conn, 1).unwrap();
        assert!(result.triples.len() > 0);
    }

    #[test]
    fn test_get_history() {
        let mut conn = setup_test_db();
        let tx1 = setup_test_data(&mut conn);

        let new_triple = vec![Triple {
            subject: "foundation:TestClass".to_string(),
            predicate: "rdfs:comment".to_string(),
            object: Object::Literal {
                value: "A comment".to_string(),
                datatype: Some("xsd:string".to_string()),
                language: None,
            },
            tx: 0,
            created_at: 2000,
            origin_id: 1,
            retracted: false,
        }];
        let tx2 = assert_triples(&mut conn, &new_triple, "test").unwrap();

        let history = get_history(&conn, "foundation:TestClass").unwrap();

        assert_eq!(history.len(), 2);
        assert_eq!(history[0].0, tx1);
        assert_eq!(history[1].0, tx2);
        assert_eq!(history[0].1.len(), 2);
        assert_eq!(history[1].1.len(), 1);
    }

    #[test]
    fn test_row_to_triple_with_iri() {
        let mut conn = setup_test_db();
        setup_test_data(&mut conn);

        let result = get_by_entity(&conn, "foundation:TestClass").unwrap();
        let iri_triple = result
            .triples
            .iter()
            .find(|t| t.predicate == "rdf:type")
            .expect("Should have rdf:type");

        match &iri_triple.object {
            Object::Iri(iri) => assert_eq!(iri, "owl:Class"),
            _ => panic!("Expected IRI object"),
        }
    }

    #[test]
    fn test_row_to_triple_with_integer() {
        let mut conn = setup_test_db();
        setup_test_data(&mut conn);

        let result = get_by_entity(&conn, "foundation:TestProperty").unwrap();
        let int_triple = result
            .triples
            .iter()
            .find(|t| t.predicate == "foundation:someValue")
            .expect("Should have foundation:someValue");

        match &int_triple.object {
            Object::Integer(i) => assert_eq!(*i, 42),
            _ => panic!("Expected Integer object"),
        }
    }

    #[test]
    fn test_find_by_class_iris_and_properties_returns_subclass_instances() {
        let mut conn = setup_test_db();

        assert_triples(
            &mut conn,
            &[Triple {
                subject: "foundation:Animal".to_string(),
                predicate: "rdf:type".to_string(),
                object: Object::Iri("owl:Class".to_string()),
                tx: 0,
                created_at: 0,
                origin_id: 1,
                retracted: false,
            }],
            "test",
        )
        .unwrap();

        assert_triples(
            &mut conn,
            &[
                Triple {
                    subject: "foundation:Dog".to_string(),
                    predicate: "rdf:type".to_string(),
                    object: Object::Iri("owl:Class".to_string()),
                    tx: 0,
                    created_at: 0,
                    origin_id: 1,
                    retracted: false,
                },
                Triple {
                    subject: "foundation:Dog".to_string(),
                    predicate: "rdfs:subClassOf".to_string(),
                    object: Object::Iri("foundation:Animal".to_string()),
                    tx: 0,
                    created_at: 0,
                    origin_id: 1,
                    retracted: false,
                },
            ],
            "test",
        )
        .unwrap();

        assert_triples(
            &mut conn,
            &[
                Triple {
                    subject: "foundation:Rex".to_string(),
                    predicate: "rdf:type".to_string(),
                    object: Object::Iri("foundation:Dog".to_string()),
                    tx: 0,
                    created_at: 0,
                    origin_id: 1,
                    retracted: false,
                },
                Triple {
                    subject: "foundation:Rex".to_string(),
                    predicate: "foundation:name".to_string(),
                    object: Object::Literal {
                        value: "Rex".to_string(),
                        datatype: Some("xsd:string".to_string()),
                        language: None,
                    },
                    tx: 0,
                    created_at: 0,
                    origin_id: 1,
                    retracted: false,
                },
            ],
            "test",
        )
        .unwrap();

        let (results, total) = find_by_class_iris_and_properties_with_options(
            &conn,
            &["foundation:Animal", "foundation:Dog"],
            &[PropertyFilter::Compare("foundation:name", "Rex", "=")],
            false,
            100,
            0,
            None,
        )
        .unwrap();

        assert_eq!(total, 1);
        assert!(results.contains(&"foundation:Rex".to_string()));
    }

    #[test]
    fn test_find_by_class_iris_single_class_filters_by_property() {
        let mut conn = setup_test_db();
        setup_test_data(&mut conn);

        let (results, total) = find_by_class_iris_and_properties_with_options(
            &conn,
            &["owl:Class"],
            &[PropertyFilter::Compare("rdfs:label", "Test Class", "=")],
            false,
            100,
            0,
            None,
        )
        .unwrap();

        assert_eq!(total, 1);
        assert!(results.contains(&"foundation:TestClass".to_string()));
    }

    #[test]
    fn test_find_by_properties_without_class_constraint() {
        let mut conn = setup_test_db();

        assert_triples(
            &mut conn,
            &[
                Triple {
                    subject: "foundation:PersonA".to_string(),
                    predicate: "rdf:type".to_string(),
                    object: Object::Iri("foundation:Person".to_string()),
                    tx: 0,
                    created_at: 0,
                    origin_id: 1,
                    retracted: false,
                },
                Triple {
                    subject: "foundation:PersonA".to_string(),
                    predicate: "foundation:status".to_string(),
                    object: Object::Literal {
                        value: "active".to_string(),
                        datatype: Some("xsd:string".to_string()),
                        language: None,
                    },
                    tx: 0,
                    created_at: 0,
                    origin_id: 1,
                    retracted: false,
                },
                Triple {
                    subject: "foundation:CompanyX".to_string(),
                    predicate: "rdf:type".to_string(),
                    object: Object::Iri("foundation:Company".to_string()),
                    tx: 0,
                    created_at: 0,
                    origin_id: 1,
                    retracted: false,
                },
                Triple {
                    subject: "foundation:CompanyX".to_string(),
                    predicate: "foundation:status".to_string(),
                    object: Object::Literal {
                        value: "active".to_string(),
                        datatype: Some("xsd:string".to_string()),
                        language: None,
                    },
                    tx: 0,
                    created_at: 0,
                    origin_id: 1,
                    retracted: false,
                },
                Triple {
                    subject: "foundation:PersonB".to_string(),
                    predicate: "rdf:type".to_string(),
                    object: Object::Iri("foundation:Person".to_string()),
                    tx: 0,
                    created_at: 0,
                    origin_id: 1,
                    retracted: false,
                },
                Triple {
                    subject: "foundation:PersonB".to_string(),
                    predicate: "foundation:status".to_string(),
                    object: Object::Literal {
                        value: "inactive".to_string(),
                        datatype: Some("xsd:string".to_string()),
                        language: None,
                    },
                    tx: 0,
                    created_at: 0,
                    origin_id: 1,
                    retracted: false,
                },
            ],
            "test",
        )
        .unwrap();

        let (results, total) = find_by_properties_with_options(
            &conn,
            &[PropertyFilter::Compare("foundation:status", "active", "=")],
            false,
            100,
            0,
        )
        .unwrap();

        assert_eq!(
            total, 2,
            "should find both active entities regardless of class"
        );
        assert!(results.contains(&"foundation:PersonA".to_string()));
        assert!(results.contains(&"foundation:CompanyX".to_string()));
        assert!(!results.contains(&"foundation:PersonB".to_string()));
    }
}

#[cfg(test)]
mod page_as_of_tests {
    use super::*;
    use crate::eavto::test_helpers::setup_test_db;

    // Helpers that bypass assert_triples so we control exact tx values.

    fn insert_tx(conn: &Connection) -> i64 {
        conn.execute(
            "INSERT INTO transactions (origin, created_at) VALUES ('test', 0)",
            [],
        )
        .unwrap();
        conn.last_insert_rowid()
    }

    fn insert_iri(conn: &Connection, subject: &str, predicate: &str, object: &str, tx: i64) {
        conn.execute(
            "INSERT INTO triples \
             (subject, predicate, object, object_type, tx, origin_id, retracted, created_at, is_current) \
             VALUES (?1, ?2, ?3, 'iri', ?4, 1, 0, 0, 1)",
            rusqlite::params![subject, predicate, object, tx],
        )
        .unwrap();
    }

    fn insert_literal(conn: &Connection, subject: &str, predicate: &str, value: &str, tx: i64) {
        conn.execute(
            "INSERT INTO triples \
             (subject, predicate, object_value, object_type, tx, origin_id, retracted, created_at, is_current) \
             VALUES (?1, ?2, ?3, 'literal', ?4, 1, 0, 0, 1)",
            rusqlite::params![subject, predicate, value, tx],
        )
        .unwrap();
    }

    fn retract(conn: &Connection, subject: &str, predicate: &str, object: &str, tx: i64) {
        conn.execute(
            "INSERT INTO triples \
             (subject, predicate, object, object_type, tx, origin_id, retracted, created_at, is_current) \
             VALUES (?1, ?2, ?3, 'iri', ?4, 1, 1, 0, 0)",
            rusqlite::params![subject, predicate, object, tx],
        )
        .unwrap();
    }

    // AC1 — Snapshot estável sob escrita posterior
    #[test]
    fn snapshot_stable_under_later_writes() {
        let conn = setup_test_db();

        let t1 = insert_tx(&conn);
        // Initial membership: A, B, C
        insert_iri(&conn, "ex:A", "ex:member", "ex:Set", t1);
        insert_iri(&conn, "ex:B", "ex:member", "ex:Set", t1);
        insert_iri(&conn, "ex:C", "ex:member", "ex:Set", t1);
        // Order keys at T1 — all share the same tx (t1), tie-broken by subject ASC
        insert_literal(&conn, "ex:A", "ex:rank", "10", t1);
        insert_literal(&conn, "ex:B", "ex:rank", "20", t1);
        insert_literal(&conn, "ex:C", "ex:rank", "30", t1);

        let snapshot_tx = t1;

        // Later writes — must not affect the snapshot result
        let t2 = insert_tx(&conn);
        // (a) new member after snapshot
        insert_iri(&conn, "ex:D", "ex:member", "ex:Set", t2);
        // (b) update ordering key of existing member after snapshot (order_tx becomes t2)
        insert_literal(&conn, "ex:A", "ex:rank", "99", t2);
        // (c) retract a member after snapshot
        retract(&conn, "ex:C", "ex:member", "ex:Set", t2);

        let page = page_as_of(
            &conn,
            "ex:member",
            "ex:Set",
            snapshot_tx,
            "ex:rank",
            100,
            None,
            None,
        )
        .unwrap();
        let subjects: Vec<&str> = page.iter().map(|r| r.subject.as_str()).collect();

        // Snapshot must return exactly A, B, C (D absent, C present, A uses rank tx=t1 not t2)
        assert_eq!(subjects.len(), 3, "snapshot must have exactly 3 members");
        assert!(subjects.contains(&"ex:A"), "ex:A must be present");
        assert!(subjects.contains(&"ex:B"), "ex:B must be present");
        assert!(subjects.contains(&"ex:C"), "ex:C must be present");
        assert!(
            !subjects.contains(&"ex:D"),
            "ex:D added after snapshot must be absent"
        );

        // All three order keys were written at t1 → same order_tx; tie-break by subject ASC
        assert!(
            page.iter().all(|r| r.order_tx == Some(t1)),
            "all order_tx must be t1 as-of snapshot"
        );
        assert_eq!(page[0].subject, "ex:A");
        assert_eq!(page[1].subject, "ex:B");
        assert_eq!(page[2].subject, "ex:C");
    }

    // AC2 — Retração as-of: presente antes, ausente depois
    #[test]
    fn retraction_as_of_present_before_retracted_after() {
        let conn = setup_test_db();

        let t1 = insert_tx(&conn);
        insert_iri(&conn, "ex:M", "ex:member", "ex:Set", t1);
        insert_literal(&conn, "ex:M", "ex:rank", "5", t1);

        let t_retract = insert_tx(&conn);
        retract(&conn, "ex:M", "ex:member", "ex:Set", t_retract);

        // snapshot < retraction tx → member present
        let before =
            page_as_of(&conn, "ex:member", "ex:Set", t1, "ex:rank", 100, None, None).unwrap();
        assert_eq!(before.len(), 1, "member must be present before retraction");
        assert_eq!(before[0].subject, "ex:M");

        // snapshot >= retraction tx → member absent
        let after = page_as_of(
            &conn,
            "ex:member",
            "ex:Set",
            t_retract,
            "ex:rank",
            100,
            None,
            None,
        )
        .unwrap();
        assert_eq!(
            after.len(),
            0,
            "member must be absent at or after retraction tx"
        );
    }

    // AC3 — Chave de ordenação as-of vs atual: order_tx deve ser o tx da assertiva vencedora ≤ snapshot
    #[test]
    fn order_key_uses_as_of_tx_not_current() {
        let conn = setup_test_db();

        let t1 = insert_tx(&conn);
        insert_iri(&conn, "ex:X", "ex:member", "ex:Set", t1);
        insert_literal(&conn, "ex:X", "ex:rank", "alpha", t1);

        let snapshot_tx = t1;

        let t2 = insert_tx(&conn);
        insert_literal(&conn, "ex:X", "ex:rank", "zeta", t2); // updated after snapshot

        let page = page_as_of(
            &conn,
            "ex:member",
            "ex:Set",
            snapshot_tx,
            "ex:rank",
            100,
            None,
            None,
        )
        .unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(
            page[0].order_tx,
            Some(t1),
            "order_tx must reflect the t1 assertion, not the post-snapshot t2 update"
        );
    }

    // AC4 — Subjects sem chave de ordenação ficam por último, desempate por subject ASC
    #[test]
    fn missing_order_key_sorts_last_deterministic() {
        let conn = setup_test_db();

        let t1 = insert_tx(&conn);
        insert_iri(&conn, "ex:HasKey", "ex:member", "ex:Set", t1);
        insert_iri(&conn, "ex:NoKey1", "ex:member", "ex:Set", t1);
        insert_iri(&conn, "ex:NoKey2", "ex:member", "ex:Set", t1);
        insert_literal(&conn, "ex:HasKey", "ex:rank", "beta", t1);

        let page =
            page_as_of(&conn, "ex:member", "ex:Set", t1, "ex:rank", 100, None, None).unwrap();
        assert_eq!(page.len(), 3);
        assert_eq!(
            page[0].subject, "ex:HasKey",
            "keyed subject must come first"
        );
        assert_eq!(
            page[0].order_tx,
            Some(t1),
            "keyed subject must have order_tx"
        );
        // No-key subjects last, ordered by subject ASC
        assert!(page[1].order_tx.is_none());
        assert!(page[2].order_tx.is_none());
        assert!(
            page[1].subject < page[2].subject,
            "tie-break must be subject ASC"
        );
    }

    // AC5 — Duplo filtro de membership: sujeito deve satisfazer AMBOS os pares as-of
    #[test]
    fn extra_membership_filter_requires_both_predicates() {
        let conn = setup_test_db();

        let t1 = insert_tx(&conn);
        // ex:Both satisfies primary (ex:type = ex:Conv) AND secondary (ex:participant = ex:User)
        insert_iri(&conn, "ex:Both", "ex:type", "ex:Conv", t1);
        insert_iri(&conn, "ex:Both", "ex:participant", "ex:User", t1);
        insert_literal(&conn, "ex:Both", "ex:rank", "10", t1);

        // ex:OnlyType satisfies primary but NOT secondary
        insert_iri(&conn, "ex:OnlyType", "ex:type", "ex:Conv", t1);
        insert_literal(&conn, "ex:OnlyType", "ex:rank", "20", t1);

        // ex:OnlyPart satisfies secondary but NOT primary
        insert_iri(&conn, "ex:OnlyPart", "ex:participant", "ex:User", t1);
        insert_literal(&conn, "ex:OnlyPart", "ex:rank", "30", t1);

        let snapshot_tx = t1;

        // Verify: with extra filter, only ex:Both appears
        let page = page_as_of(
            &conn,
            "ex:type",
            "ex:Conv",
            snapshot_tx,
            "ex:rank",
            100,
            None,
            Some(("ex:participant", "ex:User")),
        )
        .unwrap();

        assert_eq!(
            page.len(),
            1,
            "only the subject satisfying both predicates must appear"
        );
        assert_eq!(page[0].subject, "ex:Both");

        // Verify without extra filter: both ex:Both and ex:OnlyType appear
        let page_no_extra = page_as_of(
            &conn,
            "ex:type",
            "ex:Conv",
            snapshot_tx,
            "ex:rank",
            100,
            None,
            None,
        )
        .unwrap();
        assert_eq!(
            page_no_extra.len(),
            2,
            "without extra filter both type members appear"
        );

        // Verify as-of semantics of the secondary filter:
        // retract ex:Both's participant at t2 — at snapshot t1 it was present, at t2 it is absent.
        let t2 = insert_tx(&conn);
        retract(&conn, "ex:Both", "ex:participant", "ex:User", t2);

        let page_after_retract = page_as_of(
            &conn,
            "ex:type",
            "ex:Conv",
            t2,
            "ex:rank",
            100,
            None,
            Some(("ex:participant", "ex:User")),
        )
        .unwrap();
        assert_eq!(
            page_after_retract.len(),
            0,
            "after secondary membership retraction the subject must not appear"
        );

        // but at snapshot_tx (t1) it is still present
        let page_at_snapshot = page_as_of(
            &conn,
            "ex:type",
            "ex:Conv",
            snapshot_tx,
            "ex:rank",
            100,
            None,
            Some(("ex:participant", "ex:User")),
        )
        .unwrap();
        assert_eq!(
            page_at_snapshot.len(),
            1,
            "at the earlier snapshot the secondary membership was active"
        );
    }

    // AC6 — Paginação keyset estável: sem duplicata, sem buraco (subjects com order_tx distintos)
    #[test]
    fn keyset_pagination_no_duplicate_no_gap() {
        let conn = setup_test_db();

        // Insert 5 subjects each with a distinct tx for their order key so that
        // keyset cursoring on order_tx is unambiguous.
        let mut tkeys: Vec<(String, i64)> = Vec::new();
        for i in 0..5u8 {
            let s = format!("ex:S{}", i);
            let tm = insert_tx(&conn);
            insert_iri(&conn, &s, "ex:member", "ex:Set", tm);
            let tk = insert_tx(&conn);
            insert_literal(&conn, &s, "ex:rank", &i.to_string(), tk);
            tkeys.push((s, tk));
        }
        let snapshot_tx = tkeys.last().unwrap().1;

        // Page 0: first 2 rows
        let page0 = page_as_of(
            &conn,
            "ex:member",
            "ex:Set",
            snapshot_tx,
            "ex:rank",
            2,
            None,
            None,
        )
        .unwrap();
        assert_eq!(page0.len(), 2);
        let last0 = page0.last().unwrap();
        let cursor0: (Option<i64>, &str) = (last0.order_tx, &last0.subject);

        // Page 1: next 2 rows using composite keyset cursor
        let page1 = page_as_of(
            &conn,
            "ex:member",
            "ex:Set",
            snapshot_tx,
            "ex:rank",
            2,
            Some(cursor0),
            None,
        )
        .unwrap();
        assert_eq!(page1.len(), 2);
        let last1 = page1.last().unwrap();
        let cursor1: (Option<i64>, &str) = (last1.order_tx, &last1.subject);

        // Page 2: last row
        let page2 = page_as_of(
            &conn,
            "ex:member",
            "ex:Set",
            snapshot_tx,
            "ex:rank",
            2,
            Some(cursor1),
            None,
        )
        .unwrap();
        assert_eq!(page2.len(), 1);

        let combined: Vec<String> = page0
            .iter()
            .chain(page1.iter())
            .chain(page2.iter())
            .map(|r| r.subject.clone())
            .collect();
        assert_eq!(combined.len(), 5, "all 5 subjects across 3 pages");

        let mut unique = combined.clone();
        unique.sort();
        unique.dedup();
        assert_eq!(unique.len(), 5, "no duplicates across pages");

        // Verify strict descending order by order_tx across all pages
        let all_txs: Vec<i64> = page0
            .iter()
            .chain(page1.iter())
            .chain(page2.iter())
            .map(|r| r.order_tx.unwrap())
            .collect();
        for w in all_txs.windows(2) {
            assert!(
                w[0] > w[1],
                "order_tx must be strictly descending across pages"
            );
        }
    }

    // AC7 — Snapshot congela membership: item inserido após snapshot_tx não aparece na continuação
    #[test]
    fn keyset_snapshot_stable_new_item_excluded() {
        let conn = setup_test_db();

        // Insert 4 subjects before snapshot
        let mut last_tk = 0i64;
        for i in 0..4u8 {
            let s = format!("ex:P{}", i);
            let tm = insert_tx(&conn);
            insert_iri(&conn, &s, "ex:member", "ex:Set", tm);
            let tk = insert_tx(&conn);
            insert_literal(&conn, &s, "ex:rank", &i.to_string(), tk);
            last_tk = tk;
        }
        let snapshot_tx = last_tk;

        // Fetch first page (2 rows)
        let page0 = page_as_of(
            &conn,
            "ex:member",
            "ex:Set",
            snapshot_tx,
            "ex:rank",
            2,
            None,
            None,
        )
        .unwrap();
        assert_eq!(page0.len(), 2);
        let last = page0.last().unwrap();
        let cursor = (last.order_tx, last.subject.as_str());

        // Insert a new subject AFTER snapshot with a very high tx → must NOT appear in continuation
        let t_new = insert_tx(&conn);
        insert_iri(&conn, "ex:NEW", "ex:member", "ex:Set", t_new);
        insert_literal(&conn, "ex:NEW", "ex:rank", "999", t_new);

        // Fetch second page with the same snapshot_tx
        let page1 = page_as_of(
            &conn,
            "ex:member",
            "ex:Set",
            snapshot_tx,
            "ex:rank",
            2,
            Some(cursor),
            None,
        )
        .unwrap();

        let all_subjects: Vec<&str> = page0
            .iter()
            .chain(page1.iter())
            .map(|r| r.subject.as_str())
            .collect();
        assert!(
            !all_subjects.contains(&"ex:NEW"),
            "post-snapshot subject must not appear in any page"
        );
        assert_eq!(all_subjects.len(), 4, "exactly the 4 pre-snapshot subjects");

        let mut unique = all_subjects.clone();
        unique.sort();
        unique.dedup();
        assert_eq!(unique.len(), 4, "no duplicates");
    }

    // AC-NULL-1 — Paginação da cauda NULL sem duplicata e sem buraco em >=3 páginas
    #[test]
    fn null_tail_pagination_no_duplicate_no_gap() {
        let conn = setup_test_db();

        // 2 keyed subjects + 4 unkeyed subjects; limit=2 forces >=3 pages.
        let t1 = insert_tx(&conn);
        insert_iri(&conn, "ex:Keyed1", "ex:member", "ex:Set", t1);
        let tk1 = insert_tx(&conn);
        insert_literal(&conn, "ex:Keyed1", "ex:rank", "alpha", tk1);

        let t2 = insert_tx(&conn);
        insert_iri(&conn, "ex:Keyed2", "ex:member", "ex:Set", t2);
        let tk2 = insert_tx(&conn);
        insert_literal(&conn, "ex:Keyed2", "ex:rank", "beta", tk2);

        let t3 = insert_tx(&conn);
        insert_iri(&conn, "ex:Null1", "ex:member", "ex:Set", t3);
        insert_iri(&conn, "ex:Null2", "ex:member", "ex:Set", t3);
        insert_iri(&conn, "ex:Null3", "ex:member", "ex:Set", t3);
        insert_iri(&conn, "ex:Null4", "ex:member", "ex:Set", t3);

        let snapshot_tx = t3;

        // Collect all pages with limit=2; stop when has_more = (returned rows == limit).
        let mut all_subjects: Vec<String> = Vec::new();
        let mut cursor: Option<(Option<i64>, String)> = None;
        loop {
            let after = cursor.as_ref().map(|(tx, s)| (*tx, s.as_str()));
            let page = page_as_of(
                &conn,
                "ex:member",
                "ex:Set",
                snapshot_tx,
                "ex:rank",
                2,
                after,
                None,
            )
            .unwrap();
            let fetched = page.len();
            for r in &page {
                all_subjects.push(r.subject.clone());
            }
            if fetched < 2 {
                break;
            }
            let last = page.last().unwrap();
            cursor = Some((last.order_tx, last.subject.clone()));
        }

        assert_eq!(all_subjects.len(), 6, "all 6 subjects must be visited");

        let mut unique = all_subjects.clone();
        unique.sort();
        unique.dedup();
        assert_eq!(unique.len(), 6, "no duplicates");

        // The two keyed subjects must come before the four unkeyed ones.
        let keyed_positions: Vec<usize> = all_subjects
            .iter()
            .enumerate()
            .filter(|(_, s)| s.starts_with("ex:Keyed"))
            .map(|(i, _)| i)
            .collect();
        let null_positions: Vec<usize> = all_subjects
            .iter()
            .enumerate()
            .filter(|(_, s)| s.starts_with("ex:Null"))
            .map(|(i, _)| i)
            .collect();
        assert!(
            keyed_positions
                .iter()
                .all(|k| null_positions.iter().all(|n| k < n)),
            "keyed subjects must appear before all null-keyed subjects"
        );
    }

    // AC-TIE-1 — Fronteira de página no meio de um grupo com mesmo order_tx: sem gap, sem duplicata
    #[test]
    fn same_order_tx_no_gap_no_duplicate() {
        let conn = setup_test_db();

        // Write membership for all 5 subjects.
        let t_mem = insert_tx(&conn);
        for name in &["ex:A", "ex:B", "ex:C", "ex:D", "ex:E"] {
            insert_iri(&conn, name, "ex:member", "ex:Set", t_mem);
        }

        // Write order key for all 5 in the SAME transaction → same order_tx.
        let t_key = insert_tx(&conn);
        for name in &["ex:A", "ex:B", "ex:C", "ex:D", "ex:E"] {
            insert_literal(&conn, name, "ex:rank", "shared", t_key);
        }

        let snapshot_tx = t_key;

        // With limit=2 the first page cuts in the middle of the tied group.
        let page0 = page_as_of(
            &conn,
            "ex:member",
            "ex:Set",
            snapshot_tx,
            "ex:rank",
            2,
            None,
            None,
        )
        .unwrap();
        assert_eq!(page0.len(), 2, "first page must have 2 rows");

        let last0 = page0.last().unwrap();
        let cursor0 = (last0.order_tx, last0.subject.as_str());

        let page1 = page_as_of(
            &conn,
            "ex:member",
            "ex:Set",
            snapshot_tx,
            "ex:rank",
            2,
            Some(cursor0),
            None,
        )
        .unwrap();
        assert_eq!(
            page1.len(),
            2,
            "second page must have 2 rows (no gap in tied group)"
        );

        let last1 = page1.last().unwrap();
        let cursor1 = (last1.order_tx, last1.subject.as_str());

        let page2 = page_as_of(
            &conn,
            "ex:member",
            "ex:Set",
            snapshot_tx,
            "ex:rank",
            2,
            Some(cursor1),
            None,
        )
        .unwrap();
        assert_eq!(page2.len(), 1, "third page must have 1 remaining row");

        let combined: Vec<String> = page0
            .iter()
            .chain(page1.iter())
            .chain(page2.iter())
            .map(|r| r.subject.clone())
            .collect();
        assert_eq!(combined.len(), 5, "all 5 tied subjects across 3 pages");

        let mut unique = combined.clone();
        unique.sort();
        unique.dedup();
        assert_eq!(unique.len(), 5, "no duplicates in tied group pagination");

        // All rows share the same order_tx.
        let all_txs: Vec<Option<i64>> = page0
            .iter()
            .chain(page1.iter())
            .chain(page2.iter())
            .map(|r| r.order_tx)
            .collect();
        assert!(
            all_txs.iter().all(|tx| *tx == Some(t_key)),
            "all rows must share the same order_tx"
        );

        // Within the tied group the order must be subject ASC across pages.
        let subjects_in_order: Vec<String> = page0
            .iter()
            .chain(page1.iter())
            .chain(page2.iter())
            .map(|r| r.subject.clone())
            .collect();
        for w in subjects_in_order.windows(2) {
            assert!(
                w[0] < w[1],
                "tied subjects must be ordered by subject ASC across pages"
            );
        }
    }
}

#[cfg(test)]
mod backlinks_grouped_tests {
    use super::*;
    use crate::eavto::test_helpers::setup_test_db;

    fn insert_tx(conn: &Connection) -> i64 {
        conn.execute(
            "INSERT INTO transactions (origin, created_at) VALUES ('test', 0)",
            [],
        )
        .unwrap();
        conn.last_insert_rowid()
    }

    fn insert_backlink(conn: &Connection, subject: &str, predicate: &str, object: &str, tx: i64) {
        conn.execute(
            "INSERT INTO triples \
             (subject, predicate, object, object_type, tx, origin_id, retracted, created_at, is_current) \
             VALUES (?1, ?2, ?3, 'iri', ?4, 1, 0, 0, 1)",
            rusqlite::params![subject, predicate, object, tx],
        )
        .unwrap();
    }

    fn insert_rdf_type(conn: &Connection, subject: &str, class: &str, tx: i64) {
        conn.execute(
            "INSERT INTO triples \
             (subject, predicate, object, object_type, tx, origin_id, retracted, created_at, is_current) \
             VALUES (?1, 'rdf:type', ?2, 'iri', ?3, 1, 0, 0, 1)",
            rusqlite::params![subject, class, tx],
        )
        .unwrap();
    }

    /// Builds a scenario with 17 backlinks (predicate=ex:ref, object=ex:Target, source_class=ex:Cls).
    /// Items at rank 14 and 15 (0-indexed) in last_tx DESC, subject ASC order share the SAME last_tx
    /// as items at rank 15 and 16, forcing a tie across the page-1 boundary (rn<=15).
    /// Specifically:
    ///   subject ex:S17 → written at the LOWEST tx, falls last (rank 16).
    ///   subjects ex:S13, ex:S14, ex:S15, ex:S16 → all written at the SAME tx (tie_tx),
    ///     which is higher than t_low but lower than the 12 distinct txs,
    ///     filling ranks 12-15 in subject ASC order — so ex:S13 and ex:S14 fall inside page-1,
    ///     and ex:S15 and ex:S16 fall on page-2.
    ///   subjects ex:S01..ex:S12 → each written at a unique tx (high → low), filling ranks 0-11.
    fn setup_boundary_tie(conn: &Connection) -> (i64, Vec<String>) {
        let t_class = insert_tx(conn);

        // Register class for all subjects.
        for i in 1..=17 {
            let s = format!("ex:S{:02}", i);
            insert_rdf_type(conn, &s, "ex:Cls", t_class);
        }

        // S17 gets the lowest backlink tx so it sorts last (rank 16).
        let t_low = insert_tx(conn);
        insert_backlink(conn, "ex:S17", "ex:ref", "ex:Target", t_low);

        // Tie group: S13..S16 all share the same tx (tie_tx), lower than the 12 distinct txs.
        let tie_tx = insert_tx(conn);
        for i in 13..=16 {
            let s = format!("ex:S{:02}", i);
            insert_backlink(conn, &s, "ex:ref", "ex:Target", tie_tx);
        }

        // Subjects with distinct last_tx, ranked 0-11 (highest tx first).
        // Inserted after tie_tx so their rowids (and thus txs) are larger.
        let mut txs: Vec<i64> = Vec::new();
        for _ in 0..12 {
            txs.push(insert_tx(conn));
        }
        // Write in descending order so S01 has the highest tx.
        for (i, &tx) in txs.iter().rev().enumerate() {
            let s = format!("ex:S{:02}", i + 1);
            insert_backlink(conn, &s, "ex:ref", "ex:Target", tx);
        }

        // Expected full order (last_tx DESC, subject ASC):
        // ranks 0-11: ex:S01..ex:S12 (distinct tx, descending)
        // ranks 12-15: ex:S13, ex:S14, ex:S15, ex:S16 (same tie_tx, subject ASC)
        // rank 16: ex:S17
        let expected_order: Vec<String> = (1..=12)
            .map(|i| format!("ex:S{:02}", i))
            .chain([13, 14, 15, 16].iter().map(|i| format!("ex:S{:02}", i)))
            .chain(std::iter::once("ex:S17".to_string()))
            .collect();

        (tie_tx, expected_order)
    }

    /// Assert A: page-1 (rn<=15) is exactly the first 15 subjects in last_tx DESC, subject ASC.
    #[test]
    fn assert_a_page1_deterministic_order() {
        let conn = setup_test_db();
        let (_, expected_order) = setup_boundary_tie(&conn);

        let rows = get_backlinks_grouped_limited(&conn, "ex:Target", 15).unwrap();
        let page1_subjects: Vec<String> = rows.iter().map(|r| r.subject.clone()).collect();

        assert_eq!(
            page1_subjects.len(),
            15,
            "page-1 must contain exactly 15 items"
        );
        assert_eq!(
            page1_subjects,
            expected_order[..15].to_vec(),
            "page-1 must be the first 15 subjects in last_tx DESC, subject ASC"
        );
    }

    #[test]
    fn dense_backlink_history_keeps_current_groups_only() {
        let conn = setup_test_db();
        conn.execute_batch(
            "CREATE INDEX idx_cur_pos ON triples(predicate, object, object_value)
                WHERE is_current=1 AND retracted=0;
             CREATE INDEX idx_cur_spo ON triples(subject, predicate)
                WHERE is_current=1 AND retracted=0;",
        )
        .unwrap();
        let (_, expected_order) = setup_boundary_tie(&conn);
        let tx = insert_tx(&conn);
        conn.execute(
            "WITH RECURSIVE history(id) AS (
                VALUES (1) UNION ALL SELECT id + 1 FROM history WHERE id < 3000
             )
             INSERT INTO triples(subject, predicate, object, object_type, tx, origin_id, retracted, created_at, is_current)
             SELECT 'ex:stale' || id, 'ex:ref', 'ex:Target', 'iri', ?1, 1, 0, 0, 0 FROM history",
            [tx],
        ).unwrap();

        let rows = get_backlinks_grouped_limited(&conn, "ex:Target", 15).unwrap();
        assert_eq!(
            rows.iter().map(|row| &row.subject).collect::<Vec<_>>(),
            expected_order[..15].iter().collect::<Vec<_>>()
        );
        assert!(rows
            .iter()
            .all(|row| row.group_total == 17 && row.source_class.as_deref() == Some("ex:Cls")));
    }

    /// Assert B: union of page-1 and page-2 is contiguous — no gap, no duplicate.
    /// Derives the cursor exactly as group_cursor does in commands/entity/individual.rs.
    #[test]
    fn assert_b_page1_plus_page2_contiguous() {
        let conn = setup_test_db();
        let (_, expected_order) = setup_boundary_tie(&conn);

        let rows = get_backlinks_grouped_limited(&conn, "ex:Target", 15).unwrap();
        assert_eq!(rows.len(), 15);

        // Derive cursor: min last_tx among the 15 included, and max subject among those sharing
        // that min last_tx — exactly as group_cursor does.
        let mut min_tx = i64::MAX;
        let mut max_subject_at_min = String::new();
        for r in &rows {
            if r.last_tx < min_tx {
                min_tx = r.last_tx;
                max_subject_at_min = r.subject.clone();
            } else if r.last_tx == min_tx && r.subject > max_subject_at_min {
                max_subject_at_min = r.subject.clone();
            }
        }

        // snapshot_tx is the max tx in the DB at read time.
        let snapshot_tx: i64 = conn
            .query_row("SELECT MAX(tx) FROM transactions", [], |row| row.get(0))
            .unwrap();

        let page2 = get_backlinks_page(
            &conn,
            "ex:Target",
            "ex:ref",
            Some("ex:Cls"),
            Some((min_tx, max_subject_at_min)),
            17,
            snapshot_tx,
        )
        .unwrap();

        let page1_subjects: Vec<String> = rows.iter().map(|r| r.subject.clone()).collect();
        let page2_subjects: Vec<String> = page2.iter().map(|(s, _)| s.clone()).collect();

        // No duplicates between pages.
        for s in &page2_subjects {
            assert!(
                !page1_subjects.contains(s),
                "subject {s} appears in both page-1 and page-2 (duplicate)"
            );
        }

        // Union must cover all 17 subjects.
        let mut union: Vec<String> = page1_subjects
            .iter()
            .chain(page2_subjects.iter())
            .cloned()
            .collect();
        union.sort();
        let mut expected_sorted = expected_order.clone();
        expected_sorted.sort();
        assert_eq!(
            union, expected_sorted,
            "union must contain all 17 subjects without gap"
        );
    }

    /// Assert C: concatenated order (page-1 followed by page-2) is monotonic in
    /// (last_tx DESC, subject ASC).
    #[test]
    fn assert_c_concatenated_order_monotonic() {
        let conn = setup_test_db();
        let (_, _) = setup_boundary_tie(&conn);

        let rows = get_backlinks_grouped_limited(&conn, "ex:Target", 15).unwrap();

        let mut min_tx = i64::MAX;
        let mut max_subject_at_min = String::new();
        for r in &rows {
            if r.last_tx < min_tx {
                min_tx = r.last_tx;
                max_subject_at_min = r.subject.clone();
            } else if r.last_tx == min_tx && r.subject > max_subject_at_min {
                max_subject_at_min = r.subject.clone();
            }
        }

        let snapshot_tx: i64 = conn
            .query_row("SELECT MAX(tx) FROM transactions", [], |row| row.get(0))
            .unwrap();

        let page2 = get_backlinks_page(
            &conn,
            "ex:Target",
            "ex:ref",
            Some("ex:Cls"),
            Some((min_tx, max_subject_at_min)),
            17,
            snapshot_tx,
        )
        .unwrap();

        let combined: Vec<(i64, String)> = rows
            .iter()
            .map(|r| (r.last_tx, r.subject.clone()))
            .chain(page2.iter().map(|(s, tx)| (*tx, s.clone())))
            .collect();

        for w in combined.windows(2) {
            let (tx_a, ref sub_a) = w[0];
            let (tx_b, ref sub_b) = w[1];
            assert!(
                tx_a > tx_b || (tx_a == tx_b && sub_a < sub_b),
                "order violation at ({tx_a}, {sub_a}) → ({tx_b}, {sub_b}): must be last_tx DESC, subject ASC"
            );
        }
    }
}

#[cfg(test)]
mod all_backlinks_page_tests {
    use super::*;
    use crate::eavto::test_helpers::setup_test_db;

    fn insert_tx(conn: &Connection) -> i64 {
        conn.execute(
            "INSERT INTO transactions (origin, created_at) VALUES ('test', 0)",
            [],
        )
        .unwrap();
        conn.last_insert_rowid()
    }

    fn insert_iri(conn: &Connection, subject: &str, predicate: &str, object: &str, tx: i64) {
        conn.execute(
            "INSERT INTO triples \
             (subject, predicate, object, object_type, tx, origin_id, retracted, created_at, is_current) \
             VALUES (?1, ?2, ?3, 'iri', ?4, 1, 0, 0, 1)",
            rusqlite::params![subject, predicate, object, tx],
        )
        .unwrap();
    }

    fn retract_iri(conn: &Connection, subject: &str, predicate: &str, object: &str, tx: i64) {
        conn.execute(
            "INSERT INTO triples \
             (subject, predicate, object, object_type, tx, origin_id, retracted, created_at, is_current) \
             VALUES (?1, ?2, ?3, 'iri', ?4, 1, 1, 0, 0)",
            rusqlite::params![subject, predicate, object, tx],
        )
        .unwrap();
    }

    #[test]
    fn pages_are_stable_complete_and_deduplicated_across_ties() {
        let conn = setup_test_db();
        let tx = insert_tx(&conn);
        insert_iri(&conn, "ex:A", "ex:first", "ex:Target", tx);
        insert_iri(&conn, "ex:A", "ex:second", "ex:Target", tx);
        insert_iri(&conn, "ex:B", "ex:first", "ex:Target", tx);
        insert_iri(&conn, "ex:C", "ex:first", "ex:Target", tx);
        // Duplicate rows should not create duplicate logical backlinks.
        insert_iri(&conn, "ex:C", "ex:first", "ex:Target", tx);

        let first = get_all_backlinks_page(&conn, "ex:Target", tx, None, 2).unwrap();
        assert_eq!(
            first,
            vec![
                BacklinkReference {
                    subject: "ex:A".into(),
                    predicate: "ex:first".into(),
                    last_tx: tx,
                },
                BacklinkReference {
                    subject: "ex:A".into(),
                    predicate: "ex:second".into(),
                    last_tx: tx,
                },
            ]
        );
        assert_eq!(
            get_all_backlinks_page(&conn, "ex:Target", tx, None, 2).unwrap(),
            first,
            "re-reading a page at one snapshot must be deterministic"
        );

        let last = first.last().unwrap();
        let first_cursor = (last.last_tx, last.subject.clone(), last.predicate.clone());
        let mut all = first;
        let second = get_all_backlinks_page(&conn, "ex:Target", tx, Some(first_cursor), 2).unwrap();
        let last = second.last().unwrap();
        let second_cursor = (last.last_tx, last.subject.clone(), last.predicate.clone());
        all.extend(second);
        let third = get_all_backlinks_page(&conn, "ex:Target", tx, Some(second_cursor), 2).unwrap();
        all.extend(third);

        let expected = vec![
            ("ex:A", "ex:first"),
            ("ex:A", "ex:second"),
            ("ex:B", "ex:first"),
            ("ex:C", "ex:first"),
        ];
        assert_eq!(
            all.iter()
                .map(|row| (row.subject.as_str(), row.predicate.as_str()))
                .collect::<Vec<_>>(),
            expected,
            "concatenated pages must include every distinct relation exactly once"
        );
        assert!(get_all_backlinks_page(&conn, "ex:Target", tx, None, 0)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn membership_uses_the_complete_predicate_group_as_of_snapshot() {
        let conn = setup_test_db();
        let original_tx = insert_tx(&conn);
        insert_iri(&conn, "ex:Alice", "ex:related", "ex:Target", original_tx);

        let retract_tx = insert_tx(&conn);
        retract_iri(&conn, "ex:Alice", "ex:related", "ex:Target", retract_tx);
        assert_eq!(
            get_all_backlinks_page(&conn, "ex:Target", original_tx, None, 10).unwrap(),
            vec![BacklinkReference {
                subject: "ex:Alice".into(),
                predicate: "ex:related".into(),
                last_tx: original_tx,
            }],
            "a later retraction must not change an earlier snapshot"
        );
        assert!(
            get_all_backlinks_page(&conn, "ex:Target", retract_tx, None, 10)
                .unwrap()
                .is_empty()
        );

        let restore_tx = insert_tx(&conn);
        insert_iri(&conn, "ex:Alice", "ex:related", "ex:Target", restore_tx);
        assert_eq!(
            get_all_backlinks_page(&conn, "ex:Target", restore_tx, None, 10).unwrap(),
            vec![BacklinkReference {
                subject: "ex:Alice".into(),
                predicate: "ex:related".into(),
                last_tx: restore_tx,
            }]
        );

        let replacement_tx = insert_tx(&conn);
        insert_iri(&conn, "ex:Alice", "ex:related", "ex:Other", replacement_tx);
        assert!(
            get_all_backlinks_page(&conn, "ex:Target", replacement_tx, None, 10)
                .unwrap()
                .is_empty(),
            "a newer complete value set must hide the old target"
        );
    }
}
