use super::*;
use crate::eavto::test_helpers::setup_bulk_test_db as setup_test_db;

fn seed(conn: &mut Connection) {
    let t = vec![
        Triple::new("t:a", "rdf:type", Object::Iri("t:C".into())),
        Triple::new("t:b", "rdf:type", Object::Iri("t:C".into())),
        Triple::new("t:b", "rdf:type", Object::Iri("t:D".into())),
        Triple::new(
            "t:a",
            "t:p",
            Object::Literal {
                value: "hello".into(),
                datatype: None,
                language: None,
            },
        ),
        Triple::new("t:outside", "rdf:type", Object::Iri("t:D".into())),
        Triple::new("t:outside", "t:link", Object::Iri("t:a".into())),
        Triple::new("t:outside", "t:link", Object::Iri("t:b".into())),
        Triple::new("t:outside", "t:link", Object::Iri("t:other".into())),
    ];
    store::assert_triples(conn, &t, "test").unwrap();
}

#[test]
fn explicit_scope_links_idempotence_and_history() {
    let mut c = setup_test_db();
    seed(&mut c);
    let classes = vec!["t:C".into()];
    let ids = vec!["t:a".into(), "t:b".into(), "t:a".into()];
    let result = Individual::retract_bulk(&mut c, &classes, &ids, "test").unwrap();
    assert_eq!(result.retracted, 2);
    assert!(!Individual::exists(&c, "t:a").unwrap());
    assert!(Individual::exists(&c, "t:outside").unwrap());
    let links = query::get_by_entity_predicate(&c, "t:outside", "t:link").unwrap();
    assert_eq!(links.triples.len(), 1);
    assert_eq!(links.triples[0].object.as_iri(), Some("t:other"));
    let history: i64 = c
        .query_row(
            "SELECT count(*) FROM triples WHERE subject='t:a' AND retracted=0",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(history > 0);
    let again = Individual::retract_bulk(&mut c, &classes, &ids, "test").unwrap();
    assert_eq!(again.retracted, 0);
    assert_eq!(again.already_retracted, 2);
}

#[test]
fn rejects_unknown_wrong_type_locked_and_cascade_atomically() {
    let mut c = setup_test_db();
    seed(&mut c);
    let classes = vec!["t:C".into()];
    for bad in ["t:missing", "t:outside"] {
        assert!(
            Individual::retract_bulk(&mut c, &classes, &["t:a".into(), bad.into()], "test")
                .is_err()
        );
        assert!(Individual::exists(&c, "t:a").unwrap());
    }
    set_system_locked(&mut c, "t:b", true).unwrap();
    assert!(
        Individual::retract_bulk(&mut c, &classes, &["t:a".into(), "t:b".into()], "test").is_err()
    );
    assert!(Individual::exists(&c, "t:a").unwrap());
    store::assert_triples(
        &mut c,
        &[
            Triple::new(
                "t:C",
                "foundation:cascadeDeleteRange",
                Object::Iri("t:link".into()),
            ),
            Triple::new("t:a", "t:link", Object::Iri("t:outside".into())),
        ],
        "test",
    )
    .unwrap();
    assert!(Individual::retract_bulk(&mut c, &classes, &["t:a".into()], "test").is_err());
    assert!(Individual::exists(&c, "t:outside").unwrap());
}

#[test]
fn empty_never_selects_all() {
    let mut c = setup_test_db();
    seed(&mut c);
    assert!(Individual::retract_bulk(&mut c, &[], &["t:a".into()], "test").is_err());
    assert_eq!(
        Individual::retract_bulk(&mut c, &["t:C".into()], &[], "test")
            .unwrap()
            .retracted,
        0
    );
    assert!(Individual::exists(&c, "t:a").unwrap());
}

#[test]
fn protected_definition_and_sql_failure_roll_back() {
    let mut c = setup_test_db();
    seed(&mut c);
    store::assert_triples(
        &mut c,
        &[
            Triple::new("t:definition", "rdf:type", Object::Iri("t:C".into())),
            Triple::new("t:definition", "rdf:type", Object::Iri("owl:Class".into())),
        ],
        "test",
    )
    .unwrap();
    assert!(
        Individual::retract_bulk(&mut c, &["t:C".into()], &["t:definition".into()], "test")
            .is_err()
    );
    set_system_locked(&mut c, "t:outside", true).unwrap();
    assert!(Individual::retract_bulk(&mut c, &["t:C".into()], &["t:a".into()], "test").is_err());
    set_system_locked(&mut c, "t:outside", false).unwrap();
    c.execute_batch("CREATE TRIGGER fail_bulk BEFORE INSERT ON triples WHEN NEW.retracted=1 BEGIN SELECT RAISE(ABORT,'fixture failure'); END;").unwrap();
    assert!(Individual::retract_bulk(&mut c, &["t:C".into()], &["t:a".into()], "test").is_err());
    assert!(Individual::exists(&c, "t:a").unwrap());
    c.execute_batch("DROP TRIGGER fail_bulk").unwrap();
    assert_eq!(
        Individual::retract_bulk(&mut c, &["t:C".into()], &["t:a".into()], "test")
            .unwrap()
            .retracted,
        1
    );
}

fn benchmark_fixture(n: usize) -> (Connection, Vec<String>) {
    let c = setup_test_db();
    c.execute_batch("INSERT INTO transactions(tx,origin,created_at) VALUES(1,'test',0);")
        .unwrap();
    c.execute(
        "WITH RECURSIVE seq(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM seq WHERE i+1<?1)
         INSERT INTO triples(subject,predicate,object,object_value,object_datatype,object_type,tx,origin_id,created_at)
         SELECT 'bench:'||i,'rdf:type','bench:C',NULL,NULL,'iri',1,1,0 FROM seq
         UNION ALL SELECT 'bench:'||i,'rdfs:label',NULL,'Item '||i,'xsd:string','literal',1,1,0 FROM seq
         UNION ALL SELECT 'bench:'||i,'bench:body',NULL,printf('%0200d',i),'xsd:string','literal',1,1,0 FROM seq",
        [n as i64]
    ).unwrap();
    let ids = (0..n).map(|i| format!("bench:{i}")).collect();
    (c, ids)
}

/// Run separately for each mode and size, with /usr/bin/time -l to measure peak RSS.
/// BULK_BENCH_MODE=bulk|individual BULK_BENCH_N=2000|10000 <test-binary> bulk_benchmark_synthetic --ignored --nocapture
#[test]
#[ignore]
fn bulk_benchmark_synthetic() {
    let n = std::env::var("BULK_BENCH_N")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(2_000);
    let mode = std::env::var("BULK_BENCH_MODE").unwrap_or_else(|_| "bulk".into());
    let (mut c, ids) = benchmark_fixture(n);
    c.execute_batch("CREATE TEMP TABLE br_targets (iri TEXT PRIMARY KEY) WITHOUT ROWID; INSERT INTO br_targets SELECT DISTINCT subject FROM triples;").unwrap();
    for sql in [
        "SELECT t.rowid FROM br_targets b CROSS JOIN triples t INDEXED BY idx_cur_spo ON t.subject=b.iri WHERE t.is_current=1 AND t.retracted=0",
        "SELECT t.rowid FROM br_targets b CROSS JOIN triples t INDEXED BY idx_osp ON t.object=b.iri WHERE t.object_type='iri' AND t.is_current=1 AND t.retracted=0"
    ] {
        let plan: Vec<String> = c.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap()
            .query_map([], |r| r.get(3)).unwrap().collect::<rusqlite::Result<_>>().unwrap();
        eprintln!("plan={plan:?}");
    }
    c.execute_batch("DROP TABLE br_targets").unwrap();
    let start = std::time::Instant::now();
    if mode == "bulk" {
        assert_eq!(
            Individual::retract_bulk(&mut c, &["bench:C".into()], &ids, "test")
                .unwrap()
                .retracted,
            n
        );
    } else if mode == "individual" {
        for id in ids {
            Individual::retract(&mut c, &id, "test").unwrap();
        }
    } else {
        panic!("unknown benchmark mode");
    }
    let elapsed = start.elapsed();
    let active: i64 = c.query_row(
        "SELECT count(*) FROM triples WHERE predicate='rdf:type' AND object='bench:C' AND is_current=1 AND retracted=0",
        [], |r| r.get(0)
    ).unwrap();
    assert_eq!(active, 0);
    eprintln!("n={n} mode={mode} elapsed={elapsed:?} active={active}");
}

#[test]
fn nested_savepoint_rolls_back_with_outer_transaction() {
    let mut c = setup_test_db();
    seed(&mut c);
    let outcome: std::result::Result<(), String> = store::with_transaction(&mut c, |c| {
        assert_eq!(
            Individual::retract_bulk(c, &["t:C".into()], &["t:a".into()], "test")
                .unwrap()
                .retracted,
            1
        );
        Err("fixture rollback".into())
    });
    assert!(outcome.is_err());
    assert!(Individual::exists(&c, "t:a").unwrap());
    assert_eq!(
        Individual::retract_bulk(&mut c, &["t:C".into()], &["t:a".into()], "test")
            .unwrap()
            .retracted,
        1
    );
}
