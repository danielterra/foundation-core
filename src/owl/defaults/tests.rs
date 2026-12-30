use super::*;
use crate::eavto::test_helpers::setup_bulk_test_db;
use rusqlite::OptionalExtension;

const FIELD: &str = "foundation:testAmount";
const BASE: &str = "foundation:TestEntry";
const CHILD: &str = "foundation:TestChild";
const OTHER: &str = "foundation:TestOther";

fn link(subject: &str, predicate: &str, iri: &str) -> Triple {
    Triple::new(subject, predicate, Object::Iri(iri.to_owned()))
}

fn fixture(range: &str) -> Connection {
    let mut conn = setup_bulk_test_db();
    store::assert_triples(
        &mut conn,
        &[
            link(BASE, "rdf:type", "owl:Class"),
            link(OTHER, "rdf:type", "owl:Class"),
            link(CHILD, "rdf:type", "owl:Class"),
            link(CHILD, "rdfs:subClassOf", BASE),
            link(FIELD, "rdf:type", "owl:DatatypeProperty"),
            link(FIELD, "rdfs:domain", BASE),
            link(FIELD, "rdfs:range", range),
        ],
        "test",
    )
    .unwrap();
    conn
}

fn current(conn: &Connection, subject: &str, predicate: &str) -> Option<(String, String, i64)> {
    conn.query_row(
        "SELECT object_value, object_datatype, tx FROM triples
         WHERE subject=?1 AND predicate=?2 AND is_current=1 AND retracted=0",
        [subject, predicate],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )
    .optional()
    .unwrap()
}

fn revision(conn: &Connection) -> i64 {
    conn.query_row("SELECT MAX(tx) FROM transactions", [], |row| row.get(0))
        .unwrap()
}

// @ac foundation:AcceptanceCriterion_1798649316266
// @ac foundation:AcceptanceCriterion_1798649316428
#[test]
fn fills_one_missing_child_and_preserves_both_explicit_facts_and_other_class() {
    let mut conn = fixture("xsd:decimal");
    store::assert_triples(
        &mut conn,
        &[
            link("test:missing", "rdf:type", CHILD),
            link("test:zero", "rdf:type", BASE),
            link("test:paid", "rdf:type", CHILD),
            link("test:outside", "rdf:type", OTHER),
            Triple::new("test:zero", FIELD, Object::Number(0.0)),
            Triple::new("test:paid", FIELD, Object::Number(15.5)),
        ],
        "test",
    )
    .unwrap();
    let explicit = |db: &Connection| {
        [
            current(db, "test:zero", FIELD),
            current(db, "test:paid", FIELD),
        ]
    };
    let before = explicit(&conn);
    assert!(for_class(&conn, CHILD).unwrap().is_empty());
    assert!(eligible(&conn, FIELD).unwrap());
    assert_eq!(
        configure(&mut conn, FIELD, Some("0.00"), "test").unwrap(),
        1
    );
    assert_eq!(get(&conn, FIELD).unwrap().as_deref(), Some("0.00"));
    let initial = current(&conn, "test:missing", FIELD).unwrap();
    assert_eq!((&*initial.0, &*initial.1), ("0.00", "xsd:decimal"));
    assert_eq!(explicit(&conn), before);
    assert_eq!(current(&conn, "test:outside", FIELD), None);
    let inherited = for_class(&conn, CHILD).unwrap();
    assert_eq!(inherited.len(), 1);
    assert_eq!(inherited[0].0, FIELD);
    assert_eq!(inherited[0].1.datatype(), Some("xsd:decimal"));
    assert_eq!(inherited[0].1.as_literal().as_deref(), Some("0.00"));
    assert!(for_class(&conn, OTHER).unwrap().is_empty());

    let committed = revision(&conn);
    assert_eq!(
        configure(&mut conn, FIELD, Some("0.00"), "test").unwrap(),
        0
    );
    assert_eq!(revision(&conn), committed);
    assert_eq!(configure(&mut conn, FIELD, Some("2.5"), "test").unwrap(), 0);
    assert_eq!(configure(&mut conn, FIELD, None, "test").unwrap(), 0);
    assert_eq!(get(&conn, FIELD).unwrap(), None);
    assert_eq!(explicit(&conn), before);
    assert_eq!(current(&conn, "test:missing", FIELD), Some(initial));
    assert!(for_class(&conn, CHILD).unwrap().is_empty());
    let removed = revision(&conn);
    configure(&mut conn, FIELD, None, "test").unwrap();
    assert_eq!(revision(&conn), removed);
}

// @ac foundation:AcceptanceCriterion_1798649316459
#[test]
fn detects_explicit_write_after_preview_and_respects_an_intentional_clear() {
    let mut conn = fixture("xsd:boolean");
    store::assert_triples(
        &mut conn,
        &[
            link("test:late", "rdf:type", BASE),
            link("test:cleared", "rdf:type", BASE),
            Triple::new("test:cleared", FIELD, Object::Boolean(true)),
        ],
        "test",
    )
    .unwrap();
    Individual::clear_property(&mut conn, "test:cleared", FIELD, "test").unwrap();
    assert_eq!(current(&conn, "test:late", FIELD), None);
    assert_eq!(current(&conn, "test:cleared", FIELD), None);
    // A second user commits false after the preview, before the writer starts.
    store::assert_triples(
        &mut conn,
        &[Triple::new("test:late", FIELD, Object::Boolean(false))],
        "manual",
    )
    .unwrap();
    let actual = current(&conn, "test:late", FIELD);
    assert_eq!(
        configure(&mut conn, FIELD, Some("true"), "test").unwrap(),
        0
    );
    assert_eq!(current(&conn, "test:late", FIELD), actual);
    assert_eq!(current(&conn, "test:cleared", FIELD), None);
}

#[test]
fn overlapping_domains_and_multiple_pages_reach_each_subject_once() {
    let mut conn = fixture("xsd:int");
    let mut facts = vec![
        link(FIELD, "rdfs:domain", CHILD),
        link(FIELD, "rdfs:domain", BASE),
        link("test:multi", "rdf:type", CHILD),
        link("test:multi", "rdf:type", BASE),
    ];
    for id in 0..=PAGE_SIZE {
        facts.push(link(&format!("test:{id:04}"), "rdf:type", CHILD));
    }
    store::assert_triples(&mut conn, &facts, "test").unwrap();
    let count = configure(&mut conn, FIELD, Some("007"), "test").unwrap();
    assert_eq!(count, PAGE_SIZE as usize + 2);
    assert_eq!(for_class(&conn, CHILD).unwrap().len(), 1);
    assert_eq!(current(&conn, "test:multi", FIELD).unwrap().0, "007");
    assert_eq!(current(&conn, "test:0000", FIELD).unwrap().1, "xsd:int");
    let rows: i64 = conn
        .query_row(
            "SELECT count(*) FROM triples WHERE predicate=?1",
            [FIELD],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(rows, count as i64);
}

// @ac foundation:AcceptanceCriterion_1798649316491
#[test]
fn locked_late_subject_rolls_back_metadata_fills_and_notifications_even_in_outer_transaction() {
    let mut conn = fixture("xsd:decimal");
    store::assert_triples(
        &mut conn,
        &[
            link("test:a", "rdf:type", BASE),
            link("test:z", "rdf:type", BASE),
            Triple::new("test:z", "foundation:isSystemLocked", Object::Boolean(true)),
        ],
        "test",
    )
    .unwrap();
    store::drain_written_triples();
    let before = revision(&conn);
    store::with_transaction(&mut conn, |db| {
        let error = configure(db, FIELD, Some("0"), "test").unwrap_err();
        assert!(error.contains("system-locked"), "{error}");
        assert_eq!(get(db, FIELD).unwrap(), None);
        assert_eq!(revision(db), before);
        assert_eq!(current(db, "test:a", FIELD), None);
        assert_eq!(current(db, "test:z", FIELD), None);
        assert!(store::drain_written_triples().is_empty());
        Ok(())
    })
    .unwrap();
}

#[test]
fn checks_inherited_cardinality_before_committing_even_without_instances() {
    let mut conn = fixture("xsd:string");
    let node = "_:test_restriction";
    store::append_triples(
        &mut conn,
        &[
            Triple::new(CHILD, "rdfs:subClassOf", Object::Blank(node.into())),
            link(node, "rdf:type", "owl:Restriction"),
            link(node, "owl:onProperty", FIELD),
            Triple::new(node, "owl:maxCardinality", Object::Integer(0)),
        ],
        "test",
    )
    .unwrap();
    let before = revision(&conn);
    assert!(configure(&mut conn, FIELD, Some("x"), "test").is_err());
    assert_eq!(revision(&conn), before);
    assert_eq!(get(&conn, FIELD).unwrap(), None);
}

#[test]
fn rejects_derived_secret_locked_nonliteral_and_ambiguous_metadata() {
    for fact in [
        Triple::new(FIELD, "foundation:isSecret", Object::Boolean(true)),
        Triple::new(FIELD, "foundation:isSystemLocked", Object::Boolean(true)),
        Triple::new(
            FIELD,
            "foundation:formula",
            literal("1".into(), "xsd:string".into()),
        ),
        Triple::new(
            FIELD,
            "foundation:aggregation",
            literal("SUM".into(), "xsd:string".into()),
        ),
        Triple::new(
            FIELD,
            "foundation:queryConfig",
            literal("{}".into(), "xsd:string".into()),
        ),
        link(FIELD, "rdf:type", "owl:ObjectProperty"),
        link(FIELD, "rdfs:range", "xsd:double"),
    ] {
        let mut conn = fixture("xsd:decimal");
        store::append_triples(&mut conn, &[fact], "test").unwrap();
        assert!(!eligible(&conn, FIELD).unwrap());
        assert!(configure(&mut conn, FIELD, Some("0"), "test").is_err());
        assert!(get(&conn, FIELD).unwrap().is_none());
    }
    let conn = fixture("foundation:Other");
    assert!(!eligible(&conn, FIELD).unwrap());
    assert!(!eligible(&conn, "foundation:isSystemLocked").unwrap());
    assert!(!eligible(&conn, PREDICATE).unwrap());
}

// @ac foundation:AcceptanceCriterion_1798649316517
#[test]
fn valid_lexical_forms_keep_the_declared_type_and_invalid_values_have_no_effect() {
    for (range, valid, bad) in [
        ("xsd:boolean", "false", "no"),
        ("xsd:decimal", "0", "1e2"),
        ("xsd:integer", "-1", "1.5"),
        ("xsd:positiveInteger", "1", "0"),
        ("xsd:nonNegativeInteger", "0", "-1"),
        ("xsd:unsignedByte", "255", "256"),
        ("xsd:short", "-4", "32768"),
        ("xsd:double", "1.25e-2", "inf"),
        ("xsd:float", "1.0", "1e100"),
        ("xsd:date", "2024-02-29", "2025-02-29"),
        ("xsd:dateTime", "2026-01-01T00:00:00+00:00", "2026-01-01"),
        ("xsd:anyURI", "https://example.org/a%20b", "https://x/%zz"),
    ] {
        let mut conn = fixture(range);
        store::assert_triples(&mut conn, &[link("test:a", "rdf:type", CHILD)], "test").unwrap();
        assert_eq!(configure(&mut conn, FIELD, Some(valid), "test").unwrap(), 1);
        let (text, dt, _) = current(&conn, "test:a", FIELD).unwrap();
        assert_eq!(text, valid);
        assert_eq!(dt, range);
        let before = revision(&conn);
        assert!(
            configure(&mut conn, FIELD, Some(bad), "test").is_err(),
            "{range}"
        );
        assert_eq!(revision(&conn), before);
        assert_eq!(get(&conn, FIELD).unwrap().as_deref(), Some(valid));
    }
    for bad in ["NaN", "inf", "-inf", "", "0,1"] {
        assert!(lexical::validate("xsd:decimal", bad).is_err());
    }
    let mut conn = fixture("xsd:string");
    configure(&mut conn, FIELD, Some(""), "test").unwrap();
    assert_eq!(get(&conn, FIELD).unwrap().as_deref(), Some(""));
}

#[test]
fn direct_metadata_edits_and_incompatible_schema_changes_cannot_bypass_configuration() {
    let mut conn = fixture("xsd:decimal");
    let field = Individual::new(FIELD);
    assert!(field
        .add_property(&mut conn, PREDICATE, vec![Object::Number(1.0)], "test")
        .is_err());
    configure(&mut conn, FIELD, Some("0"), "test").unwrap();
    let before = revision(&conn);
    assert!(Individual::clear_property(&mut conn, FIELD, PREDICATE, "test").is_err());
    assert!(cardinality::add_class_min_cardinality(&mut conn, BASE, FIELD, 2, "test").is_err());
    assert!(crate::owl::Property::new(FIELD)
        .assert(
            &mut conn,
            crate::owl::PropertyType::DatatypeProperty,
            "Test",
            None,
            &[BASE],
            Some("xsd:string"),
            None,
            "test"
        )
        .is_err());
    assert!(field
        .add_property(
            &mut conn,
            "foundation:formula",
            vec![literal("1".into(), "xsd:string".into())],
            "test"
        )
        .is_err());
    assert_eq!(revision(&conn), before);
    assert_eq!(get(&conn, FIELD).unwrap().as_deref(), Some("0"));
}

#[test]
fn locking_schema_preserves_configured_defaults_and_prevents_edits() {
    let mut conn = fixture("xsd:decimal");
    configure(&mut conn, FIELD, Some("0"), "test").unwrap();
    assert!(Individual::clear_property(&mut conn, FIELD, "rdf:type", "test").is_err());
    let mut prop = crate::owl::Property::new(FIELD);
    assert!(prop
        .assert(
            &mut conn,
            crate::owl::PropertyType::DatatypeProperty,
            "Test",
            None,
            &[OTHER],
            Some("xsd:decimal"),
            Some("unit:UNITLESS"),
            "test"
        )
        .is_err());
    prop.formula = Some("1".into());
    assert!(prop
        .assert(
            &mut conn,
            crate::owl::PropertyType::DatatypeProperty,
            "Test",
            None,
            &[BASE],
            Some("xsd:decimal"),
            Some("unit:UNITLESS"),
            "test"
        )
        .is_err());
    crate::owl::set_system_locked(&mut conn, FIELD, true).unwrap();
    assert!(!eligible(&conn, FIELD).unwrap());
    assert!(configure(&mut conn, FIELD, None, "test").is_err());
    assert_eq!(get(&conn, FIELD).unwrap().as_deref(), Some("0"));
    store::assert_triples(
        &mut conn,
        &[link("test:lockedSchema", "rdf:type", BASE)],
        "test",
    )
    .unwrap();
    assert_eq!(current(&conn, "test:lockedSchema", FIELD).unwrap().0, "0");
}
