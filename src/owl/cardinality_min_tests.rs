use super::*;

#[test]
fn additive_min_preserves_max_and_is_idempotent() {
    use crate::eavto::test_helpers::setup_test_db;
    let mut conn = setup_test_db();
    let c = "foundation:MinClass";
    let p = "foundation:required";
    add_class_max_cardinality(&mut conn, c, p, 1, "test").unwrap();
    add_class_min_cardinality(&mut conn, c, p, 1, "test").unwrap();
    add_class_min_cardinality(&mut conn, c, p, 1, "test").unwrap();
    let restrictions = get_class_cardinality_restrictions(&conn, c).unwrap();
    assert_eq!(
        restrictions
            .iter()
            .filter(|r| r.property_iri == p && r.max == Some(1))
            .count(),
        1
    );
    assert_eq!(
        restrictions
            .iter()
            .filter(|r| r.property_iri == p && r.min == Some(1))
            .count(),
        1
    );
}

#[test]
fn additive_min_handles_exact_max_conflicts_and_multiple_parents() {
    use crate::eavto::{store, test_helpers::setup_test_db, Object, Triple};
    for predicate in [owl::MAX_CARDINALITY, owl::CARDINALITY] {
        for value in [0, 1, 2] {
            let mut conn = setup_test_db();
            let c = "foundation:ExactClass";
            let node = "_:existing";
            store::append_triples(
                &mut conn,
                &[
                    Triple::new(c, "rdfs:subClassOf", Object::Blank(node.into())),
                    Triple::new(node, "rdf:type", Object::Iri(owl::RESTRICTION.into())),
                    Triple::new(
                        node,
                        owl::ON_PROPERTY,
                        Object::Iri("foundation:required".into()),
                    ),
                    Triple::new(node, predicate, Object::Integer(value)),
                ],
                "test",
            )
            .unwrap();
            let result = add_class_min_cardinality(&mut conn, c, "foundation:required", 1, "test");
            assert_eq!(result.is_ok(), value >= 1);
            let restrictions = get_class_cardinality_restrictions(&conn, c).unwrap();
            assert!(restrictions
                .iter()
                .any(|r| if predicate == owl::MAX_CARDINALITY {
                    r.max == Some(value as u32)
                } else {
                    r.exact == Some(value as u32)
                }));
        }
    }
    for reverse in [false, true] {
        let mut conn = setup_test_db();
        add_class_max_cardinality(
            &mut conn,
            "foundation:ParentB",
            "foundation:required",
            0,
            "test",
        )
        .unwrap();
        let parents = if reverse {
            ["foundation:ParentB", "foundation:ParentA"]
        } else {
            ["foundation:ParentA", "foundation:ParentB"]
        };
        let links: Vec<_> = parents
            .iter()
            .map(|p| {
                Triple::new(
                    "foundation:Child",
                    "rdfs:subClassOf",
                    Object::Iri((*p).into()),
                )
            })
            .collect();
        store::append_triples(&mut conn, &links, "test").unwrap();
        assert!(add_class_min_cardinality(
            &mut conn,
            "foundation:Child",
            "foundation:required",
            1,
            "test"
        )
        .is_err());
    }
}

#[test]
fn additive_min_savepoint_rollback_and_effective_validation() {
    use crate::eavto::{store, test_helpers::setup_test_db, Object, Triple};
    let mut conn = setup_test_db();
    let c = "foundation:MinClass";
    let p = "foundation:required";
    conn.execute_batch("BEGIN IMMEDIATE").unwrap();
    add_class_min_cardinality(&mut conn, c, p, 1, "test").unwrap();
    conn.execute_batch("ROLLBACK").unwrap();
    assert!(get_class_cardinality_restrictions(&conn, c)
        .unwrap()
        .is_empty());
    add_class_min_cardinality(&mut conn, c, p, 1, "test").unwrap();
    store::assert_triples(
        &mut conn,
        &[Triple::new(
            "foundation:instance",
            "rdf:type",
            Object::Iri(c.into()),
        )],
        "test",
    )
    .unwrap();
    assert!(validate_property_cardinality(&conn, "foundation:instance", p, 0).is_err());
    assert!(validate_property_cardinality(&conn, "foundation:instance", p, 1).is_ok());
}

#[test]
fn additive_min_does_not_make_bare_assert_validate_complete_creation() {
    use crate::eavto::{store, test_helpers::setup_test_db, Object, Triple};
    let mut conn = setup_test_db();
    let c = "foundation:MinCreationClass";
    store::assert_triples(
        &mut conn,
        &[
            Triple::new(c, "rdf:type", Object::Iri("owl:Class".into())),
            Triple::new(
                "foundation:required",
                "rdf:type",
                Object::Iri("owl:DatatypeProperty".into()),
            ),
            Triple::new("foundation:required", "rdfs:domain", Object::Iri(c.into())),
            Triple::new(
                "foundation:required",
                "rdfs:range",
                Object::Iri("xsd:string".into()),
            ),
        ],
        "test",
    )
    .unwrap();
    add_class_min_cardinality(&mut conn, c, "foundation:required", 1, "test").unwrap();
    let individual = crate::owl::Individual::new("foundation:Incomplete");
    individual
        .assert_without_icon(&mut conn, c, "incomplete", "test")
        .unwrap();
    assert!(validate_property_cardinality(
        &conn,
        "foundation:Incomplete",
        "foundation:required",
        0
    )
    .is_err());
    assert!(validate_property_cardinality(
        &conn,
        "foundation:Incomplete",
        "foundation:required",
        1
    )
    .is_ok());
    individual
        .add_property(
            &mut conn,
            "foundation:required",
            vec![Object::Literal {
                value: "complete".into(),
                datatype: Some("xsd:string".into()),
                language: None,
            }],
            "test",
        )
        .unwrap();
    let actual = crate::eavto::query::get_by_entity_predicate(
        &conn,
        "foundation:Incomplete",
        "foundation:required",
    )
    .unwrap();
    assert_eq!(actual.triples.len(), 1);
}

#[test]
fn additive_min_rejects_existing_conflicts_across_nodes() {
    use crate::eavto::{store, test_helpers::setup_test_db, Object, Triple};
    let mut conn = setup_test_db();
    for (node, predicate, value) in [
        ("_:max_conflict", owl::MAX_CARDINALITY, 1),
        ("_:min_conflict", owl::MIN_CARDINALITY, 2),
    ] {
        store::append_triples(
            &mut conn,
            &[
                Triple::new(
                    "foundation:Conflicting",
                    "rdfs:subClassOf",
                    Object::Blank(node.into()),
                ),
                Triple::new(node, "rdf:type", Object::Iri(owl::RESTRICTION.into())),
                Triple::new(
                    node,
                    owl::ON_PROPERTY,
                    Object::Iri("foundation:required".into()),
                ),
                Triple::new(node, predicate, Object::Integer(value)),
            ],
            "test",
        )
        .unwrap();
    }
    assert!(add_class_min_cardinality(
        &mut conn,
        "foundation:Conflicting",
        "foundation:required",
        1,
        "test"
    )
    .is_err());
}

#[test]
fn additive_min_failed_savepoint_leaves_outer_transaction_clean() {
    use crate::eavto::{query, test_helpers::setup_test_db};
    let mut conn = setup_test_db();
    conn.execute_batch("CREATE TRIGGER reject_min BEFORE INSERT ON triples WHEN NEW.predicate = 'owl:minCardinality' BEGIN SELECT RAISE(ABORT, 'injected failure'); END; BEGIN IMMEDIATE;").unwrap();
    let before: i64 = conn
        .query_row("SELECT count(*) FROM triples", [], |r| r.get(0))
        .unwrap();
    assert!(add_class_min_cardinality(
        &mut conn,
        "foundation:MinClass",
        "foundation:required",
        1,
        "test"
    )
    .is_err());
    conn.execute_batch("COMMIT").unwrap();
    let after: i64 = conn
        .query_row("SELECT count(*) FROM triples", [], |r| r.get(0))
        .unwrap();
    assert_eq!(before, after);
    assert!(
        query::get_by_entity_predicate(&conn, "foundation:MinClass", "rdfs:subClassOf")
            .unwrap()
            .triples
            .is_empty()
    );
}
