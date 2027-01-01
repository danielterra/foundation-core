use super::*;
use crate::eavto::test_helpers::setup_test_db;
use crate::eavto::{store, Object, Triple};

fn insert_literal(
    conn: &mut rusqlite::Connection,
    subject: &str,
    predicate: &str,
    value: &str,
    datatype: &str,
) {
    store::assert_triples(
        conn,
        &[Triple::new(
            subject,
            predicate,
            Object::Literal {
                value: value.to_string(),
                datatype: Some(datatype.to_string()),
                language: None,
            },
        )],
        "test",
    )
    .unwrap();
}

fn insert_iri(conn: &mut rusqlite::Connection, subject: &str, predicate: &str, obj: &str) {
    store::assert_triples(
        conn,
        &[Triple::new(
            subject,
            predicate,
            Object::Iri(obj.to_string()),
        )],
        "test",
    )
    .unwrap();
}

fn setup_payment_schema(conn: &mut rusqlite::Connection) {
    insert_iri(conn, "foundation:Payment", "rdf:type", "owl:Class");
    insert_literal(
        conn,
        "foundation:Payment",
        "rdfs:label",
        "Payment",
        "xsd:string",
    );

    insert_iri(
        conn,
        "foundation:amount",
        "rdf:type",
        "owl:DatatypeProperty",
    );
    insert_iri(
        conn,
        "foundation:amount",
        "rdfs:domain",
        "foundation:Payment",
    );
    insert_iri(conn, "foundation:amount", "rdfs:range", "xsd:decimal");

    insert_iri(
        conn,
        "foundation:transactionDate",
        "rdf:type",
        "owl:DatatypeProperty",
    );
    insert_iri(
        conn,
        "foundation:transactionDate",
        "rdfs:domain",
        "foundation:Payment",
    );
    insert_iri(conn, "foundation:transactionDate", "rdfs:range", "xsd:date");

    insert_iri(
        conn,
        "foundation:paymentCategory",
        "rdf:type",
        "owl:ObjectProperty",
    );
    insert_iri(
        conn,
        "foundation:paymentCategory",
        "rdfs:domain",
        "foundation:Payment",
    );

    insert_iri(conn, "foundation:Budget", "rdf:type", "owl:Class");

    insert_iri(
        conn,
        "foundation:startDate",
        "rdf:type",
        "owl:DatatypeProperty",
    );
    insert_iri(
        conn,
        "foundation:startDate",
        "rdfs:domain",
        "foundation:Budget",
    );
    insert_iri(conn, "foundation:startDate", "rdfs:range", "xsd:date");

    insert_iri(
        conn,
        "foundation:endDate",
        "rdf:type",
        "owl:DatatypeProperty",
    );
    insert_iri(
        conn,
        "foundation:endDate",
        "rdfs:domain",
        "foundation:Budget",
    );
    insert_iri(conn, "foundation:endDate", "rdfs:range", "xsd:date");

    insert_iri(
        conn,
        "foundation:Payment_1",
        "rdf:type",
        "foundation:Payment",
    );
    insert_literal(
        conn,
        "foundation:Payment_1",
        "foundation:transactionDate",
        "2026-01-15",
        "xsd:string",
    );
    insert_literal(
        conn,
        "foundation:Payment_1",
        "foundation:amount",
        "100.0",
        "xsd:decimal",
    );

    insert_iri(
        conn,
        "foundation:Payment_2",
        "rdf:type",
        "foundation:Payment",
    );
    insert_literal(
        conn,
        "foundation:Payment_2",
        "foundation:transactionDate",
        "2026-01-20",
        "xsd:string",
    );
    insert_literal(
        conn,
        "foundation:Payment_2",
        "foundation:amount",
        "50.0",
        "xsd:decimal",
    );

    insert_iri(
        conn,
        "foundation:Payment_3",
        "rdf:type",
        "foundation:Payment",
    );
    insert_literal(
        conn,
        "foundation:Payment_3",
        "foundation:transactionDate",
        "2026-02-05",
        "xsd:string",
    );
    insert_literal(
        conn,
        "foundation:Payment_3",
        "foundation:amount",
        "200.0",
        "xsd:decimal",
    );

    insert_iri(conn, "foundation:Budget_1", "rdf:type", "foundation:Budget");
    insert_literal(
        conn,
        "foundation:Budget_1",
        "foundation:startDate",
        "2026-01-01",
        "xsd:string",
    );
    insert_literal(
        conn,
        "foundation:Budget_1",
        "foundation:endDate",
        "2026-01-31",
        "xsd:string",
    );
}

#[test]
fn parse_valid_query_config() {
    let json = r#"{"targetClass":"foundation:Payment","filters":[{"propertyIri":"foundation:amount","operator":"gt","value":"100"}]}"#;
    let config = parse_query_config(json).unwrap();
    assert_eq!(config.target_class, "foundation:Payment");
    assert_eq!(config.filters.len(), 1);
    assert_eq!(config.filters[0].property_iri, "foundation:amount");
    assert_eq!(config.filters[0].operator, "gt");
    assert_eq!(config.filters[0].value, Some("100".to_string()));
}

#[test]
fn parse_between_query_config() {
    let json = r#"{"targetClass":"foundation:Payment","filters":[{"propertyIri":"foundation:amount","operator":"between","valueFrom":"10","valueTo":"200"}]}"#;
    let config = parse_query_config(json).unwrap();
    assert_eq!(config.filters[0].operator, "between");
    assert_eq!(config.filters[0].value_from, Some("10".to_string()));
    assert_eq!(config.filters[0].value_to, Some("200".to_string()));
}

#[test]
fn validate_rejects_nonexistent_target_class() {
    let conn = setup_test_db();
    let config = QueryConfig {
        target_class: "foundation:NonExistentClass".to_string(),
        filters: vec![],
        order_by: vec![],
        limit: None,
    };
    let result = validate_query_config(&conn, &config);
    assert!(result.is_err());
}

#[test]
fn validate_accepts_existing_target_class() {
    let mut conn = setup_test_db();
    setup_payment_schema(&mut conn);
    let config = QueryConfig {
        target_class: "foundation:Payment".to_string(),
        filters: vec![],
        order_by: vec![],
        limit: None,
    };
    let result = validate_query_config(&conn, &config);
    assert!(result.is_ok(), "Should accept existing class: {:?}", result);
}

#[test]
fn validate_rejects_unknown_properties_for_exists_operators() {
    let mut conn = setup_test_db();
    setup_payment_schema(&mut conn);

    for operator in ["exists", "not_exists"] {
        let unknown = QueryConfig {
            target_class: "foundation:Payment".to_string(),
            filters: vec![QueryFilter {
                property_iri: "foundation:missingProperty".to_string(),
                operator: operator.to_string(),
                value: None,
                value_from: None,
                value_to: None,
            }],
            order_by: vec![],
            limit: None,
        };
        assert!(
            validate_query_config(&conn, &unknown).is_err(),
            "{operator} must reject an undefined filter property"
        );

        let known = QueryConfig {
            filters: vec![QueryFilter {
                property_iri: "foundation:amount".to_string(),
                operator: operator.to_string(),
                value: None,
                value_from: None,
                value_to: None,
            }],
            ..unknown
        };
        assert!(
            validate_query_config(&conn, &known).is_ok(),
            "{operator} should accept a defined filter property"
        );
    }
}

#[test]
fn evaluate_query_returns_all_when_no_filters() {
    let mut conn = setup_test_db();
    setup_payment_schema(&mut conn);
    let config = QueryConfig {
        target_class: "foundation:Payment".to_string(),
        filters: vec![],
        order_by: vec![],
        limit: None,
    };
    let results = evaluate_query(&conn, "foundation:Budget_1", &config).unwrap();
    assert_eq!(results.len(), 3);
}

#[test]
fn evaluate_query_eq_literal_filter() {
    let mut conn = setup_test_db();
    setup_payment_schema(&mut conn);
    let config = QueryConfig {
        target_class: "foundation:Payment".to_string(),
        filters: vec![QueryFilter {
            property_iri: "foundation:transactionDate".to_string(),
            operator: "eq".to_string(),
            value: Some("2026-01-15".to_string()),
            value_from: None,
            value_to: None,
        }],
        order_by: vec![],
        limit: None,
    };
    let results = evaluate_query(&conn, "foundation:Budget_1", &config).unwrap();
    assert_eq!(results.len(), 1);
    assert!(results.contains(&"foundation:Payment_1".to_string()));
}

#[test]
fn evaluate_query_gte_filter() {
    let mut conn = setup_test_db();
    setup_payment_schema(&mut conn);
    let config = QueryConfig {
        target_class: "foundation:Payment".to_string(),
        filters: vec![QueryFilter {
            property_iri: "foundation:transactionDate".to_string(),
            operator: "gte".to_string(),
            value: Some("2026-01-20".to_string()),
            value_from: None,
            value_to: None,
        }],
        order_by: vec![],
        limit: None,
    };
    let mut results = evaluate_query(&conn, "foundation:Budget_1", &config).unwrap();
    results.sort();
    assert_eq!(results.len(), 2);
    assert!(results.contains(&"foundation:Payment_2".to_string()));
    assert!(results.contains(&"foundation:Payment_3".to_string()));
}

#[test]
fn evaluate_query_self_ref_resolves() {
    let mut conn = setup_test_db();
    setup_payment_schema(&mut conn);
    let config = QueryConfig {
        target_class: "foundation:Payment".to_string(),
        filters: vec![
            QueryFilter {
                property_iri: "foundation:transactionDate".to_string(),
                operator: "gte".to_string(),
                value: Some("{{self.foundation:startDate}}".to_string()),
                value_from: None,
                value_to: None,
            },
            QueryFilter {
                property_iri: "foundation:transactionDate".to_string(),
                operator: "lte".to_string(),
                value: Some("{{self.foundation:endDate}}".to_string()),
                value_from: None,
                value_to: None,
            },
        ],
        order_by: vec![],
        limit: None,
    };
    let mut results = evaluate_query(&conn, "foundation:Budget_1", &config).unwrap();
    results.sort();
    assert_eq!(
        results.len(),
        2,
        "Should return 2 payments in Jan 2026: {:?}",
        results
    );
    assert!(results.contains(&"foundation:Payment_1".to_string()));
    assert!(results.contains(&"foundation:Payment_2".to_string()));
}

#[test]
fn evaluate_query_missing_self_ref_returns_empty() {
    let mut conn = setup_test_db();
    setup_payment_schema(&mut conn);
    let config = QueryConfig {
        target_class: "foundation:Payment".to_string(),
        filters: vec![QueryFilter {
            property_iri: "foundation:transactionDate".to_string(),
            operator: "gte".to_string(),
            value: Some("{{self.foundation:nonExistentProp}}".to_string()),
            value_from: None,
            value_to: None,
        }],
        order_by: vec![],
        limit: None,
    };
    let results = evaluate_query(&conn, "foundation:Budget_1", &config).unwrap();
    assert!(
        results.is_empty(),
        "Missing self ref should return empty set"
    );
}

#[test]
fn evaluate_query_exists_operator() {
    let mut conn = setup_test_db();
    setup_payment_schema(&mut conn);
    insert_iri(
        &mut conn,
        "foundation:Payment_1",
        "foundation:paymentCategory",
        "foundation:Category_Food",
    );

    let config = QueryConfig {
        target_class: "foundation:Payment".to_string(),
        filters: vec![QueryFilter {
            property_iri: "foundation:paymentCategory".to_string(),
            operator: "exists".to_string(),
            value: None,
            value_from: None,
            value_to: None,
        }],
        order_by: vec![],
        limit: None,
    };
    let results = evaluate_query(&conn, "foundation:Budget_1", &config).unwrap();
    assert_eq!(results.len(), 1);
    assert!(results.contains(&"foundation:Payment_1".to_string()));
}

#[test]
fn evaluate_query_not_exists_operator() {
    let mut conn = setup_test_db();
    setup_payment_schema(&mut conn);
    insert_iri(
        &mut conn,
        "foundation:Payment_1",
        "foundation:paymentCategory",
        "foundation:Category_Food",
    );

    let config = QueryConfig {
        target_class: "foundation:Payment".to_string(),
        filters: vec![QueryFilter {
            property_iri: "foundation:paymentCategory".to_string(),
            operator: "not_exists".to_string(),
            value: None,
            value_from: None,
            value_to: None,
        }],
        order_by: vec![],
        limit: None,
    };
    let mut results = evaluate_query(&conn, "foundation:Budget_1", &config).unwrap();
    results.sort();
    assert_eq!(results.len(), 2);
    assert!(results.contains(&"foundation:Payment_2".to_string()));
    assert!(results.contains(&"foundation:Payment_3".to_string()));
}

#[test]
fn evaluate_query_between_operator() {
    let mut conn = setup_test_db();
    setup_payment_schema(&mut conn);
    let config = QueryConfig {
        target_class: "foundation:Payment".to_string(),
        filters: vec![QueryFilter {
            property_iri: "foundation:transactionDate".to_string(),
            operator: "between".to_string(),
            value: None,
            value_from: Some("2026-01-01".to_string()),
            value_to: Some("2026-01-31".to_string()),
        }],
        order_by: vec![],
        limit: None,
    };
    let mut results = evaluate_query(&conn, "foundation:Budget_1", &config).unwrap();
    results.sort();
    assert_eq!(results.len(), 2);
    assert!(results.contains(&"foundation:Payment_1".to_string()));
    assert!(results.contains(&"foundation:Payment_2".to_string()));
}

#[test]
fn evaluate_query_numeric_gte_filter() {
    let mut conn = setup_test_db();
    setup_payment_schema(&mut conn);
    let config = QueryConfig {
        target_class: "foundation:Payment".to_string(),
        filters: vec![QueryFilter {
            property_iri: "foundation:amount".to_string(),
            operator: "gte".to_string(),
            value: Some("100".to_string()),
            value_from: None,
            value_to: None,
        }],
        order_by: vec![],
        limit: None,
    };
    let mut results = evaluate_query(&conn, "foundation:Budget_1", &config).unwrap();
    results.sort();
    assert_eq!(
        results.len(),
        2,
        "Should return payments with amount >= 100: {:?}",
        results
    );
    assert!(results.contains(&"foundation:Payment_1".to_string()));
    assert!(results.contains(&"foundation:Payment_3".to_string()));
}

#[test]
fn parse_query_config_includes_order_by_and_limit() {
    // Regression: orderBy and limit fields were silently dropped because the struct
    // didn't declare them. Serde ignores unknown fields by default.
    let json = r#"{
        "targetClass":"foundation:Payment",
        "filters":[],
        "orderBy":[{"propertyIri":"foundation:transactionDate","direction":"desc"}],
        "limit":1
    }"#;
    let config = parse_query_config(json).unwrap();
    assert_eq!(config.order_by.len(), 1);
    assert_eq!(
        config.order_by[0].property_iri,
        "foundation:transactionDate"
    );
    assert_eq!(config.order_by[0].direction, "desc");
    assert_eq!(config.limit, Some(1));
}

#[test]
fn evaluate_query_respects_limit() {
    let mut conn = setup_test_db();
    setup_payment_schema(&mut conn);
    let config = QueryConfig {
        target_class: "foundation:Payment".to_string(),
        filters: vec![],
        order_by: vec![],
        limit: Some(2),
    };
    let results = evaluate_query(&conn, "foundation:Budget_1", &config).unwrap();
    assert_eq!(
        results.len(),
        2,
        "limit=2 must truncate to 2 results, got {:?}",
        results
    );
}

#[test]
fn evaluate_query_respects_order_by_desc() {
    let mut conn = setup_test_db();
    setup_payment_schema(&mut conn);
    let config = QueryConfig {
        target_class: "foundation:Payment".to_string(),
        filters: vec![],
        order_by: vec![QueryOrderBy {
            property_iri: "foundation:transactionDate".to_string(),
            direction: "desc".to_string(),
        }],
        limit: None,
    };
    let results = evaluate_query(&conn, "foundation:Budget_1", &config).unwrap();
    // Payment_3 (Feb 5) > Payment_2 (Jan 20) > Payment_1 (Jan 15)
    assert_eq!(
        results,
        vec![
            "foundation:Payment_3".to_string(),
            "foundation:Payment_2".to_string(),
            "foundation:Payment_1".to_string(),
        ]
    );
}

#[test]
fn evaluate_query_respects_order_by_asc() {
    let mut conn = setup_test_db();
    setup_payment_schema(&mut conn);
    let config = QueryConfig {
        target_class: "foundation:Payment".to_string(),
        filters: vec![],
        order_by: vec![QueryOrderBy {
            property_iri: "foundation:transactionDate".to_string(),
            direction: "asc".to_string(),
        }],
        limit: None,
    };
    let results = evaluate_query(&conn, "foundation:Budget_1", &config).unwrap();
    assert_eq!(
        results,
        vec![
            "foundation:Payment_1".to_string(),
            "foundation:Payment_2".to_string(),
            "foundation:Payment_3".to_string(),
        ]
    );
}

#[test]
fn evaluate_query_combines_order_by_and_limit_for_top_n() {
    // Bug_1777771566070: previousMonthBudget needed orderBy=desc + limit=1 to pick
    // exactly one preceding budget. Without these, it returned all candidates.
    let mut conn = setup_test_db();
    setup_payment_schema(&mut conn);
    let config = QueryConfig {
        target_class: "foundation:Payment".to_string(),
        filters: vec![],
        order_by: vec![QueryOrderBy {
            property_iri: "foundation:transactionDate".to_string(),
            direction: "desc".to_string(),
        }],
        limit: Some(1),
    };
    let results = evaluate_query(&conn, "foundation:Budget_1", &config).unwrap();
    assert_eq!(
        results,
        vec!["foundation:Payment_3".to_string()],
        "must return only the most recent payment"
    );
}

#[test]
fn self_iri_resolves_owner_and_preserves_property_references() {
    let mut conn = setup_test_db();
    setup_payment_schema(&mut conn);
    insert_iri(
        &mut conn,
        "test:message_a",
        "rdf:type",
        "foundation:Payment",
    );
    insert_iri(
        &mut conn,
        "test:message_b",
        "rdf:type",
        "foundation:Payment",
    );
    insert_iri(
        &mut conn,
        "test:message_a",
        "test:conversation",
        "test:owner_a",
    );
    insert_iri(
        &mut conn,
        "test:message_b",
        "test:conversation",
        "test:owner_b",
    );
    insert_literal(
        &mut conn,
        "test:message_a",
        "foundation:transactionDate",
        "2026-01-01",
        "xsd:date",
    );
    insert_literal(
        &mut conn,
        "test:message_b",
        "foundation:transactionDate",
        "2026-01-02",
        "xsd:date",
    );
    insert_iri(
        &mut conn,
        "test:owner_a",
        "test:actual_property",
        "test:owner_b",
    );
    let mut config = QueryConfig {
        target_class: "foundation:Payment".into(),
        filters: vec![QueryFilter {
            property_iri: "test:conversation".into(),
            operator: "eq".into(),
            value: Some("{{self.iri}}".into()),
            value_from: None,
            value_to: None,
        }],
        order_by: vec![QueryOrderBy {
            property_iri: "foundation:transactionDate".into(),
            direction: "desc".into(),
        }],
        limit: Some(1),
    };
    assert_eq!(
        evaluate_query(&conn, "test:owner_a", &config).unwrap(),
        vec!["test:message_a"]
    );
    assert_eq!(
        evaluate_query(&conn, "test:owner_b", &config).unwrap(),
        vec!["test:message_b"]
    );
    config.filters[0].value = Some("{{self.test:actual_property}}".into());
    assert_eq!(
        evaluate_query(&conn, "test:owner_a", &config).unwrap(),
        vec!["test:message_b"]
    );
    assert!(evaluate_query(&conn, "test:owner_b", &config)
        .unwrap()
        .is_empty());
}

#[test]
fn query_snapshot_uses_membership_at_each_change() {
    let mut conn = crate::eavto::test_helpers::setup_test_db();
    let iri = |s: &str, p: &str, o: &str| crate::eavto::Triple::new(s, p, crate::eavto::Object::Iri(o.into()));
    let write = |conn: &mut Connection, facts: &[crate::eavto::Triple]| {
        crate::eavto::store::assert_triples(conn, facts, "fixture").unwrap()
    };
    let related = iri("t:member", "t:owner", "t:a");
    write(&mut conn, &[
        related.clone(),
        iri("t:member", "rdf:type", "t:Entry"),
        iri("t:member", "t:status", "t:Open"),
        iri("t:excluded", "rdf:type", "t:Entry"),
        iri("t:excluded", "t:owner", "t:a"),
        iri("t:excluded", "t:status", "t:Closed"),
        iri("t:other", "rdf:type", "t:Entry"),
        iri("t:other", "t:owner", "t:b"),
        iri("t:other", "t:status", "t:Closed"),
    ]);
    let config = parse_query_config(r#"{
        "targetClass":"t:Entry",
        "filters":[
            {"propertyIri":"t:owner","operator":"eq","value":"{{self.iri}}"},
            {"propertyIri":"t:status","operator":"eq","value":"t:Open"}
        ]
    }"#).unwrap();
    let proof = QuerySnapshot {
        members: evaluate_query(&conn, "t:a", &config).unwrap().into_iter().collect(),
        config,
        owner: "t:a".into(),
        member_predicates: HashSet::from(["t:amount".into()]),
    };
    assert_eq!(proof.members, HashSet::from(["t:member".into()]));
    let before = crate::owl::current_snapshot_tx(&conn).unwrap();
    write(&mut conn, &[iri("t:noise", "rdf:type", "t:Noise")]);
    write(&mut conn, &[iri("t:excluded", "t:status", "t:Archived")]);
    write(&mut conn, &[iri("t:other", "t:status", "t:Open")]);
    assert!(!proof.changed_since(&conn, before).unwrap());
    crate::eavto::store::retract_triples(&mut conn, &[related.clone()], "fixture").unwrap();
    assert!(proof.changed_since(&conn, before).unwrap());
    write(&mut conn, &[related]);
    assert!(proof.changed_since(&conn, before).unwrap(), "the old candidate crossed an eligible removal");
}
