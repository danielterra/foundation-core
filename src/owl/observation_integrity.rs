use crate::eavto::{query, Connection};
use crate::owl::{
    vocabulary::{owl, rdf, rdfs},
    OwlError, Result,
};
use std::collections::{HashSet, VecDeque};

pub struct IntegrityProperty<'a> {
    pub iri: &'a str,
    pub object_property: bool,
}
pub struct IntegrityTarget<'a> {
    pub predicate: &'a str,
    pub range_class: &'a str,
    pub requires_key: bool,
}
pub struct ObservationIntegrityQuery<'a> {
    pub observation_class: &'a str,
    pub characteristic_properties: &'a [IntegrityProperty<'a>],
    pub targets: &'a [IntegrityTarget<'a>],
    pub key_predicate: &'a str,
    pub snapshot_tx: i64,
}

pub struct ObservationIntegrityNoKeyQuery<'a> {
    pub observation_class: &'a str,
    pub characteristic_properties: &'a [IntegrityProperty<'a>],
    pub targets: &'a [IntegrityTarget<'a>],
    pub snapshot_tx: i64,
}

fn values(
    conn: &Connection,
    subject: &str,
    predicate: &str,
    tx: i64,
    limit: usize,
) -> Result<Vec<query::PropertyValueRow>> {
    query::get_property_values_page(conn, subject, predicate, None, limit, tx).map_err(Into::into)
}

pub(crate) fn has_type(conn: &Connection, subject: &str, expected: &str, tx: i64) -> Result<bool> {
    let types = values(conn, subject, rdf::TYPE, tx, 51)?;
    if types.len() > 50 {
        return Err(OwlError::ValidationError(
            "too many type values to validate".into(),
        ));
    }
    Ok(types
        .iter()
        .any(|v| v.object_type == "iri" && v.object.as_deref() == Some(expected)))
}

fn validate_schema(
    conn: &Connection,
    q: &ObservationIntegrityQuery<'_>,
    has_key: bool,
) -> Result<()> {
    if q.observation_class.trim().is_empty()
        || (has_key && q.key_predicate.trim().is_empty())
        || (!has_key && q.targets.iter().any(|t| t.requires_key))
        || q.targets.is_empty()
        || q.targets.len() > 8
        || q.characteristic_properties.is_empty()
        || q.characteristic_properties.len() > 50
    {
        return Err(OwlError::ValidationError(
            "invalid integrity schema specification".into(),
        ));
    }
    if !has_type(conn, q.observation_class, owl::CLASS, q.snapshot_tx)? {
        return Err(OwlError::ValidationError(
            "observation class schema missing".into(),
        ));
    }
    let mut seen = HashSet::new();
    for p in q.characteristic_properties {
        if p.iri.trim().is_empty()
            || !seen.insert(p.iri)
            || !has_type(
                conn,
                p.iri,
                if p.object_property {
                    owl::OBJECT_PROPERTY
                } else {
                    owl::DATATYPE_PROPERTY
                },
                q.snapshot_tx,
            )?
        {
            return Err(OwlError::ValidationError(
                "characteristic property schema invalid".into(),
            ));
        }
    }
    if has_key
        && !q
            .characteristic_properties
            .iter()
            .any(|p| p.iri == q.key_predicate && !p.object_property)
    {
        return Err(OwlError::ValidationError(
            "key property schema invalid".into(),
        ));
    }
    let key_ranges = if has_key {
        values(conn, q.key_predicate, rdfs::RANGE, q.snapshot_tx, 2)?
    } else {
        Vec::new()
    };
    if has_key
        && (key_ranges.len() != 1
            || key_ranges[0].object_type != "iri"
            || key_ranges[0].object.as_deref() != Some("xsd:string"))
    {
        return Err(OwlError::ValidationError("key range schema invalid".into()));
    }
    let mut targets = HashSet::new();
    for target in q.targets {
        if !targets.insert(target.predicate)
            || !q
                .characteristic_properties
                .iter()
                .any(|p| p.iri == target.predicate && p.object_property)
            || !has_type(conn, target.range_class, owl::CLASS, q.snapshot_tx)?
        {
            return Err(OwlError::ValidationError("target schema invalid".into()));
        }
        let ranges = values(conn, target.predicate, rdfs::RANGE, q.snapshot_tx, 2)?;
        if ranges.len() != 1
            || ranges[0].object_type != "iri"
            || ranges[0].object.as_deref() != Some(target.range_class)
        {
            return Err(OwlError::ValidationError(
                "target range schema invalid".into(),
            ));
        }
    }
    Ok(())
}

pub(crate) fn subclasses(conn: &Connection, root: &str, tx: i64) -> Result<Vec<String>> {
    let mut queue = VecDeque::from([root.to_string()]);
    let mut seen = HashSet::new();
    while let Some(class) = queue.pop_front() {
        if !seen.insert(class.clone()) {
            continue;
        }
        if seen.len() > 256 {
            return Err(OwlError::ValidationError(
                "class hierarchy exceeds validation bound".into(),
            ));
        }
        let children =
            query::iri_subjects_as_of_limited(conn, rdfs::SUB_CLASS_OF, &class, tx, 257)?;
        if children.len() > 256 {
            return Err(OwlError::ValidationError(
                "class hierarchy exceeds validation bound".into(),
            ));
        }
        for child in children {
            if !has_type(conn, &child, owl::CLASS, tx)? && !has_type(conn, &child, rdfs::CLASS, tx)?
            {
                return Err(OwlError::ValidationError(
                    "subclass schema is incomplete".into(),
                ));
            }
            queue.push_back(child);
        }
    }
    let mut classes: Vec<_> = seen.into_iter().collect();
    classes.sort();
    Ok(classes)
}

/// Global guard: true means at least one malformed observation. Schema failure
/// is an error; callers must treat both as inconclusive. Requires a read snapshot.
pub fn observation_integrity_as_of(
    conn: &Connection,
    q: &ObservationIntegrityQuery<'_>,
) -> Result<bool> {
    observation_integrity_with_key_policy(conn, q, true, query::IntegrityTargetPolicy::ExactlyOne)
}

pub fn observation_integrity_without_key_as_of(
    conn: &Connection,
    q: &ObservationIntegrityNoKeyQuery<'_>,
) -> Result<bool> {
    let legacy = ObservationIntegrityQuery {
        observation_class: q.observation_class,
        characteristic_properties: q.characteristic_properties,
        targets: q.targets,
        key_predicate: "",
        snapshot_tx: q.snapshot_tx,
    };
    observation_integrity_with_key_policy(
        conn,
        &legacy,
        false,
        query::IntegrityTargetPolicy::ExactlyOne,
    )
}

pub fn observation_integrity_all_required_without_key_as_of(
    conn: &Connection,
    q: &ObservationIntegrityNoKeyQuery<'_>,
) -> Result<bool> {
    let legacy = ObservationIntegrityQuery {
        observation_class: q.observation_class,
        characteristic_properties: q.characteristic_properties,
        targets: q.targets,
        key_predicate: "",
        snapshot_tx: q.snapshot_tx,
    };
    observation_integrity_with_key_policy(
        conn,
        &legacy,
        false,
        query::IntegrityTargetPolicy::AllRequired,
    )
}

pub fn observation_integrity_all_required_as_of(
    conn: &Connection,
    q: &ObservationIntegrityQuery<'_>,
) -> Result<bool> {
    observation_integrity_with_key_policy(conn, q, true, query::IntegrityTargetPolicy::AllRequired)
}

fn observation_integrity_with_key_policy(
    conn: &Connection,
    q: &ObservationIntegrityQuery<'_>,
    has_key: bool,
    policy: query::IntegrityTargetPolicy,
) -> Result<bool> {
    if conn.is_autocommit()
        || q.snapshot_tx < 0
        || q.snapshot_tx > query::current_snapshot_tx(conn)?
    {
        return Err(OwlError::ValidationError(
            "integrity requires a valid snapshot transaction".into(),
        ));
    }
    validate_schema(conn, q, has_key)?;
    let predicates: Vec<String> = q
        .characteristic_properties
        .iter()
        .map(|p| p.iri.to_string())
        .collect();
    let observation_types = subclasses(conn, q.observation_class, q.snapshot_tx)?;
    let target_types: Vec<Vec<String>> = q
        .targets
        .iter()
        .map(|t| subclasses(conn, t.range_class, q.snapshot_tx))
        .collect::<Result<_>>()?;
    let targets: Vec<_> = q
        .targets
        .iter()
        .zip(target_types.iter())
        .map(|(t, types)| query::IntegrityBatchTarget {
            predicate: t.predicate,
            accepted_types: types,
            requires_key: t.requires_key,
        })
        .collect();
    let batch = query::IntegrityBatchQuery {
        type_predicate: rdf::TYPE,
        observation_types: &observation_types,
        characteristic_predicates: &predicates,
        targets: &targets,
        key_predicate: q.key_predicate,
        snapshot_tx: q.snapshot_tx,
    };
    match (has_key, policy) {
        (true, query::IntegrityTargetPolicy::ExactlyOne) => {
            query::any_malformed_integrity_candidate(conn, &batch)
        }
        (false, query::IntegrityTargetPolicy::ExactlyOne) => {
            query::any_malformed_integrity_candidate_without_key(conn, &batch)
        }
        (has_key, query::IntegrityTargetPolicy::AllRequired) => {
            query::any_malformed_integrity_candidate_all_required(conn, &batch, has_key)
        }
    }
    .map_err(Into::into)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eavto::{store, test_helpers::setup_test_db, Object, Triple};

    #[test]
    fn no_key_gate_checks_orphans_and_preserves_legacy_policy() {
        let mut c = setup();
        store::assert_triples(
            &mut c,
            &[
                iri("t:target", rdf::TYPE, "t:Conversation"),
                iri("t:obs", rdf::TYPE, "t:Observation"),
                iri("t:obs", "t:conversation", "t:target"),
            ],
            "test",
        )
        .unwrap();
        let properties = [
            IntegrityProperty {
                iri: "t:conversation",
                object_property: true,
            },
            IntegrityProperty {
                iri: "t:value",
                object_property: false,
            },
        ];
        let targets = [IntegrityTarget {
            predicate: "t:conversation",
            range_class: "t:Conversation",
            requires_key: false,
        }];
        let tx = query::current_snapshot_tx(&c).unwrap();
        c.execute_batch("BEGIN").unwrap();
        let no_key = ObservationIntegrityNoKeyQuery {
            observation_class: "t:Observation",
            characteristic_properties: &properties,
            targets: &targets,
            snapshot_tx: tx,
        };
        assert!(!observation_integrity_without_key_as_of(&c, &no_key).unwrap());
        c.execute_batch("ROLLBACK").unwrap();
        store::assert_triples(
            &mut c,
            &[iri("t:orphan", rdf::TYPE, "t:Observation")],
            "test",
        )
        .unwrap();
        let tx = query::current_snapshot_tx(&c).unwrap();
        c.execute_batch("BEGIN").unwrap();
        let no_key = ObservationIntegrityNoKeyQuery {
            observation_class: "t:Observation",
            characteristic_properties: &properties,
            targets: &targets,
            snapshot_tx: tx,
        };
        assert!(observation_integrity_without_key_as_of(&c, &no_key).unwrap());
        c.execute_batch("ROLLBACK").unwrap();
    }
    #[test]
    fn all_required_rejects_missing_multiple_and_orphan() {
        let mut c = setup();
        let properties = [
            IntegrityProperty {
                iri: "t:conversation",
                object_property: true,
            },
            IntegrityProperty {
                iri: "t:identity",
                object_property: true,
            },
        ];
        let targets = [
            IntegrityTarget {
                predicate: "t:conversation",
                range_class: "t:Conversation",
                requires_key: false,
            },
            IntegrityTarget {
                predicate: "t:identity",
                range_class: "t:Identity",
                requires_key: false,
            },
        ];
        store::assert_triples(
            &mut c,
            &[
                iri("t:c", rdf::TYPE, "t:Conversation"),
                iri("t:i", rdf::TYPE, "t:Identity"),
                iri("t:obs", rdf::TYPE, "t:Observation"),
                iri("t:obs", "t:conversation", "t:c"),
                iri("t:obs", "t:identity", "t:i"),
            ],
            "test",
        )
        .unwrap();
        let tx = query::current_snapshot_tx(&c).unwrap();
        c.execute_batch("BEGIN").unwrap();
        let q = ObservationIntegrityNoKeyQuery {
            observation_class: "t:Observation",
            characteristic_properties: &properties,
            targets: &targets,
            snapshot_tx: tx,
        };
        assert!(!observation_integrity_all_required_without_key_as_of(&c, &q).unwrap());
        assert!(observation_integrity_without_key_as_of(&c, &q).unwrap());
        c.execute_batch("ROLLBACK").unwrap();
        store::retract_triples(&mut c, &[iri("t:obs", "t:identity", "t:i")], "test").unwrap();
        let tx = query::current_snapshot_tx(&c).unwrap();
        c.execute_batch("BEGIN").unwrap();
        let q = ObservationIntegrityNoKeyQuery {
            observation_class: "t:Observation",
            characteristic_properties: &properties,
            targets: &targets,
            snapshot_tx: tx,
        };
        assert!(observation_integrity_all_required_without_key_as_of(&c, &q).unwrap());
        c.execute_batch("ROLLBACK").unwrap();
    }
    #[test]
    fn all_required_rejects_two_values_for_one_relation() {
        let mut c = setup();
        let properties = [
            IntegrityProperty {
                iri: "t:conversation",
                object_property: true,
            },
            IntegrityProperty {
                iri: "t:identity",
                object_property: true,
            },
        ];
        let targets = [
            IntegrityTarget {
                predicate: "t:conversation",
                range_class: "t:Conversation",
                requires_key: false,
            },
            IntegrityTarget {
                predicate: "t:identity",
                range_class: "t:Identity",
                requires_key: false,
            },
        ];
        store::assert_triples(
            &mut c,
            &[
                iri("t:c", rdf::TYPE, "t:Conversation"),
                iri("t:i1", rdf::TYPE, "t:Identity"),
                iri("t:i2", rdf::TYPE, "t:Identity"),
                iri("t:obs", rdf::TYPE, "t:Observation"),
                iri("t:obs", "t:conversation", "t:c"),
                iri("t:obs", "t:identity", "t:i1"),
                iri("t:obs", "t:identity", "t:i2"),
            ],
            "test",
        )
        .unwrap();
        let tx = query::current_snapshot_tx(&c).unwrap();
        c.execute_batch("BEGIN").unwrap();
        let q = ObservationIntegrityNoKeyQuery {
            observation_class: "t:Observation",
            characteristic_properties: &properties,
            targets: &targets,
            snapshot_tx: tx,
        };
        assert!(observation_integrity_all_required_without_key_as_of(&c, &q).unwrap());
        c.execute_batch("ROLLBACK").unwrap();
    }

    #[test]
    fn integrity_and_keyed_aggregation_share_one_snapshot() {
        let mut c = setup();
        store::assert_triples(
            &mut c,
            &[
                iri("t:obs", rdf::TYPE, "t:Observation"),
                iri("t:obs", "t:session", "t:target"),
                lit("t:obs", "t:key", "key"),
                lit("t:obs", "t:source", "profile"),
                lit("t:obs", "t:value", "known"),
                Triple::new("t:obs", "t:time", Object::Integer(42)),
                iri("t:target", rdf::TYPE, "t:Session"),
            ],
            "test",
        )
        .unwrap();
        c.execute_batch("BEGIN").unwrap();
        let tx = query::current_snapshot_tx(&c).unwrap();
        assert!(!check(&c, tx).unwrap());
        let request = query::ObservationAggregateQuery {
            target_predicate: "t:session",
            other_target_predicates: &["t:conversation", "t:identity"],
            target_iri: "t:target",
            source_predicate: "t:source",
            source: "profile",
            value_predicate: "t:value",
            timestamp_predicate: "t:time",
            source_key: Some(("t:key", "key")),
            snapshot_tx: tx,
        };
        let results = query::aggregate_observations_batch_isolated_as_of(&c, &[request]).unwrap();
        assert_eq!(results[0].as_ref().unwrap().values_at_max, vec!["known"]);
        c.execute_batch("ROLLBACK").unwrap();
    }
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
    fn schema(c: &mut Connection) {
        let mut v = vec![
            iri("t:Observation", rdf::TYPE, owl::CLASS),
            iri("t:Session", rdf::TYPE, owl::CLASS),
            iri("t:Conversation", rdf::TYPE, owl::CLASS),
            iri("t:Identity", rdf::TYPE, owl::CLASS),
            iri("t:key", rdf::TYPE, owl::DATATYPE_PROPERTY),
            iri("t:key", rdfs::RANGE, "xsd:string"),
            iri("t:value", rdf::TYPE, owl::DATATYPE_PROPERTY),
        ];
        for (p, class) in [
            ("t:session", "t:Session"),
            ("t:conversation", "t:Conversation"),
            ("t:identity", "t:Identity"),
        ] {
            v.push(iri(p, rdf::TYPE, owl::OBJECT_PROPERTY));
            v.push(iri(p, rdfs::RANGE, class));
        }
        store::assert_triples(c, &v, "test").unwrap();
    }
    fn setup() -> Connection {
        let mut c = setup_test_db();
        c.execute_batch("CREATE INDEX idx_cur_pos ON triples(predicate,object,object_value) WHERE is_current=1 AND retracted=0; CREATE INDEX idx_cur_spo ON triples(subject,predicate) WHERE is_current=1 AND retracted=0; CREATE INDEX idx_pos ON triples(predicate,object,object_value,subject,tx,origin_id)").unwrap();
        schema(&mut c);
        c
    }
    fn check(c: &Connection, tx: i64) -> Result<bool> {
        let properties = [
            IntegrityProperty {
                iri: "t:session",
                object_property: true,
            },
            IntegrityProperty {
                iri: "t:conversation",
                object_property: true,
            },
            IntegrityProperty {
                iri: "t:identity",
                object_property: true,
            },
            IntegrityProperty {
                iri: "t:key",
                object_property: false,
            },
            IntegrityProperty {
                iri: "t:value",
                object_property: false,
            },
        ];
        let targets = [
            IntegrityTarget {
                predicate: "t:session",
                range_class: "t:Session",
                requires_key: true,
            },
            IntegrityTarget {
                predicate: "t:conversation",
                range_class: "t:Conversation",
                requires_key: false,
            },
            IntegrityTarget {
                predicate: "t:identity",
                range_class: "t:Identity",
                requires_key: false,
            },
        ];
        observation_integrity_as_of(
            c,
            &ObservationIntegrityQuery {
                observation_class: "t:Observation",
                characteristic_properties: &properties,
                targets: &targets,
                key_predicate: "t:key",
                snapshot_tx: tx,
            },
        )
    }
    fn test_snapshot(c: &Connection) -> Result<bool> {
        c.execute_batch("BEGIN").unwrap();
        let tx = query::current_snapshot_tx(c).unwrap();
        let out = check(c, tx);
        c.execute_batch("ROLLBACK").unwrap();
        out
    }
    #[test]
    fn missing_schema_and_orphan_fail_closed() {
        let mut c = setup();
        assert!(!test_snapshot(&c).unwrap());
        store::assert_triples(&mut c, &[lit("t:orphan", "t:value", "hello")], "test").unwrap();
        assert!(test_snapshot(&c).unwrap());
        store::retract_triples(&mut c, &[lit("t:orphan", "t:value", "hello")], "test").unwrap();
        store::retract_triples(
            &mut c,
            &[iri("t:key", rdf::TYPE, owl::DATATYPE_PROPERTY)],
            "test",
        )
        .unwrap();
        assert!(test_snapshot(&c).is_err());
    }
    #[test]
    fn target_types_subclasses_multiple_targets_and_keys() {
        let mut c = setup();
        store::assert_triples(
            &mut c,
            &[
                iri("t:obs", rdf::TYPE, "t:Observation"),
                iri("t:obs", "t:session", "t:target"),
                lit("t:obs", "t:key", "key"),
                iri("t:target", rdf::TYPE, "t:Session"),
            ],
            "test",
        )
        .unwrap();
        assert!(!test_snapshot(&c).unwrap());
        store::assert_triples(
            &mut c,
            &[
                iri("t:SubSession", rdf::TYPE, owl::CLASS),
                iri("t:SubSession", rdfs::SUB_CLASS_OF, "t:Session"),
                iri("t:target", rdf::TYPE, "t:SubSession"),
                iri("t:target", rdf::TYPE, "t:Other"),
            ],
            "test",
        )
        .unwrap();
        assert!(!test_snapshot(&c).unwrap());
        store::assert_triples(&mut c, &[iri("t:target", rdf::TYPE, "t:Wrong")], "test").unwrap();
        assert!(test_snapshot(&c).unwrap());
        store::assert_triples(
            &mut c,
            &[
                iri("t:target", rdf::TYPE, "t:Session"),
                iri("t:other", rdf::TYPE, "t:Conversation"),
                iri("t:obs", "t:conversation", "t:other"),
            ],
            "test",
        )
        .unwrap();
        assert!(test_snapshot(&c).unwrap());
        store::retract_triples(
            &mut c,
            &[
                iri("t:obs", "t:conversation", "t:other"),
                iri("t:obs", "t:key", "unused"),
            ],
            "test",
        )
        .unwrap();
        store::retract_triples(&mut c, &[iri("t:target", rdf::TYPE, "t:Session")], "test").unwrap();
        assert!(test_snapshot(&c).unwrap());
    }
    #[test]
    fn hierarchy_cycles_fail_closed_and_subclass_observations_are_detected() {
        let mut c = setup();
        store::assert_triples(
            &mut c,
            &[
                iri("t:SubObservation", rdf::TYPE, owl::CLASS),
                iri("t:SubObservation", rdfs::SUB_CLASS_OF, "t:Observation"),
                iri("t:obs", rdf::TYPE, "t:SubObservation"),
            ],
            "test",
        )
        .unwrap();
        assert!(test_snapshot(&c).unwrap());
        store::assert_triples(
            &mut c,
            &[
                iri("t:SessionSub", rdf::TYPE, owl::CLASS),
                iri("t:SessionSub", rdfs::SUB_CLASS_OF, "t:Loop"),
                iri("t:Loop", rdf::TYPE, owl::CLASS),
                iri("t:Loop", rdfs::SUB_CLASS_OF, "t:SessionSub"),
                iri("t:target", rdf::TYPE, "t:SessionSub"),
                iri("t:obs", "t:session", "t:target"),
                lit("t:obs", "t:key", "key"),
            ],
            "test",
        )
        .unwrap();
        assert!(test_snapshot(&c).unwrap());
    }
    #[test]
    fn fixed_snapshot_stays_consistent_during_concurrent_write() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("integrity.sqlite");
        let mut writer = crate::eavto::initialize_db(&path).unwrap();
        schema(&mut writer);
        let reader = Connection::open(path).unwrap();
        crate::eavto::snapshot::with_read_snapshot(&reader, |conn, tx| {
            assert!(!check(conn, tx).map_err(|e| e.to_string())?);
            store::assert_triples(
                &mut writer,
                &[lit("t:orphan", "t:value", "unattributed")],
                "test",
            )
            .unwrap();
            assert!(!check(conn, tx).map_err(|e| e.to_string())?);
            Ok(())
        })
        .unwrap();
        crate::eavto::snapshot::with_read_snapshot(&reader, |conn, tx| {
            assert!(check(conn, tx).unwrap());
            Ok(())
        })
        .unwrap();
    }
    #[test]
    fn key_cardinality_target_range_and_absent_type_fail_closed() {
        let mut c = setup();
        store::assert_triples(
            &mut c,
            &[
                iri("t:obs", rdf::TYPE, "t:Observation"),
                iri("t:obs", "t:session", "t:target"),
                iri("t:target", rdf::TYPE, "t:Session"),
            ],
            "test",
        )
        .unwrap();
        assert!(test_snapshot(&c).unwrap());
        store::assert_triples(
            &mut c,
            &[lit("t:obs", "t:key", "one"), lit("t:obs", "t:key", "two")],
            "test",
        )
        .unwrap();
        assert!(test_snapshot(&c).unwrap());
        store::assert_triples(&mut c, &[lit("t:obs", "t:key", "one")], "test").unwrap();
        assert!(!test_snapshot(&c).unwrap());
        store::retract_triples(
            &mut c,
            &[iri("t:session", rdfs::RANGE, "t:Session")],
            "test",
        )
        .unwrap();
        assert!(test_snapshot(&c).is_err());
    }
    #[test]
    fn historical_snapshot_preserves_prior_target_type() {
        let mut c = setup();
        store::assert_triples(
            &mut c,
            &[
                iri("t:obs", rdf::TYPE, "t:Observation"),
                iri("t:obs", "t:session", "t:target"),
                lit("t:obs", "t:key", "one"),
                iri("t:target", rdf::TYPE, "t:Session"),
            ],
            "test",
        )
        .unwrap();
        let old = query::current_snapshot_tx(&c).unwrap();
        store::retract_triples(&mut c, &[iri("t:target", rdf::TYPE, "t:Session")], "test").unwrap();
        let now = query::current_snapshot_tx(&c).unwrap();
        c.execute_batch("BEGIN").unwrap();
        assert!(!check(&c, old).unwrap());
        assert!(check(&c, now).unwrap());
        c.execute_batch("ROLLBACK").unwrap();
    }
    #[test]
    fn too_many_subclasses_fail_closed() {
        let mut c = setup();
        let mut triples = Vec::new();
        for i in 0..257 {
            let child = format!("t:Child-{i}");
            triples.push(iri(&child, rdf::TYPE, owl::CLASS));
            triples.push(iri(&child, rdfs::SUB_CLASS_OF, "t:Observation"));
        }
        store::assert_triples(&mut c, &triples, "test").unwrap();
        let err = test_snapshot(&c).unwrap_err().to_string();
        assert!(err.contains("hierarchy exceeds"), "{err}");
    }
    #[test]
    fn missing_required_indexes_fail_closed() {
        for index in ["idx_cur_pos", "idx_cur_spo", "idx_pos", "idx_spr"] {
            let c = setup();
            c.execute_batch(&format!("DROP INDEX {index}")).unwrap();
            let result = test_snapshot(&c);
            assert!(result.is_err(), "missing {index} unexpectedly accepted");
        }
    }
    #[test]
    fn benchmark_valid_observations_with_unrelated_facts() {
        let mut c = setup();
        let mut data = vec![iri("t:session-target", rdf::TYPE, "t:Session")];
        for i in 0..10_000 {
            let s = format!("t:observation-{i}");
            data.push(iri(&s, rdf::TYPE, "t:Observation"));
            data.push(iri(&s, "t:session", "t:session-target"));
            data.push(lit(&s, "t:key", &format!("key-{i}")));
        }
        for i in 0..10_000 {
            data.push(iri(&format!("t:unrelated-{i}"), rdf::TYPE, "t:Other"));
        }
        store::assert_triples(&mut c, &data, "test").unwrap();
        let start = std::time::Instant::now();
        assert!(!test_snapshot(&c).unwrap());
        eprintln!(
            "10,000 valid observations / 10,000 unrelated facts: {:?}",
            start.elapsed()
        );
    }
}
