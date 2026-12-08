use crate::eavto::{query, Connection, Object};
use crate::owl::cardinality::{self, PropertyCardinalityContext};
use crate::owl::vocabulary::{owl, rdf, rdfs};
use crate::owl::{PropertyType, Result};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, OnceLock};

const CACHE_CAPACITY: usize = 100;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct CacheKey {
    database_identity: String,
    generation: i64,
    revision: String,
    classes: Vec<String>,
    properties: Vec<String>,
}

#[derive(Clone)]
pub(crate) struct PropertySchema {
    pub exists: bool,
    pub property_type: Option<PropertyType>,
    pub domains: Vec<String>,
    pub ranges: Vec<String>,
    pub first_range: Option<String>,
    pub derived_reason: Option<&'static str>,
    pub one_of_values: Option<Vec<String>>,
}

pub(crate) struct ValidationSchemaSnapshot {
    pub class_scope: HashSet<String>,
    pub class_ancestors: HashMap<String, HashSet<String>>,
    pub properties: HashMap<String, PropertySchema>,
    pub cardinality: PropertyCardinalityContext,
}

static CACHE: OnceLock<Mutex<VecDeque<(CacheKey, Arc<ValidationSchemaSnapshot>)>>> =
    OnceLock::new();

/// Return validation-only schema metadata shared by `add_property` and
/// `add_properties`. The cache is bounded and keyed by the database's persistent
/// identity, transactional schema generation, and normalized class/property set.
pub(crate) fn snapshot(
    conn: &Connection,
    class_iris: &[String],
    property_iris: &[String],
) -> Result<Arc<ValidationSchemaSnapshot>> {
    let (database_identity, generation, revision) = schema_epoch(conn)?;
    let mut classes = class_iris.to_vec();
    let mut seen_classes = HashSet::new();
    classes.retain(|class_iri| seen_classes.insert(class_iri.clone()));
    let mut properties = property_iris.to_vec();
    properties.sort();
    properties.dedup();
    let key = CacheKey {
        database_identity,
        generation,
        revision,
        classes: classes.clone(),
        properties: properties.clone(),
    };

    if let Some(snapshot) = cache().lock().ok().and_then(|mut entries| {
        entries.retain(|(candidate, _)| {
            candidate.database_identity != key.database_identity
                || candidate.generation == key.generation
        });
        get_lru(&mut entries, &key)
    }) {
        return Ok(snapshot);
    }

    let snapshot = Arc::new(load_snapshot(conn, &classes, &properties)?);
    if let Ok(mut entries) = cache().lock() {
        insert_lru(&mut entries, key, snapshot.clone());
    }
    Ok(snapshot)
}

fn cache() -> &'static Mutex<VecDeque<(CacheKey, Arc<ValidationSchemaSnapshot>)>> {
    CACHE.get_or_init(|| Mutex::new(VecDeque::with_capacity(CACHE_CAPACITY)))
}

fn get_lru(
    entries: &mut VecDeque<(CacheKey, Arc<ValidationSchemaSnapshot>)>,
    key: &CacheKey,
) -> Option<Arc<ValidationSchemaSnapshot>> {
    let index = entries.iter().position(|(candidate, _)| candidate == key)?;
    let entry = entries.remove(index)?;
    let snapshot = entry.1.clone();
    entries.push_front(entry);
    Some(snapshot)
}

fn insert_lru(
    entries: &mut VecDeque<(CacheKey, Arc<ValidationSchemaSnapshot>)>,
    key: CacheKey,
    snapshot: Arc<ValidationSchemaSnapshot>,
) {
    if let Some(index) = entries.iter().position(|(candidate, _)| candidate == &key) {
        entries.remove(index);
    }
    entries.push_front((key, snapshot));
    while entries.len() > CACHE_CAPACITY {
        entries.pop_back();
    }
}

fn schema_epoch(conn: &Connection) -> Result<(String, i64, String)> {
    match conn.query_row(
        "SELECT database_identity, generation, revision FROM owl_validation_schema_state WHERE id = 1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    ) {
        Ok(epoch) => Ok(epoch),
        Err(error) if error.to_string().contains("no such table") => {
            install_schema_generation(conn)?;
            conn.query_row(
                "SELECT database_identity, generation, revision FROM owl_validation_schema_state WHERE id = 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .map_err(|error| crate::owl::OwlError::DatabaseError(error.to_string()))
        }
        Err(error) => Err(crate::owl::OwlError::DatabaseError(error.to_string())),
    }
}

/// Install narrow schema-change triggers lazily so existing databases are
/// upgraded on first OWL validation without coupling the generic EAVTO writer
/// to ontology predicates. Trigger updates are part of the source write TX.
fn install_schema_generation(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS owl_validation_schema_state (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            database_identity TEXT NOT NULL,
            generation INTEGER NOT NULL DEFAULT 0,
            revision TEXT NOT NULL
        );
        INSERT OR IGNORE INTO owl_validation_schema_state (id, database_identity, generation, revision)
        SELECT 1, lower(hex(randomblob(16))), 0, lower(hex(randomblob(16)));

        CREATE TRIGGER IF NOT EXISTS owl_validation_schema_insert
        AFTER INSERT ON triples
        WHEN NEW.predicate IN (
            'rdfs:domain', 'rdfs:range', 'rdfs:subClassOf', 'owl:oneOf',
            'owl:onProperty', 'owl:cardinality', 'owl:minCardinality',
            'owl:maxCardinality', 'rdf:first', 'rdf:rest',
            'foundation:formula', 'foundation:aggregation', 'foundation:queryConfig'
        ) OR (
            NEW.predicate = 'rdf:type' AND NEW.object_type = 'iri' AND NEW.object IN (
                'owl:Class', 'rdfs:Class', 'owl:ObjectProperty',
                'owl:DatatypeProperty', 'owl:AnnotationProperty', 'rdf:Property'
            )
        )
        BEGIN
            UPDATE owl_validation_schema_state SET generation = generation + 1, revision = lower(hex(randomblob(16))) WHERE id = 1;
        END;

        CREATE TRIGGER IF NOT EXISTS owl_validation_schema_update
        AFTER UPDATE ON triples
        WHEN OLD.predicate IN (
            'rdfs:domain', 'rdfs:range', 'rdfs:subClassOf', 'owl:oneOf',
            'owl:onProperty', 'owl:cardinality', 'owl:minCardinality',
            'owl:maxCardinality', 'rdf:first', 'rdf:rest',
            'foundation:formula', 'foundation:aggregation', 'foundation:queryConfig'
        ) OR NEW.predicate IN (
            'rdfs:domain', 'rdfs:range', 'rdfs:subClassOf', 'owl:oneOf',
            'owl:onProperty', 'owl:cardinality', 'owl:minCardinality',
            'owl:maxCardinality', 'rdf:first', 'rdf:rest',
            'foundation:formula', 'foundation:aggregation', 'foundation:queryConfig'
        ) OR (
            OLD.predicate = 'rdf:type' AND OLD.object_type = 'iri' AND OLD.object IN (
                'owl:Class', 'rdfs:Class', 'owl:ObjectProperty',
                'owl:DatatypeProperty', 'owl:AnnotationProperty', 'rdf:Property'
            )
        ) OR (
            NEW.predicate = 'rdf:type' AND NEW.object_type = 'iri' AND NEW.object IN (
                'owl:Class', 'rdfs:Class', 'owl:ObjectProperty',
                'owl:DatatypeProperty', 'owl:AnnotationProperty', 'rdf:Property'
            )
        )
        BEGIN
            UPDATE owl_validation_schema_state SET generation = generation + 1, revision = lower(hex(randomblob(16))) WHERE id = 1;
        END;

        CREATE TRIGGER IF NOT EXISTS owl_validation_schema_delete
        AFTER DELETE ON triples
        WHEN OLD.predicate IN (
            'rdfs:domain', 'rdfs:range', 'rdfs:subClassOf', 'owl:oneOf',
            'owl:onProperty', 'owl:cardinality', 'owl:minCardinality',
            'owl:maxCardinality', 'rdf:first', 'rdf:rest',
            'foundation:formula', 'foundation:aggregation', 'foundation:queryConfig'
        ) OR (
            OLD.predicate = 'rdf:type' AND OLD.object_type = 'iri' AND OLD.object IN (
                'owl:Class', 'rdfs:Class', 'owl:ObjectProperty',
                'owl:DatatypeProperty', 'owl:AnnotationProperty', 'rdf:Property'
            )
        )
        BEGIN
            UPDATE owl_validation_schema_state SET generation = generation + 1, revision = lower(hex(randomblob(16))) WHERE id = 1;
        END;
        "#,
    )
    .map_err(|error| crate::owl::OwlError::DatabaseError(error.to_string()))?;
    Ok(())
}

fn load_snapshot(
    conn: &Connection,
    classes: &[String],
    properties: &[String],
) -> Result<ValidationSchemaSnapshot> {
    let class_scope = load_class_scope(conn, classes)?;
    let mut property_schemas = HashMap::with_capacity(properties.len());
    let mut range_classes = Vec::new();
    for property in properties {
        let schema = load_property_schema(conn, property)?;
        if let Some(range) = schema
            .ranges
            .first()
            .filter(|range| range.as_str() != "owl:Thing")
        {
            range_classes.push(range.clone());
        }
        property_schemas.insert(property.clone(), schema);
    }

    let mut hierarchy_roots = classes.to_vec();
    hierarchy_roots.extend(range_classes);
    hierarchy_roots.sort();
    hierarchy_roots.dedup();
    let mut class_ancestors = HashMap::new();
    for root in hierarchy_roots {
        class_ancestors.insert(root.clone(), load_class_ancestors(conn, &root)?);
    }
    let cardinality =
        cardinality::prepare_property_cardinality_context_for_classes(conn, classes, properties)?;

    Ok(ValidationSchemaSnapshot {
        class_scope,
        class_ancestors,
        properties: property_schemas,
        cardinality,
    })
}

fn load_class_scope(conn: &Connection, classes: &[String]) -> Result<HashSet<String>> {
    let mut scope = HashSet::new();
    let mut pending = classes.to_vec();
    while let Some(class_iri) = pending.pop() {
        if !scope.insert(class_iri.clone()) {
            continue;
        }
        for triple in query::get_by_entity_predicate(conn, &class_iri, rdfs::SUB_CLASS_OF)?.triples
        {
            let parent = match &triple.object {
                Object::Iri(parent) | Object::Blank(parent) => Some(parent.as_str()),
                _ => None,
            };
            if let Some(parent) = parent {
                if parent != owl::THING && parent != "rdfs:Resource" {
                    pending.push(parent.to_string());
                }
            }
        }
    }
    Ok(scope)
}

fn load_class_ancestors(conn: &Connection, class_iri: &str) -> Result<HashSet<String>> {
    let mut ancestors = HashSet::new();
    let mut pending = vec![class_iri.to_string()];
    while let Some(current) = pending.pop() {
        if !ancestors.insert(current.clone()) {
            continue;
        }
        for triple in query::get_by_entity_predicate(conn, &current, rdfs::SUB_CLASS_OF)?.triples {
            let parent = match &triple.object {
                Object::Iri(parent) | Object::Blank(parent) => Some(parent.as_str()),
                _ => None,
            };
            if let Some(parent) = parent {
                pending.push(parent.to_string());
            }
        }
    }
    Ok(ancestors)
}

fn load_property_schema(conn: &Connection, property: &str) -> Result<PropertySchema> {
    let triples = query::get_by_entity(conn, property)?.triples;
    let types: Vec<&str> = triples
        .iter()
        .filter(|triple| triple.predicate == rdf::TYPE)
        .filter_map(|triple| triple.object.as_iri())
        .collect();
    let mut domains: Vec<String> = triples
        .iter()
        .filter(|triple| triple.predicate == rdfs::DOMAIN)
        .filter_map(|triple| triple.object.as_iri().map(str::to_string))
        .collect();
    let mut ranges: Vec<String> = triples
        .iter()
        .filter(|triple| triple.predicate == rdfs::RANGE)
        .filter_map(|triple| triple.object.as_iri().map(str::to_string))
        .collect();
    domains.dedup();
    ranges.dedup();

    let mut property_type = if types.is_empty() {
        None
    } else {
        Some(PropertyType::RdfProperty)
    };
    for type_iri in &types {
        match *type_iri {
            iri if iri == owl::OBJECT_PROPERTY => {
                property_type = Some(PropertyType::ObjectProperty)
            }
            iri if iri == owl::DATATYPE_PROPERTY => {
                property_type = Some(PropertyType::DatatypeProperty)
            }
            iri if iri == owl::ANNOTATION_PROPERTY => {
                property_type = Some(PropertyType::AnnotationProperty)
            }
            iri if iri == "rdf:Property" => property_type = Some(PropertyType::RdfProperty),
            _ => {}
        }
    }
    if property_type == Some(PropertyType::RdfProperty)
        && ranges.iter().any(|range| {
            !range.starts_with("xsd:") && range != "rdfs:Literal" && range != "rdf:langString"
        })
    {
        property_type = Some(PropertyType::ObjectProperty);
    }

    let derived_reason = if triples
        .iter()
        .any(|triple| triple.predicate == "foundation:formula")
    {
        Some("calculated via a formula")
    } else if triples
        .iter()
        .any(|triple| triple.predicate == "foundation:aggregation")
    {
        Some("calculated via an aggregation")
    } else if triples
        .iter()
        .any(|triple| triple.predicate == "foundation:queryConfig")
    {
        Some("a query property")
    } else {
        None
    };

    let mut one_of_values = None;
    if let Some(range_class) = ranges.first() {
        if let Some(head) = query::get_by_entity_predicate(conn, range_class, owl::ONE_OF)?
            .triples
            .first()
            .and_then(|triple| triple.object.as_iri())
        {
            one_of_values = Some(crate::owl::Class::parse_rdf_list(conn, head)?);
        }
    }

    let first_range = query::get_by_entity_predicate(conn, property, rdfs::RANGE)?
        .triples
        .first()
        .and_then(|triple| triple.object.as_iri().map(str::to_string));

    Ok(PropertySchema {
        exists: !types.is_empty(),
        property_type,
        domains,
        ranges,
        first_range,
        derived_reason,
        one_of_values,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eavto::{store, test_helpers::setup_test_db, Triple};

    #[test]
    fn schema_generation_ignores_ordinary_instance_type_writes() {
        let mut conn = setup_test_db();
        let (identity, before, _) = schema_epoch(&conn).unwrap();
        assert!(!identity.is_empty());

        store::assert_triples(
            &mut conn,
            &[Triple::new(
                "foundation:CacheTestClass",
                rdf::TYPE,
                Object::Iri(owl::CLASS.to_string()),
            )],
            "test",
        )
        .unwrap();
        let (_, after_class, _) = schema_epoch(&conn).unwrap();
        assert!(after_class > before);

        store::assert_triples(
            &mut conn,
            &[Triple::new(
                "foundation:CacheTestInstance",
                rdf::TYPE,
                Object::Iri("foundation:CacheTestClass".to_string()),
            )],
            "test",
        )
        .unwrap();
        let (_, after_instance, _) = schema_epoch(&conn).unwrap();
        assert_eq!(after_instance, after_class);
    }

    #[test]
    fn schema_generation_invalidates_the_snapshot_for_domain_changes() {
        let mut conn = setup_test_db();
        store::assert_triples(
            &mut conn,
            &[Triple::new(
                "test:cachedProperty",
                rdfs::DOMAIN,
                Object::Iri("test:FirstDomain".to_string()),
            )],
            "test",
        )
        .unwrap();
        let property_names = vec!["test:cachedProperty".to_string()];
        let first = snapshot(&conn, &[], &property_names).unwrap();
        let cache_hit = snapshot(&conn, &[], &property_names).unwrap();
        assert!(Arc::ptr_eq(&first, &cache_hit));
        assert_eq!(
            first.properties["test:cachedProperty"].domains,
            vec!["test:FirstDomain".to_string()]
        );

        store::assert_triples(
            &mut conn,
            &[Triple::new(
                "test:cachedProperty",
                rdfs::DOMAIN,
                Object::Iri("test:SecondDomain".to_string()),
            )],
            "test",
        )
        .unwrap();
        let second = snapshot(&conn, &[], &property_names).unwrap();
        assert!(!Arc::ptr_eq(&first, &second));
        assert_eq!(
            second.properties["test:cachedProperty"].domains,
            vec!["test:SecondDomain".to_string()]
        );
    }

    #[test]
    fn separate_databases_receive_distinct_cache_identities() {
        let first = setup_test_db();
        let second = setup_test_db();
        let first_epoch = schema_epoch(&first).unwrap();
        let second_epoch = schema_epoch(&second).unwrap();
        assert_ne!(first_epoch.0, second_epoch.0);
    }

    #[test]
    fn rolled_back_schema_revision_cannot_be_reused_by_a_later_change() {
        let mut conn = setup_test_db();
        let property_names = vec!["test:rollbackProperty".to_string()];
        store::assert_triples(
            &mut conn,
            &[Triple::new(
                "test:rollbackProperty",
                rdfs::DOMAIN,
                Object::Iri("test:CommittedDomain".to_string()),
            )],
            "test",
        )
        .unwrap();

        let first = snapshot(&conn, &[], &property_names).unwrap();
        let rollback_result = crate::eavto::with_transaction(&mut conn, |conn| {
            store::assert_triples(
                conn,
                &[Triple::new(
                    "test:rollbackProperty",
                    rdfs::DOMAIN,
                    Object::Iri("test:RolledBackDomain".to_string()),
                )],
                "test",
            )
            .map_err(|error| format!("{error:?}"))?;
            let uncommitted =
                snapshot(conn, &[], &property_names).map_err(|error| format!("{error:?}"))?;
            assert_eq!(
                uncommitted.properties["test:rollbackProperty"].domains,
                vec!["test:RolledBackDomain".to_string()]
            );
            Err::<(), _>("rollback".to_string())
        });
        assert!(rollback_result.is_err());

        store::assert_triples(
            &mut conn,
            &[Triple::new(
                "test:rollbackProperty",
                rdfs::DOMAIN,
                Object::Iri("test:LaterCommittedDomain".to_string()),
            )],
            "test",
        )
        .unwrap();
        let later = snapshot(&conn, &[], &property_names).unwrap();
        assert!(!Arc::ptr_eq(&first, &later));
        assert_eq!(
            later.properties["test:rollbackProperty"].domains,
            vec!["test:LaterCommittedDomain".to_string()]
        );
    }
}
