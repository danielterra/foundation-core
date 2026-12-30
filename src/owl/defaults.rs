//! Typed defaults for ordinary datatype properties. They are initial facts,
//! never substitutes for missing operands in formulas or reads.

use crate::eavto::{query, store, Connection, Object, Triple};
use crate::owl::{cardinality, check_system_locked, Class, Individual};
use rusqlite::params;
use std::collections::BTreeSet;
use std::result::Result;

mod lexical;

#[cfg(test)]
mod tests;

pub const PREDICATE: &str = "foundation:defaultValue";
const PAGE_SIZE: i64 = 128;

struct Definition {
    range: String,
    domains: BTreeSet<String>,
}

// Read only the schema of the target. Property classification alone also
// accepts generic RDF properties and cannot rule out conflicting declarations.
fn definition(conn: &Connection, property: &str) -> Result<Option<Definition>, String> {
    if matches!(
        property,
        PREDICATE
            | "foundation:isSecret"
            | "foundation:isSystemLocked"
            | "foundation:createdAt"
            | "foundation:modifiedAt"
            | "foundation:lastUpdatedAt"
            | "foundation:hasIcon"
            | "foundation:formula"
            | "foundation:aggregation"
            | "foundation:queryConfig"
    ) || vocabulary(property)
    {
        return Ok(None);
    }
    let facts = query::get_by_entity(conn, property).map_err(|e| e.to_string())?;
    let mut datatype = false;
    let mut domains = BTreeSet::new();
    let mut range = None;
    for fact in &facts.triples {
        match fact.predicate.as_str() {
            "rdf:type" => match fact.object.as_iri() {
                Some("owl:DatatypeProperty") => datatype = true,
                Some("owl:ObjectProperty" | "owl:AnnotationProperty" | "owl:Class") => {
                    return Ok(None);
                }
                _ => {}
            },
            "foundation:formula" | "foundation:aggregation" | "foundation:queryConfig" => {
                return Ok(None);
            }
            "foundation:isSecret" => {
                if !matches!(fact.object.as_literal().as_deref(), Some("false" | "0")) {
                    return Ok(None);
                }
            }
            "rdfs:range" => {
                let Object::Iri(iri) = &fact.object else {
                    return Ok(None);
                };
                if range.is_some() || !lexical::supported(iri) {
                    return Ok(None);
                }
                range = Some(iri.clone());
            }
            "rdfs:domain" => {
                let Object::Iri(iri) = &fact.object else {
                    return Ok(None);
                };
                if vocabulary(iri)
                    || matches!(
                        iri.as_str(),
                        "foundation:MetaProperty" | "foundation:MetaClass"
                    )
                {
                    return Ok(None);
                }
                domains.insert(iri.clone());
            }
            _ => {}
        }
    }
    if !datatype || domains.is_empty() {
        return Ok(None);
    }
    Ok(range.map(|range| Definition { range, domains }))
}

fn vocabulary(iri: &str) -> bool {
    ["rdf:", "rdfs:", "owl:", "xsd:", "_:"]
        .iter()
        .any(|&prefix| iri.starts_with(prefix))
}

pub fn eligible(conn: &Connection, property: &str) -> Result<bool, String> {
    Ok(!crate::owl::is_system_locked(conn, property) && definition(conn, property)?.is_some())
}

// row_to_triple converts int and long to Integer and floating point values
// to Number. Read the stored lexical form and original datatype directly.
fn stored(conn: &Connection, property: &str) -> Result<Option<(String, String)>, String> {
    let mut statement = conn
        .prepare_cached(
            "SELECT object_value, object_datatype, object_type, object_language FROM triples
         WHERE subject=?1 AND predicate=?2 AND is_current=1 AND retracted=0 LIMIT 2",
        )
        .map_err(|e| e.to_string())?;
    let mut rows = statement
        .query(params![property, PREDICATE])
        .map_err(|e| e.to_string())?;
    let Some(row) = rows.next().map_err(|e| e.to_string())? else {
        return Ok(None);
    };
    let invalid = || format!("Expected one typed literal default on {property}");
    if row.get::<_, String>(2).map_err(|_| invalid())? != "literal"
        || row
            .get::<_, Option<String>>(3)
            .map_err(|_| invalid())?
            .is_some()
    {
        return Err(invalid());
    }
    let value = row.get::<_, String>(0).map_err(|_| invalid())?;
    let datatype = row.get::<_, String>(1).map_err(|_| invalid())?;
    if rows.next().map_err(|e| e.to_string())?.is_some() {
        return Err(invalid());
    }
    Ok(Some((value, datatype)))
}

fn checked_definition(conn: &Connection, property: &str) -> Result<Definition, String> {
    definition(conn, property)?.ok_or_else(|| {
        format!("{property} must be an unlocked, non-secret, non-derived datatype property with a concrete domain and one supported XSD range")
    })
}

fn literal(value: String, datatype: String) -> Object {
    Object::Literal {
        value,
        datatype: Some(datatype),
        language: None,
    }
}

fn checked_value(conn: &Connection, property: &str) -> Result<Option<(String, String)>, String> {
    let Some((value, datatype)) = stored(conn, property)? else {
        return Ok(None);
    };
    if checked_definition(conn, property)?.range != datatype {
        return Err(format!(
            "Default datatype does not match the range of {property}"
        ));
    }
    lexical::validate(&datatype, &value)?;
    Ok(Some((value, datatype)))
}

/// Generic instance edits cannot stand in for a schema change: they would
/// skip range checks, domain traversal and the transaction that fills gaps.
pub(crate) fn guard_edit(
    conn: &Connection,
    subject: &str,
    predicate: &str,
) -> crate::owl::Result<()> {
    use crate::owl::OwlError;
    if predicate == PREDICATE {
        return Err(OwlError::ValidationError(
            "Use define_property with default_value or clear_default.".into(),
        ));
    }
    if matches!(
        predicate,
        "foundation:formula"
            | "foundation:aggregation"
            | "foundation:queryConfig"
            | "foundation:isSecret"
            | "rdf:type"
            | "rdfs:range"
            | "rdfs:domain"
    ) && stored(conn, subject)
        .map_err(OwlError::ValidationError)?
        .is_some()
    {
        return Err(OwlError::ValidationError(
            "Remove the initial value before changing this property definition.".into(),
        ));
    }
    Ok(())
}

pub(crate) fn check_cardinality(
    conn: &Connection,
    property: &str,
    min: Option<u32>,
    max: Option<u32>,
) -> crate::owl::Result<()> {
    if (min.is_some_and(|n| n > 1) || max == Some(0))
        && stored(conn, property)
            .map_err(crate::owl::OwlError::ValidationError)?
            .is_some()
    {
        return Err(crate::owl::OwlError::ValidationError(format!(
            "Remove the single default for {property} before changing its cardinality."
        )));
    }
    Ok(())
}

/// Return the stored lexical value. A missing definition is not an empty string.
pub fn get(conn: &Connection, property: &str) -> Result<Option<String>, String> {
    Ok(checked_value(conn, property)?.map(|(value, _)| value))
}

/// Read applicable defaults in a stable order. The caller merges explicit
/// inputs first and calls this only for a new individual.
pub fn for_class(conn: &Connection, class: &str) -> Result<Vec<(String, Object)>, String> {
    let any: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM triples WHERE predicate=?1 AND is_current=1 AND retracted=0)",
        [PREDICATE],
        |row| row.get(0),
    ).map_err(|e| e.to_string())?;
    if !any {
        return Ok(Vec::new());
    }
    let mut properties = BTreeSet::new();
    let mut statement = conn
        .prepare_cached(
            "SELECT d.subject FROM triples d
         WHERE d.predicate=?1 AND d.is_current=1 AND d.retracted=0
           AND EXISTS (SELECT 1 FROM triples domain
               WHERE domain.subject=d.subject AND domain.predicate='rdfs:domain'
                 AND domain.object_type='iri' AND domain.object=?2
                 AND domain.is_current=1 AND domain.retracted=0)",
        )
        .map_err(|e| e.to_string())?;
    for ancestor in Class::get_ancestor_iris(conn, class).map_err(|e| e.to_string())? {
        let rows = statement
            .query_map(params![PREDICATE, ancestor], |row| row.get::<_, String>(0))
            .map_err(|e| e.to_string())?;
        for row in rows {
            properties.insert(row.map_err(|e| e.to_string())?);
        }
    }
    let mut values = Vec::new();
    for property in properties {
        if let Some((value, datatype)) = checked_value(conn, &property)? {
            values.push((property, literal(value, datatype)));
        }
    }
    Ok(values)
}

/// Set or remove the default in one atomic write. Return the number of
/// individuals initialized. Removing a default never retracts an instance fact.
pub fn configure(
    conn: &mut Connection,
    property: &str,
    value: Option<&str>,
    origin: &str,
) -> Result<usize, String> {
    let apply = |conn: &mut Connection| {
        check_system_locked(conn, property, None).map_err(|e| e.to_string())?;
        let previous = stored(conn, property)?;
        let Some(value) = value else {
            if let Some((text, datatype)) = previous {
                let old = Triple::new(property, PREDICATE, literal(text, datatype));
                store::retract_triples(conn, &[old], origin).map_err(|e| e.to_string())?;
            }
            return Ok(0);
        };
        let spec = checked_definition(conn, property)?;
        lexical::validate(&spec.range, value)?;
        let value = lexical::stored_form(&spec.range, value)?;
        if previous
            .as_ref()
            .is_some_and(|(old, dt)| *old == value && *dt == spec.range)
        {
            return Ok(0);
        }
        let object = literal(value, spec.range);
        let fact = Triple::new(property, PREDICATE, object.clone());
        store::assert_triples(conn, &[fact], origin).map_err(|e| e.to_string())?;
        let mut classes = BTreeSet::new();
        for domain in spec.domains {
            classes.extend(Class::get_descendant_iris(conn, &domain).map_err(|e| e.to_string())?);
        }
        let mut count = 0;
        for class in classes {
            let rules = cardinality::get_class_cardinality_restrictions(conn, &class)
                .map_err(|e| e.to_string())?;
            if rules
                .iter()
                .any(|rule| rule.property_iri == property && rule.is_violated(1))
            {
                return Err(format!(
                    "A single default for {property} violates cardinality on {class}"
                ));
            }
            count += initialize_missing(conn, &class, property, &object, origin)?;
        }
        Ok(count)
    };
    if conn.is_autocommit() {
        store::with_transaction(conn, apply)
    } else {
        store::with_savepoint(conn, apply)
    }
}

fn initialize_missing(
    conn: &mut Connection,
    class: &str,
    property: &str,
    object: &Object,
    origin: &str,
) -> Result<usize, String> {
    // Inspect absence under the same writer lock as the metadata change.
    // A current tombstone is an explicit removal. The anti-join also skips
    // individuals reached a second time through another class.
    let mut cursor = String::new();
    let mut written = 0;
    loop {
        let ids = {
            let mut stmt = conn
                .prepare_cached(
                    "SELECT DISTINCT ty.subject FROM triples ty
                 WHERE ty.object=?1 AND ty.predicate='rdf:type' AND ty.object_type='iri'
                   AND ty.subject>?2 AND ty.is_current=1 AND ty.retracted=0
                   AND NOT EXISTS (SELECT 1 FROM triples current_value
                       WHERE current_value.subject=ty.subject AND current_value.predicate=?3
                         AND current_value.is_current=1)
                 ORDER BY ty.subject LIMIT ?4",
                )
                .map_err(|e| e.to_string())?;
            let rows = stmt
                .query_map(params![class, cursor, property, PAGE_SIZE], |row| {
                    row.get::<_, String>(0)
                })
                .map_err(|e| e.to_string())?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|e| e.to_string())?
        };
        for id in &ids {
            Individual::new(id.as_str())
                .add_properties(
                    conn,
                    vec![(property.to_owned(), vec![object.clone()])],
                    origin,
                )
                .map_err(|e| e.to_string())?;
            written += 1;
        }
        if ids.len() < PAGE_SIZE as usize {
            return Ok(written);
        }
        cursor = ids.last().expect("a full page is nonempty").clone();
    }
}
