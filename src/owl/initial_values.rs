//! Finalize an initial assertion after all explicit fields are known.
//! Do not refill on ordinary edits, a second type assertion or restore.
use super::{defaults, Connection, Individual};
use crate::eavto::store::WrittenTriple;
use std::collections::{BTreeMap, BTreeSet};

pub(crate) fn finish(conn: &mut Connection, typed: Vec<WrittenTriple>) -> Result<(), String> {
    if typed.is_empty() || !conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM triples WHERE predicate=?1 AND retracted=0 AND is_current=1)",
        [defaults::PREDICATE], |r| r.get::<_,bool>(0)
    ).map_err(|e|e.to_string())? {
        return Ok(());
    }
    let mut subjects = BTreeMap::<String, (i64, BTreeSet<String>)>::new();
    for t in typed {
        if let Some(class) = t.object_iri {
            let (first, classes) = subjects.entry(t.subject).or_insert((t.tx, BTreeSet::new()));
            *first = (*first).min(t.tx);
            classes.insert(class);
        }
    }
    let mut by_class = BTreeMap::new();
    for (subject, (first, classes)) in subjects {
        let mut fields = BTreeMap::new();
        for class in classes {
            if !by_class.contains_key(&class) {
                by_class.insert(class.clone(), defaults::for_class(conn, &class)?);
            }
            let values = &by_class[&class];
            if values.is_empty() {
                continue;
            }
            // The write tracker includes unchanged triples in a mixed batch.
            // Require a live type at this revision and no older type history.
            let new_instance = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM triples WHERE subject=?1 AND predicate='rdf:type'
                     AND object=?2 AND is_current=1 AND retracted=0 AND tx>=?3)
                 AND NOT EXISTS(SELECT 1 FROM triples WHERE subject=?1 AND predicate='rdf:type' AND tx<?3)",
                rusqlite::params![subject,class,first], |r|r.get::<_,bool>(0)
            ).map_err(|e|e.to_string())?;
            if !new_instance {
                continue;
            }
            for (property, value) in values {
                // A tombstone is an intentional clear, not an invitation to
                // restore a value during an import.
                let supplied = conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM triples WHERE subject=?1 AND predicate=?2 AND is_current=1)",
                    [&subject,property], |r|r.get::<_,bool>(0)
                ).map_err(|e|e.to_string())?;
                if !supplied {
                    fields.insert(property.clone(), vec![value.clone()]);
                }
            }
        }
        if !fields.is_empty() {
            Individual::new(subject)
                .add_properties(conn, fields.into_iter().collect(), "property-default")
                .map_err(|e| e.to_string())?;
        }
    }
    Ok(())
}
