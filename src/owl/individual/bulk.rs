use super::*;
use rusqlite::OptionalExtension;

#[derive(Debug, Clone, Default)]
pub struct BulkRetractResult {
    pub retracted: usize,
    pub already_retracted: usize,
    pub retracted_iris: Vec<String>,
}

impl Individual {
    /// Logically retract exactly the supplied individuals. Classes match direct rdf:type
    /// (any requested class); other types are allowed. Unknown IDs, mismatches, locked
    /// entities, definitions and cascades outside the selection abort the whole operation.
    /// Existing retracted IDs are accepted only if historically typed in scope.
    /// Incoming links are removed as in retract(); their subjects remain intact.
    pub fn retract_bulk(
        conn: &mut Connection,
        classes: &[String],
        iris: &[String],
        origin: &str,
    ) -> Result<BulkRetractResult> {
        if iris.is_empty() {
            return Ok(BulkRetractResult::default());
        }
        if classes.is_empty() {
            return Err(OwlError::InvalidOperation(
                "Bulk retract requires explicit classes".into(),
            ));
        }
        let run = |c: &mut Connection| -> std::result::Result<BulkRetractResult, String> {
            (|| -> rusqlite::Result<()> {
                c.execute_batch(
                    "CREATE TEMP TABLE br_classes (iri TEXT PRIMARY KEY) WITHOUT ROWID;
                     CREATE TEMP TABLE br_requested (iri TEXT PRIMARY KEY) WITHOUT ROWID;
                     CREATE TEMP TABLE br_targets (iri TEXT PRIMARY KEY) WITHOUT ROWID;",
                )?;
                {
                    let mut insert = c.prepare("INSERT OR IGNORE INTO br_classes VALUES (?)")?;
                    for iri in classes {
                        insert.execute([iri])?;
                    }
                    let mut insert = c.prepare("INSERT OR IGNORE INTO br_requested VALUES (?)")?;
                    for iri in iris {
                        insert.execute([iri])?;
                    }
                }
                Ok(())
            })()
            .map_err(|e| e.to_string())?;
            let invalid: Option<String> = c
                .query_row(
                    "SELECT r.iri FROM br_requested r WHERE NOT EXISTS (
                   SELECT 1 FROM triples t INDEXED BY idx_spr CROSS JOIN br_classes k ON k.iri=t.object
                   WHERE t.subject=r.iri AND t.predicate='rdf:type' AND t.object_type='iri'
                     AND t.retracted=0
                 ) LIMIT 1",
                    [],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| e.to_string())?;
            if let Some(id) = invalid {
                return Err(format!("Unknown or out of class scope: {id}"));
            }
            let invalid: Option<String> = c.query_row(
                "SELECT r.iri FROM br_requested r CROSS JOIN triples t INDEXED BY idx_cur_spo ON t.subject=r.iri
                 WHERE t.is_current=1 AND t.retracted=0 AND
                 ((t.predicate='foundation:isSystemLocked' AND t.object_boolean=1) OR
                  (t.predicate='rdf:type' AND t.object IN
                    ('owl:Class','rdfs:Class','rdf:Property','owl:ObjectProperty','owl:DatatypeProperty','owl:AnnotationProperty','rdfs:Property')))
                 LIMIT 1", [], |r| r.get(0)
            ).optional().map_err(|e| e.to_string())?;
            if let Some(id) = invalid {
                return Err(format!("Locked or protected definition: {id}"));
            }
            // A historical class match does not authorize retracting a currently
            // active individual that has since changed its type.
            let invalid: Option<String> = c.query_row(
                "SELECT r.iri FROM br_requested r WHERE
                   EXISTS(SELECT 1 FROM triples t INDEXED BY idx_cur_spo WHERE t.subject=r.iri AND t.is_current=1 AND t.retracted=0)
                   AND NOT EXISTS(SELECT 1 FROM triples t INDEXED BY idx_cur_spo CROSS JOIN br_classes k ON k.iri=t.object
                     WHERE t.subject=r.iri AND t.predicate='rdf:type' AND t.object_type='iri'
                       AND t.is_current=1 AND t.retracted=0) LIMIT 1", [], |r| r.get(0)
            ).optional().map_err(|e| e.to_string())?;
            if let Some(id) = invalid {
                return Err(format!("Active individual outside class scope: {id}"));
            }
            c.execute_batch(
                "INSERT INTO br_targets SELECT r.iri FROM br_requested r WHERE EXISTS(
                   SELECT 1 FROM triples t INDEXED BY idx_cur_spo WHERE t.subject=r.iri AND t.is_current=1 AND t.retracted=0
                 );"
            ).map_err(|e| e.to_string())?;
            // Removing incoming links also changes their owners. Never modify a
            // locked owner or ontology definition outside the requested scope.
            let owner: Option<String> = c
                .query_row(
                    "SELECT edge.subject FROM br_targets b
                 CROSS JOIN triples edge INDEXED BY idx_osp ON edge.object=b.iri AND edge.object_type='iri'
                   AND edge.is_current=1 AND edge.retracted=0
                 WHERE NOT EXISTS(SELECT 1 FROM br_targets x WHERE x.iri=edge.subject)
                   AND EXISTS(SELECT 1 FROM triples t INDEXED BY idx_cur_spo WHERE t.subject=edge.subject
                     AND t.is_current=1 AND t.retracted=0 AND
                     ((t.predicate='foundation:isSystemLocked' AND t.object_boolean=1) OR
                      (t.predicate='rdf:type' AND t.object IN
                       ('owl:Class','rdfs:Class','rdf:Property','rdfs:Property',
                        'owl:ObjectProperty','owl:DatatypeProperty','owl:AnnotationProperty'))))
                 LIMIT 1",
                    [],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| e.to_string())?;
            if let Some(id) = owner {
                return Err(format!("Incoming link has protected owner: {id}"));
            }
            // Check both cascade directions for every active type, including extra
            // types. Requiring all cascade targets in the selection also covers
            // transitive cascades because every selected target is checked.
            let outside: Option<String> = c
                .query_row(
                    "SELECT edge.subject FROM br_targets b
                 CROSS JOIN triples ty INDEXED BY idx_cur_spo ON ty.subject=b.iri AND ty.predicate='rdf:type'
                   AND ty.object_type='iri' AND ty.is_current=1 AND ty.retracted=0
                 CROSS JOIN triples rule INDEXED BY idx_cur_spo ON rule.subject=ty.object AND rule.object_type='iri'
                   AND rule.is_current=1 AND rule.retracted=0
                 CROSS JOIN triples edge INDEXED BY idx_osp ON edge.object=b.iri AND edge.predicate=rule.object
                   AND edge.object_type='iri' AND edge.is_current=1 AND edge.retracted=0
                 WHERE rule.predicate='foundation:cascadeDeleteDomain'
                   AND NOT EXISTS(SELECT 1 FROM br_targets x WHERE x.iri=edge.subject)
                 UNION ALL
                 SELECT edge.object FROM br_targets b
                 CROSS JOIN triples ty INDEXED BY idx_cur_spo ON ty.subject=b.iri AND ty.predicate='rdf:type'
                   AND ty.object_type='iri' AND ty.is_current=1 AND ty.retracted=0
                 CROSS JOIN triples rule INDEXED BY idx_cur_spo ON rule.subject=ty.object AND rule.object_type='iri'
                   AND rule.is_current=1 AND rule.retracted=0
                 CROSS JOIN triples edge INDEXED BY idx_cur_spo ON edge.subject=b.iri AND edge.predicate=rule.object
                   AND edge.object_type='iri' AND edge.is_current=1 AND edge.retracted=0
                 WHERE rule.predicate='foundation:cascadeDeleteRange'
                   AND NOT EXISTS(SELECT 1 FROM br_targets x WHERE x.iri=edge.object)
                 LIMIT 1",
                    [],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| e.to_string())?;
            if let Some(id) = outside {
                return Err(format!("Cascade outside explicit scope: {id}"));
            }
            let retracted_iris = {
                let mut stmt = c
                    .prepare("SELECT iri FROM br_targets ORDER BY iri")
                    .map_err(|e| e.to_string())?;
                let rows = stmt
                    .query_map([], |r| r.get::<_, String>(0))
                    .map_err(|e| e.to_string())?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(|e| e.to_string())?
            };
            let total: i64 = c
                .query_row("SELECT count(*) FROM br_requested", [], |r| r.get(0))
                .map_err(|e| e.to_string())?;
            if !retracted_iris.is_empty() {
                store::retract_staged_individuals(c, origin).map_err(|e| e.to_string())?;
            }
            c.execute_batch(
                "DROP TABLE br_targets; DROP TABLE br_requested; DROP TABLE br_classes;",
            )
            .map_err(|e| e.to_string())?;
            Ok(BulkRetractResult {
                retracted: retracted_iris.len(),
                already_retracted: total as usize - retracted_iris.len(),
                retracted_iris,
            })
        };
        let result = if conn.is_autocommit() {
            store::with_transaction(conn, run)
        } else {
            store::with_savepoint(conn, run)
        };
        result.map_err(OwlError::InvalidOperation)
    }
}
