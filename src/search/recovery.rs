//! Durable search worklists. Only this sidecar is written. The ontology is read
//! in bounded snapshots and changes after the captured transaction are replayed.
use super::{next_index_watermark, PublishedSearch, REINDEX_CHUNK_SIZE};
use rusqlite::{params, Connection, OptionalExtension};
use std::path::Path;
use tantivy::schema::Value;

const SCAN_PAGE: i64 = 8192;

#[derive(Debug)]
struct State {
    generation: String,
    from: Option<i64>,
    to: i64,
    max_row: i64,
    stage: i64,
    cursor_tx: i64,
    cursor_row: i64,
}

fn open(path: &Path) -> Result<Connection, String> {
    let conn = Connection::open(path).map_err(|e| e.to_string())?;
    conn.execute_batch(
        "PRAGMA synchronous=FULL;
         CREATE TABLE IF NOT EXISTS state (
           id INTEGER PRIMARY KEY CHECK(id=1), generation TEXT NOT NULL,
           from_tx INTEGER, to_tx INTEGER NOT NULL, max_row INTEGER NOT NULL,
           stage INTEGER NOT NULL, cursor_tx INTEGER NOT NULL, cursor_row INTEGER NOT NULL,
           dep_cursor TEXT NOT NULL DEFAULT '', pub_signature TEXT NOT NULL DEFAULT '',
           pub_segment INTEGER NOT NULL DEFAULT 0, pub_doc INTEGER NOT NULL DEFAULT 0,
           index_opstamp INTEGER NOT NULL DEFAULT 0
         );
         CREATE TABLE IF NOT EXISTS pending (subject TEXT PRIMARY KEY) WITHOUT ROWID;
         CREATE TABLE IF NOT EXISTS classes (iri TEXT PRIMARY KEY) WITHOUT ROWID;
         CREATE TABLE IF NOT EXISTS predicates (iri TEXT PRIMARY KEY) WITHOUT ROWID;",
    )
    .map_err(|e| e.to_string())?;
    Ok(conn)
}

fn state(conn: &Connection) -> Result<Option<State>, String> {
    conn.query_row(
        "SELECT generation,from_tx,to_tx,max_row,stage,cursor_tx,cursor_row FROM state WHERE id=1",
        [],
        |r| {
            Ok(State {
                generation: r.get(0)?,
                from: r.get(1)?,
                to: r.get(2)?,
                max_row: r.get(3)?,
                stage: r.get(4)?,
                cursor_tx: r.get(5)?,
                cursor_row: r.get(6)?,
            })
        },
    )
    .optional()
    .map_err(|e| e.to_string())
}

/// Cap an incremental request at the visible source transaction. No progress
/// leaves the durable recovery state untouched while the worker waits.
pub(super) fn ensure_visible_window(
    path: &Path,
    source: &Connection,
    generation: &str,
    from: Option<i64>,
    requested: Option<i64>,
    annotation: Option<&str>,
    index_opstamp: u64,
) -> Result<i64, String> {
    if let (Some(lower), Some(target)) = (from, requested) {
        if lower >= 0 && target > lower {
            let source_tx = crate::eavto::query::current_snapshot_tx(source)
                .map_err(|error| error.to_string())?;
            if lower == source_tx {
                return Ok(lower);
            }
            return ensure(path, source, generation, from, Some(target.min(source_tx)), annotation, index_opstamp);
        }
    }
    ensure(path, source, generation, from, requested, annotation, index_opstamp)
}

/// Initialize or resume a window. The source connection is a read snapshot.
pub(super) fn ensure(
    path: &Path,
    source: &Connection,
    generation: &str,
    from: Option<i64>,
    requested: Option<i64>,
    annotation: Option<&str>,
    index_opstamp: u64,
) -> Result<i64, String> {
    if from.is_some_and(|n| n < 0)
        || requested.is_some_and(|n| n < 0)
        || matches!((from, requested), (Some(a), Some(b)) if b <= a)
    {
        return Err("invalid search recovery bounds".into());
    }
    let max_tx: i64 = source
        .query_row("SELECT COALESCE(MAX(tx),0) FROM triples", [], |r| r.get(0))
        .map_err(|e| e.to_string())?;
    let max_row: i64 = source
        .query_row("SELECT COALESCE(MAX(rowid),0) FROM triples", [], |r| {
            r.get(0)
        })
        .map_err(|e| e.to_string())?;
    if from.is_some_and(|n| n > max_tx) || requested.is_some_and(|n| n > max_tx) {
        return Err("search recovery transaction exceeds source".into());
    }
    let mut side = open(path)?;
    if let Some(s) = state(&side)? {
        let previous_opstamp: i64 = side
            .query_row("SELECT index_opstamp FROM state WHERE id=1", [], |r| {
                r.get(0)
            })
            .map_err(|e| e.to_string())?;
        if previous_opstamp >= 0
            && previous_opstamp as u64 <= index_opstamp
            && s.generation == generation
            && s.from == from
            && s.to >= from.unwrap_or(0)
            && s.to <= max_tx
            && s.max_row >= 0
            && s.max_row <= max_row
            && (0..=3).contains(&s.stage)
        {
            return Ok(s.to);
        }
    }
    let to = match (from, requested) {
        (Some(lower), Some(target)) => {
            next_index_watermark(source, lower, target).map_err(|e| e.to_string())?
        }
        (None, None) => max_tx,
        _ => return Err("invalid search recovery mode".into()),
    };
    let tx = side.transaction().map_err(|e| e.to_string())?;
    tx.execute_batch(
        "DELETE FROM state; DELETE FROM pending; DELETE FROM classes; DELETE FROM predicates;",
    )
    .map_err(|e| e.to_string())?;
    // Discover transitive class changes once per window, including retracted edges.
    if let Some(lower) = from {
        let mut stmt = source.prepare(
            "WITH RECURSIVE changed(iri) AS (
               SELECT subject FROM triples WHERE predicate='rdfs:subClassOf' AND tx>?1 AND tx<=?2
               UNION
               SELECT child.subject FROM triples child JOIN changed parent ON child.object=parent.iri
               WHERE child.predicate='rdfs:subClassOf' AND child.is_current=1 AND child.retracted=0
             ) SELECT iri FROM changed"
        ).map_err(|e| e.to_string())?;
        let mut rows = stmt.query(params![lower, to]).map_err(|e| e.to_string())?;
        let mut insert = tx
            .prepare("INSERT OR IGNORE INTO classes VALUES (?1)")
            .map_err(|e| e.to_string())?;
        while let Some(row) = rows.next().map_err(|e| e.to_string())? {
            let iri: String = row.get(0).map_err(|e| e.to_string())?;
            insert.execute([iri]).map_err(|e| e.to_string())?;
        }
        if let Some(annotation) = annotation {
            let mut stmt = source
                .prepare(
                    "SELECT DISTINCT subject FROM triples WHERE predicate=?1 AND tx>?2 AND tx<=?3",
                )
                .map_err(|e| e.to_string())?;
            let mut rows = stmt
                .query(params![annotation, lower, to])
                .map_err(|e| e.to_string())?;
            let mut insert = tx
                .prepare("INSERT OR IGNORE INTO predicates VALUES (?1)")
                .map_err(|e| e.to_string())?;
            while let Some(row) = rows.next().map_err(|e| e.to_string())? {
                let iri: String = row.get(0).map_err(|e| e.to_string())?;
                insert.execute([iri]).map_err(|e| e.to_string())?;
            }
        }
    }
    tx.execute("INSERT INTO state(id,generation,from_tx,to_tx,max_row,stage,cursor_tx,cursor_row,index_opstamp) VALUES (1,?1,?2,?3,?4,?5,?6,0,?7)",
        params![generation,from,to,max_row,if from.is_some() {0} else {1},from.unwrap_or(0),i64::try_from(index_opstamp).map_err(|e| e.to_string())?])
        .map_err(|e| e.to_string())?;
    tx.commit().map_err(|e| e.to_string())?;
    Ok(to)
}

/// Discard only the derived worklist when the source was restored behind
/// the index. The published index remains available during reconciliation.
pub(super) fn invalidate(path: &Path) -> Result<(), String> {
    let mut side = open(path)?;
    let tx = side.transaction().map_err(|e| e.to_string())?;
    tx.execute_batch(
        "DELETE FROM state; DELETE FROM pending; DELETE FROM classes; DELETE FROM predicates;",
    )
    .map_err(|e| e.to_string())?;
    tx.commit().map_err(|e| e.to_string())
}

/// Advance one bounded source scan. Work and cursor are committed together.
pub(super) fn scan_page(path: &Path, source: &Connection) -> Result<i64, String> {
    let mut side = open(path)?;
    let s = state(&side)?.ok_or("missing search recovery state")?;
    if s.stage > 1 {
        return Ok(s.stage);
    }
    let mut entries = Vec::new();
    if s.stage == 0 {
        // Resume within a large transaction by its rowid. Using an OR over
        // the whole window can repeatedly scan its already-processed prefix.
        if s.cursor_tx > s.from.unwrap_or(0) {
            let mut same = source.prepare(
                "SELECT tx,rowid,subject FROM triples WHERE tx=?1 AND rowid>?2 ORDER BY rowid LIMIT ?3"
            ).map_err(|e| e.to_string())?;
            let rows = same
                .query_map(params![s.cursor_tx, s.cursor_row, SCAN_PAGE], |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                })
                .map_err(|e| e.to_string())?;
            for row in rows {
                entries.push(row.map_err(|e| e.to_string())?);
            }
        }
        if entries.is_empty() {
            let mut next = source.prepare(
                "SELECT tx,rowid,subject FROM triples WHERE tx>?1 AND tx<=?2 ORDER BY tx,rowid LIMIT ?3"
            ).map_err(|e| e.to_string())?;
            let rows = next
                .query_map(params![s.cursor_tx, s.to, SCAN_PAGE], |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                })
                .map_err(|e| e.to_string())?;
            for row in rows {
                entries.push(row.map_err(|e| e.to_string())?);
            }
        }
        let tx = side.transaction().map_err(|e| e.to_string())?;
        {
            let mut insert = tx
                .prepare("INSERT OR IGNORE INTO pending VALUES (?1)")
                .map_err(|e| e.to_string())?;
            for (_, _, subject) in &entries {
                insert.execute([subject]).map_err(|e| e.to_string())?;
            }
        }
        if let Some((txid, row, _)) = entries.last() {
            tx.execute(
                "UPDATE state SET cursor_tx=?1,cursor_row=?2",
                params![txid, row],
            )
            .map_err(|e| e.to_string())?;
        } else {
            tx.execute("UPDATE state SET stage=1,cursor_row=0", [])
                .map_err(|e| e.to_string())?;
        }
        tx.commit().map_err(|e| e.to_string())?;
    } else {
        // Class changes use the predicate/object/subject index. Do not scan
        // historical triples for every class change.
        if s.from.is_some() {
            let class: Option<String> = side
                .query_row("SELECT iri FROM classes ORDER BY iri LIMIT 1", [], |r| {
                    r.get(0)
                })
                .optional()
                .map_err(|e| e.to_string())?;
            if let Some(class) = class {
                let cursor: String = side
                    .query_row("SELECT dep_cursor FROM state WHERE id=1", [], |r| r.get(0))
                    .map_err(|e| e.to_string())?;
                let mut stmt = source
                    .prepare(
                        "SELECT DISTINCT subject FROM triples
                     WHERE predicate='rdf:type' AND object=?1 AND object_value IS NULL
                       AND is_current=1 AND retracted=0 AND subject>?2
                     ORDER BY subject LIMIT ?3",
                    )
                    .map_err(|e| e.to_string())?;
                let members = stmt
                    .query_map(params![class, cursor, SCAN_PAGE], |r| r.get::<_, String>(0))
                    .map_err(|e| e.to_string())?
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(|e| e.to_string())?;
                let tx = side.transaction().map_err(|e| e.to_string())?;
                if let Some(last) = members.last() {
                    {
                        let mut insert = tx
                            .prepare("INSERT OR IGNORE INTO pending VALUES (?1)")
                            .map_err(|e| e.to_string())?;
                        for member in &members {
                            insert.execute([member]).map_err(|e| e.to_string())?;
                        }
                    }
                    tx.execute("UPDATE state SET dep_cursor=?1", [last])
                        .map_err(|e| e.to_string())?;
                } else {
                    tx.execute("DELETE FROM classes WHERE iri=?1", [&class])
                        .map_err(|e| e.to_string())?;
                    tx.execute("UPDATE state SET dep_cursor=''", [])
                        .map_err(|e| e.to_string())?;
                }
                tx.commit().map_err(|e| e.to_string())?;
                return Ok(1);
            }
        }
        let has_dependencies: bool = side
            .query_row("SELECT EXISTS(SELECT 1 FROM predicates)", [], |r| r.get(0))
            .map_err(|e| e.to_string())?;
        if s.from.is_some() && !has_dependencies {
            side.execute("UPDATE state SET stage=3", [])
                .map_err(|e| e.to_string())?;
            return Ok(3);
        }
        let mut stmt = source
            .prepare(
                "SELECT rowid,subject,predicate,object,is_current,retracted FROM triples
             WHERE rowid>?1 AND rowid<=?2 ORDER BY rowid LIMIT ?3",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map(params![s.cursor_row, s.max_row, SCAN_PAGE], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, Option<String>>(3)?,
                    r.get::<_, bool>(4)?,
                    r.get::<_, bool>(5)?,
                ))
            })
            .map_err(|e| e.to_string())?;
        let tx = side.transaction().map_err(|e| e.to_string())?;
        let mut last = None;
        {
            let mut insert = tx
                .prepare("INSERT OR IGNORE INTO pending VALUES (?1)")
                .map_err(|e| e.to_string())?;
            let mut class = tx
                .prepare("SELECT EXISTS(SELECT 1 FROM classes WHERE iri=?1)")
                .map_err(|e| e.to_string())?;
            let mut pred = tx
                .prepare("SELECT EXISTS(SELECT 1 FROM predicates WHERE iri=?1)")
                .map_err(|e| e.to_string())?;
            for row in rows {
                let (rowid, subject, predicate, object, current, retracted) =
                    row.map_err(|e| e.to_string())?;
                last = Some(rowid);
                if !current || retracted {
                    continue;
                }
                let include = if s.from.is_none() {
                    predicate == "rdfs:label" || predicate == "rdf:type"
                } else {
                    (predicate == "rdf:type"
                        && object
                            .as_deref()
                            .map(|iri| class.query_row([iri], |r| r.get::<_, bool>(0)))
                            .transpose()
                            .map_err(|e| e.to_string())?
                            .unwrap_or(false))
                        || pred
                            .query_row([&predicate], |r| r.get::<_, bool>(0))
                            .map_err(|e| e.to_string())?
                };
                if include {
                    insert.execute([subject]).map_err(|e| e.to_string())?;
                }
            }
        }
        if let Some(row) = last {
            tx.execute("UPDATE state SET cursor_row=?1", [row])
                .map_err(|e| e.to_string())?;
        } else {
            tx.execute(
                "UPDATE state SET stage=?1",
                [if s.from.is_none() { 2 } else { 3 }],
            )
            .map_err(|e| e.to_string())?;
        }
        tx.commit().map_err(|e| e.to_string())?;
    }
    Ok(state(&side)?.ok_or("missing search recovery state")?.stage)
}

/// Include old published IDs so removed subjects are deleted on recovery.
pub(super) fn add_published(path: &Path, view: &PublishedSearch) -> Result<(), String> {
    let mut side = open(path)?;
    let s = state(&side)?.ok_or("missing search recovery state")?;
    if s.stage != 2 {
        return Err("invalid search recovery stage".into());
    }
    let segments = view.searcher.segment_readers();
    // Segment identities can change after a merge or restart. Revisit the
    // published IDs if that happens; INSERT OR IGNORE makes this safe.
    let signature = segments
        .iter()
        .map(|s| format!("{:?}", s.segment_id()))
        .collect::<Vec<_>>()
        .join(",");
    let (old_signature, mut segment_ord, mut doc_id): (String, usize, u32) = side
        .query_row(
            "SELECT pub_signature,pub_segment,pub_doc FROM state WHERE id=1",
            [],
            |r| Ok((r.get(0)?, r.get::<_, i64>(1)? as usize, r.get(2)?)),
        )
        .map_err(|e| e.to_string())?;
    if signature != old_signature {
        segment_ord = 0;
        doc_id = 0;
    }
    let tx = side.transaction().map_err(|e| e.to_string())?;
    let mut examined = 0;
    {
        let mut insert = tx
            .prepare("INSERT OR IGNORE INTO pending VALUES (?1)")
            .map_err(|e| e.to_string())?;
        while segment_ord < segments.len() && examined < SCAN_PAGE {
            let segment = &segments[segment_ord];
            while doc_id < segment.max_doc() && examined < SCAN_PAGE {
                if !segment.is_deleted(doc_id) {
                    let doc: tantivy::TantivyDocument = view
                        .searcher
                        .doc(tantivy::DocAddress::new(segment_ord as u32, doc_id))
                        .map_err(|e| e.to_string())?;
                    let iri = doc
                        .get_first(view.fields.f_iri)
                        .and_then(|value| value.as_str())
                        .ok_or("published search document has no IRI")?;
                    insert.execute([iri]).map_err(|e| e.to_string())?;
                }
                doc_id += 1;
                examined += 1;
            }
            if doc_id >= segment.max_doc() {
                segment_ord += 1;
                doc_id = 0;
            }
        }
    }
    tx.execute(
        "UPDATE state SET pub_signature=?1,pub_segment=?2,pub_doc=?3,stage=?4",
        params![
            signature,
            segment_ord as i64,
            doc_id,
            if segment_ord == segments.len() { 3 } else { 2 }
        ],
    )
    .map_err(|e| e.to_string())?;
    tx.commit().map_err(|e| e.to_string())
}

pub(super) fn stage(path: &Path) -> Result<i64, String> {
    state(&open(path)?)?
        .map(|s| s.stage)
        .ok_or_else(|| "missing search recovery state".into())
}

pub(super) fn batch(path: &Path) -> Result<Vec<String>, String> {
    let side = open(path)?;
    let mut stmt = side
        .prepare("SELECT subject FROM pending ORDER BY subject LIMIT ?1")
        .map_err(|e| e.to_string())?;
    let rows = stmt
        .query_map([REINDEX_CHUNK_SIZE as i64], |r| r.get(0))
        .map_err(|e| e.to_string())?;
    rows.collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|e| e.to_string())
}

/// Called only after the corresponding Tantivy commit and publication.
pub(super) fn acknowledge(
    path: &Path,
    subjects: &[String],
    index_opstamp: u64,
) -> Result<(), String> {
    let mut side = open(path)?;
    let tx = side.transaction().map_err(|e| e.to_string())?;
    {
        let mut delete = tx
            .prepare("DELETE FROM pending WHERE subject=?1")
            .map_err(|e| e.to_string())?;
        for subject in subjects {
            delete.execute([subject]).map_err(|e| e.to_string())?;
        }
    }
    tx.execute(
        "UPDATE state SET index_opstamp=?1",
        [i64::try_from(index_opstamp).map_err(|e| e.to_string())?],
    )
    .map_err(|e| e.to_string())?;
    tx.commit().map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn source() -> Connection {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch(
            "CREATE TABLE triples(subject TEXT,predicate TEXT,object TEXT,object_value TEXT,
             tx INTEGER,is_current INTEGER,retracted INTEGER);
             CREATE INDEX idx_tx ON triples(tx);
             CREATE INDEX idx_pos ON triples(predicate,object,object_value,subject);
             INSERT INTO triples VALUES
             ('test:A','rdf:type','test:Child',NULL,1,1,0),
             ('test:Child','rdfs:subClassOf','test:Parent',NULL,1,1,0),
             ('test:Old','rdfs:label',NULL,'old',1,0,1),
             ('test:Parent','rdfs:subClassOf','test:Other',NULL,2,1,0),
             ('test:B','foundation:annotation',NULL,'true',2,1,0),
             ('test:C','test:B',NULL,'value',1,1,0),
             ('test:Late','rdfs:label',NULL,'late',3,1,0);",
        )
        .unwrap();
        c
    }

    fn advance(path: &Path, source: &Connection) {
        while stage(path).unwrap() < 2 {
            scan_page(path, source).unwrap();
        }
    }

    #[test]
    fn recovery_resumes_scan_and_acknowledges_only_after_publication() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.sqlite");
        let source = source();
        assert_eq!(
            ensure(&path, &source, "generation", None, None, None, 0).unwrap(),
            3
        );
        scan_page(&path, &source).unwrap();
        assert_eq!(
            ensure(&path, &source, "generation", None, None, None, 0).unwrap(),
            3
        );
        advance(&path, &source);
        assert_eq!(stage(&path).unwrap(), 2);
        let (
            schema,
            f_iri,
            f_label,
            f_comment,
            f_props,
            f_content,
            f_concept,
            f_is_class,
            f_boost,
            f_completed,
        ) = super::super::build_schema();
        let fields = super::super::SearchFields {
            f_iri,
            f_label,
            f_comment,
            f_props,
            f_content,
            f_concept,
            f_is_class,
            f_boost,
            f_completed,
        };
        let index = tantivy::Index::create_in_ram(schema);
        index.tokenizers().register(
            super::super::NGRAM_TOKENIZER_NAME,
            tantivy::tokenizer::TextAnalyzer::builder(
                tantivy::tokenizer::NgramTokenizer::new(2, 10, false).unwrap(),
            )
            .filter(tantivy::tokenizer::LowerCaser)
            .build(),
        );
        let mut writer: tantivy::IndexWriter = index.writer(50_000_000).unwrap();
        let mut doc = tantivy::TantivyDocument::default();
        doc.add_text(fields.f_iri, "test:Old");
        writer.add_document(doc).unwrap();
        writer.commit().unwrap();
        let reader = index.reader().unwrap();
        let view = PublishedSearch {
            index,
            searcher: reader.searcher(),
            fields,
        };
        add_published(&path, &view).unwrap();
        assert_eq!(stage(&path).unwrap(), 3);
        let before = batch(&path).unwrap();
        assert!(before.contains(&"test:Old".into()));
        assert!(!before.contains(&"test:OldMissing".into()));
        // Simulate a crash after index commit but before acknowledgement.
        assert_eq!(batch(&path).unwrap(), before);
        acknowledge(&path, &before, 0).unwrap();
        assert!(batch(&path).unwrap().is_empty());
        // A replaced index cannot reuse the previous generation's queue.
        assert_eq!(
            ensure(&path, &source, "new-generation", None, None, None, 0).unwrap(),
            3
        );
        assert_eq!(stage(&path).unwrap(), 1);
    }

    #[test]
    fn delta_covers_class_descendants_annotations_and_later_writes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.sqlite");
        let source = source();
        assert!(ensure(&path, &source, "g", Some(-1), Some(2), None, 0).is_err());
        assert!(ensure(&path, &source, "g", Some(2), Some(2), None, 0).is_err());
        assert!(ensure(&path, &source, "g", Some(1), Some(99), None, 0).is_err());
        assert_eq!(
            ensure(
                &path,
                &source,
                "g",
                Some(1),
                Some(2),
                Some("foundation:annotation"),
                0
            )
            .unwrap(),
            2
        );
        advance(&path, &source);
        let subjects = batch(&path).unwrap();
        for iri in ["test:A", "test:Parent", "test:B", "test:C"] {
            assert!(subjects.contains(&iri.to_string()), "{iri}");
        }
        assert!(!subjects.contains(&"test:Late".into()));
        acknowledge(&path, &subjects, 0).unwrap();
        assert_eq!(
            ensure(&path, &source, "g", Some(2), Some(3), None, 0).unwrap(),
            3
        );
        advance(&path, &source);
        assert!(batch(&path).unwrap().contains(&"test:Late".into()));
    }

    #[test]
    fn large_transaction_resumes_without_skipping_or_repeating_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.sqlite");
        let source = source();
        source
            .execute_batch(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<9000)
             INSERT INTO triples SELECT 'test:bulk'||i,'rdfs:label',NULL,'x',4,1,0 FROM n;",
            )
            .unwrap();
        ensure(&path, &source, "g", Some(3), Some(4), None, 0).unwrap();
        scan_page(&path, &source).unwrap();
        ensure(&path, &source, "g", Some(3), Some(4), None, 0).unwrap();
        advance(&path, &source);
        assert_eq!(stage(&path).unwrap(), 3);
        let side = open(&path).unwrap();
        let n: i64 = side
            .query_row("SELECT COUNT(*) FROM pending", [], |r| r.get(0))
            .unwrap();
        assert_eq!(n, 9000);
    }
    #[test]
    fn recovery_publishes_visible_prefix_and_resumes_when_future_transaction_arrives() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.sqlite");
        let source = source();

        let upper = ensure_visible_window(&path, &source, "generation", Some(1), Some(5), None, 0)
            .expect("committed prefix should be eligible while the tail is unavailable");
        assert_eq!(upper, 3);
        advance(&path, &source);
        let saved = state(&open(&path).unwrap()).unwrap().unwrap();
        assert_eq!((saved.from, saved.to), (Some(1), 3));
        for _ in 0..3 {
            assert_eq!(ensure_visible_window(&path, &source, "generation", Some(3), Some(5), None, 0).unwrap(), 3);
            let unchanged = state(&open(&path).unwrap()).unwrap().unwrap();
            assert_eq!((unchanged.from, unchanged.to, unchanged.stage), (saved.from, saved.to, saved.stage));
        }

        source.execute_batch(
            "INSERT INTO triples VALUES
             ('test:NewA','rdfs:label',NULL,'new a',4,1,0),
             ('test:NewB','rdfs:label',NULL,'new b',5,1,0);",
        ).unwrap();
        assert_eq!(ensure_visible_window(&path, &source, "generation", Some(3), Some(5), None, 0).unwrap(), 5);
        advance(&path, &source);
        let side = open(&path).unwrap();
        let count: i64 = side.query_row("SELECT COUNT(*) FROM pending", [], |row| row.get(0)).unwrap();
        assert_eq!(count, 2);
    }

    #[test]
    fn restored_source_cannot_resume_a_future_worklist() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.sqlite");
        let source = source();
        assert_eq!(ensure(&path, &source, "g", None, None, None, 0).unwrap(), 3);
        source
            .execute("DELETE FROM triples WHERE tx>1", [])
            .unwrap();
        // Even a matching generation must not reuse a future checkpoint.
        assert_eq!(ensure(&path, &source, "g", None, None, None, 0).unwrap(), 1);
        assert!(ensure(&path, &source, "g", Some(1), Some(3), None, 0).is_err());
        invalidate(&path).unwrap();
        assert!(state(&open(&path).unwrap()).unwrap().is_none());
    }
}
