use rusqlite::Connection;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

pub fn iri_subjects_as_of_limited(
    conn: &Connection,
    predicate: &str,
    object: &str,
    snapshot: i64,
    limit: usize,
) -> Result<Vec<String>> {
    if conn.is_autocommit()
        || snapshot < 0
        || snapshot > super::current_snapshot_tx(conn)?
        || limit == 0
        || limit > 257
    {
        return Err("invalid bounded relation lookup".into());
    }
    let sql="SELECT DISTINCT t.subject FROM triples t INDEXED BY idx_pos WHERE t.predicate=?1 AND t.object=?2 AND t.object_type='iri' AND t.retracted=0 AND t.tx<=?3 AND t.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject=t.subject AND x.predicate=t.predicate AND x.tx<=?3) LIMIT ?4";
    let mut stmt = conn.prepare(sql)?;
    let subjects = stmt
        .query_map(
            rusqlite::params![predicate, object, snapshot, limit as i64],
            |r| r.get(0),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(subjects)
}
