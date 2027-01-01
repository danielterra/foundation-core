use rusqlite::{types::Value, Connection};
use std::collections::HashSet;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct QueryConfig {
    pub target_class: String,
    pub filters: Vec<QueryFilter>,
    #[serde(default)]
    pub order_by: Vec<QueryOrderBy>,
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct QueryFilter {
    pub property_iri: String,
    pub operator: String,
    pub value: Option<String>,
    pub value_from: Option<String>,
    pub value_to: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct QueryOrderBy {
    pub property_iri: String,
    #[serde(default = "default_order_direction")]
    pub direction: String,
}

fn default_order_direction() -> String {
    "asc".to_string()
}

pub fn parse_query_config(json: &str) -> Result<QueryConfig, String> {
    serde_json::from_str(json).map_err(|e| format!("Invalid JSON for queryConfig: {}", e))
}

pub fn validate_query_config(
    conn: &Connection,
    config: &QueryConfig,
) -> Result<(), crate::owl::OwlError> {
    let class_exists: bool = conn
        .query_row(
            "SELECT COUNT(*) > 0 FROM triples_current \
         WHERE subject = ? AND predicate = 'rdf:type' AND object IN ('owl:Class', 'rdfs:Class')",
            rusqlite::params![config.target_class],
            |row| row.get(0),
        )
        .unwrap_or(false);

    if !class_exists {
        return Err(crate::owl::OwlError::ValidationError(format!(
            "targetClass '{}' does not exist in the graph",
            config.target_class
        )));
    }

    const VALID_OPERATORS: &[&str] = &[
        "eq",
        "neq",
        "gt",
        "lt",
        "gte",
        "lte",
        "between",
        "exists",
        "not_exists",
    ];

    for filter in &config.filters {
        if !VALID_OPERATORS.contains(&filter.operator.as_str()) {
            return Err(crate::owl::OwlError::ValidationError(format!(
                "Invalid filter operator: '{}'. Accepted operators: {}",
                filter.operator,
                VALID_OPERATORS.join(", ")
            )));
        }

        let prop_exists: bool = conn.query_row(
            "SELECT COUNT(*) > 0 FROM triples_current WHERE subject = ? AND predicate = 'rdf:type'",
            rusqlite::params![filter.property_iri],
            |row| row.get(0),
        ).unwrap_or(false);

        if !prop_exists {
            return Err(crate::owl::OwlError::ValidationError(format!(
                "property_iri '{}' in filters does not exist in the graph",
                filter.property_iri
            )));
        }
    }

    for ob in &config.order_by {
        let dir = ob.direction.to_ascii_lowercase();
        if dir != "asc" && dir != "desc" {
            return Err(crate::owl::OwlError::ValidationError(format!(
                "Invalid direction in orderBy: '{}'. Use 'asc' or 'desc'",
                ob.direction
            )));
        }
        let prop_exists: bool = conn.query_row(
            "SELECT COUNT(*) > 0 FROM triples_current WHERE subject = ? AND predicate = 'rdf:type'",
            rusqlite::params![ob.property_iri],
            |row| row.get(0),
        ).unwrap_or(false);
        if !prop_exists {
            return Err(crate::owl::OwlError::ValidationError(format!(
                "property_iri '{}' in orderBy does not exist in the graph",
                ob.property_iri
            )));
        }
    }

    Ok(())
}

fn extract_self_ref(value: &str) -> Option<&str> {
    let v = value.trim();
    if v.starts_with("{{self.") && v.ends_with("}}") {
        Some(&v[7..v.len() - 2])
    } else {
        None
    }
}

fn resolve_self_value(conn: &Connection, owner_iri: &str, prop_iri: &str) -> Option<String> {
    conn.query_row(
        "SELECT COALESCE(object, object_value) FROM triples_current \
         WHERE subject = ? AND predicate = ? LIMIT 1",
        rusqlite::params![owner_iri, prop_iri],
        |row| row.get::<_, String>(0),
    )
    .ok()
}

fn is_numeric_str(v: &str) -> bool {
    v.parse::<f64>().is_ok()
}

/// Resolves a raw filter value string. Returns None if it is a self-ref that cannot be resolved
/// (which means the query should return an empty result set).
fn resolve_value(conn: &Connection, owner_iri: &str, raw: &str) -> Option<String> {
    if raw.trim() == "{{self.iri}}" {
        return Some(owner_iri.to_string());
    }
    if let Some(prop_ref) = extract_self_ref(raw) {
        resolve_self_value(conn, owner_iri, prop_ref)
    } else {
        Some(raw.to_string())
    }
}

pub fn evaluate_query(
    conn: &Connection,
    owner_iri: &str,
    config: &QueryConfig,
) -> Result<Vec<String>, crate::owl::OwlError> {
    select_matches(conn, owner_iri, config, None)
}

fn select_matches(
    conn: &Connection,
    owner_iri: &str,
    config: &QueryConfig,
    candidate: Option<(&str, Option<i64>)>,
) -> Result<Vec<String>, crate::owl::OwlError> {
    let mut sql = String::new();
    let mut params: Vec<Value> = Vec::new();
    if let Some((subject, Some(tx))) = candidate {
        // Only reconstruct facts for the changed subject. Use the same latest
        // subject/predicate group semantics as triples_current.
        sql.push_str(
            "WITH latest AS (
                SELECT predicate, MAX(tx) AS tx FROM triples
                WHERE subject=?1 AND tx<=?2 GROUP BY predicate
            ), triples_current AS MATERIALIZED (
                SELECT t.* FROM triples t JOIN latest l
                ON t.predicate=l.predicate AND t.tx=l.tx
                WHERE t.subject=?1 AND t.retracted=0
            ) ",
        );
        params.push(subject.to_owned().into());
        params.push(tx.into());
    }
    sql.push_str(
        "SELECT DISTINCT tc.subject FROM triples_current tc
         WHERE tc.predicate = 'rdf:type' AND tc.object = ?",
    );
    params.push(config.target_class.clone().into());
    if let Some((subject, None)) = candidate {
        sql.push_str(" AND tc.subject = ?");
        params.push(subject.to_owned().into());
    }

    for filter in &config.filters {
        let op = filter.operator.as_str();
        let prop = &filter.property_iri;

        match op {
            "exists" => {
                sql.push_str(
                    " AND EXISTS (SELECT 1 FROM triples_current f \
                     WHERE f.subject = tc.subject AND f.predicate = ?)",
                );
                params.push(prop.clone().into());
            }
            "not_exists" => {
                sql.push_str(
                    " AND NOT EXISTS (SELECT 1 FROM triples_current f \
                     WHERE f.subject = tc.subject AND f.predicate = ?)",
                );
                params.push(prop.clone().into());
            }
            "between" => {
                let from_raw = filter.value_from.as_deref().unwrap_or("");
                let to_raw = filter.value_to.as_deref().unwrap_or("");

                let Some(from_val) = resolve_value(conn, owner_iri, from_raw) else {
                    return Ok(vec![]);
                };
                let Some(to_val) = resolve_value(conn, owner_iri, to_raw) else {
                    return Ok(vec![]);
                };

                let cmp_expr = if is_numeric_str(&from_val) {
                    "COALESCE(CAST(f.object_integer AS REAL), f.object_number, CAST(f.object_value AS REAL)) \
                     BETWEEN CAST(? AS REAL) AND CAST(? AS REAL)"
                } else {
                    "COALESCE(f.object, f.object_value) BETWEEN ? AND ?"
                };
                sql.push_str(&format!(
                    " AND EXISTS (SELECT 1 FROM triples_current f \
                     WHERE f.subject = tc.subject AND f.predicate = ? AND {})",
                    cmp_expr
                ));
                params.push(prop.clone().into());
                params.push(from_val.into());
                params.push(to_val.into());
            }
            cmp_op => {
                let sql_op = match cmp_op {
                    "eq" => "=",
                    "neq" => "!=",
                    "gt" => ">",
                    "lt" => "<",
                    "gte" => ">=",
                    "lte" => "<=",
                    unknown => {
                        return Err(crate::owl::OwlError::ValidationError(format!(
                            "Unknown filter operator: '{}'",
                            unknown
                        )))
                    }
                };

                let raw_val = filter.value.as_deref().unwrap_or("");
                let Some(resolved) = resolve_value(conn, owner_iri, raw_val) else {
                    return Ok(vec![]);
                };

                let cmp_expr = if is_numeric_str(&resolved) {
                    format!(
                        "COALESCE(CAST(f.object_integer AS REAL), f.object_number, CAST(f.object_value AS REAL)) \
                         {} CAST(? AS REAL)",
                        sql_op
                    )
                } else {
                    format!("COALESCE(f.object, f.object_value) {} ?", sql_op)
                };

                sql.push_str(&format!(
                    " AND EXISTS (SELECT 1 FROM triples_current f \
                     WHERE f.subject = tc.subject AND f.predicate = ? AND {})",
                    cmp_expr
                ));
                params.push(prop.clone().into());
                params.push(resolved.into());
            }
        }
    }

    if !config.order_by.is_empty() {
        sql.push_str(" ORDER BY ");
        let mut parts: Vec<String> = Vec::with_capacity(config.order_by.len());
        for ob in &config.order_by {
            let dir = if ob.direction.eq_ignore_ascii_case("desc") {
                "DESC"
            } else {
                "ASC"
            };
            params.push(ob.property_iri.clone().into());
            parts.push(format!(
                "(SELECT COALESCE(f.object, f.object_value) FROM triples_current f \
                 WHERE f.subject = tc.subject AND f.predicate = ? LIMIT 1) {}",
                dir
            ));
        }
        sql.push_str(&parts.join(", "));
    }

    if let Some(limit) = config.limit {
        sql.push_str(&format!(" LIMIT {}", limit));
    }

    let mut stmt = conn
        .prepare(&sql)
        .map_err(|e| crate::owl::OwlError::DatabaseError(e.to_string()))?;

    let rows = stmt
        .query_map(rusqlite::params_from_iter(params.iter()), |row| {
            row.get::<_, String>(0)
        })
        .map_err(|e| crate::owl::OwlError::DatabaseError(e.to_string()))?;

    rows.collect::<rusqlite::Result<_>>()
        .map_err(|e| crate::owl::OwlError::DatabaseError(e.to_string()))
}


/// The owner and members observed by the query at the caller's snapshot.
pub struct QuerySnapshot {
    pub owner: String,
    pub config: QueryConfig,
    pub members: HashSet<String>,
    pub member_predicates: HashSet<String>,
}

impl QuerySnapshot {
    /// Uses the query's own filter SQL to check the subjects changed since the
    /// read. Ordering, limits and dynamic owner operands use the conservative
    /// predicate guard because a single subject cannot prove those results.
    pub fn changed_since(&self, conn: &Connection, since: i64) -> Result<bool, String> {
        use super::materialization::dependencies_changed_since;

        let current = super::current_snapshot_tx(conn)?;
        if since < 0 || since > current {
            return Err("invalid query snapshot".into());
        }
        if since == current {
            return Ok(false);
        }
        let mut selection = HashSet::from(["rdf:type".to_owned()]);
        let mut owner_keys = HashSet::new();
        for filter in &self.config.filters {
            selection.insert(filter.property_iri.clone());
            let operands = match filter.operator.as_str() {
                "exists" | "not_exists" => [None, None],
                "between" => [filter.value_from.as_deref(), filter.value_to.as_deref()],
                _ => [filter.value.as_deref(), None],
            };
            owner_keys.extend(operands.into_iter().flatten().filter_map(extract_self_ref)
                .filter(|property| *property != "iri"));
        }
        if !self.config.order_by.is_empty() || self.config.limit.is_some() || !owner_keys.is_empty() {
            selection.extend(self.config.order_by.iter().map(|order| order.property_iri.clone()));
            selection.extend(self.member_predicates.iter().cloned());
            let mut keys = owner_keys.into_iter().map(|p| (Some(self.owner.clone()), p.into()))
                .collect::<Vec<_>>();
            keys.extend(selection.into_iter().map(|p| (None, p)));
            return dependencies_changed_since(conn, since, &keys);
        }

        // Bound the work under the writer, including large transactions.
        // An incomplete scan cannot certify the old snapshot.
        const MAX_ROWS: usize = 2048;
        let mut stmt = conn.prepare_cached(
            "SELECT tx, subject, predicate FROM triples WHERE tx > ?1 ORDER BY tx LIMIT ?2"
        ).map_err(|e| e.to_string())?;
        let changes = stmt.query_map(rusqlite::params![since, (MAX_ROWS + 1) as i64], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?))
        }).map_err(|e| e.to_string())?;
        let mut checked = HashSet::new();
        for (index, change) in changes.enumerate() {
            if index == MAX_ROWS {
                return Ok(true);
            }
            let (tx, subject, predicate) = change.map_err(|e| e.to_string())?;
            let was_member = self.members.contains(&subject);
            if was_member && self.member_predicates.contains(&predicate) {
                return Ok(true);
            }
            if selection.contains(&predicate) && checked.insert((tx, subject.clone())) {
                let historical = (tx < current).then_some(tx);
                let matches = !select_matches(conn, &self.owner, &self.config, Some((&subject, historical)))
                    .map_err(|e| e.to_string())?.is_empty();
                if was_member != matches {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
}

impl QueryConfig {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }
}

#[cfg(test)]
#[path = "query_property_tests.rs"]
mod tests;
