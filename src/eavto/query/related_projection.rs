use rusqlite::{params_from_iter, types::Value as SqlValue, Connection};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_PROJECTION_ID: AtomicU64 = AtomicU64::new(1);

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

pub const MAX_RELATED_PROJECTION_PARENTS: usize = 100;
pub const MAX_RELATED_PROJECTION_FIELDS: usize = 25;
pub const MAX_RELATED_PROJECTION_PER_PARENT: usize = 10;
pub const MAX_RELATED_COLLECTION_PER_PARENT: usize = 50;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelatedProjectionField {
    pub key: String,
    pub predicate: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelatedProjectionRow {
    pub parent_iri: String,
    pub related_entity_iri: String,
    /// Scalar lexical values at the requested snapshot. Missing values are omitted.
    pub fields: BTreeMap<String, RelatedProjectionValue>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelatedProjectionValue {
    pub value: String,
    pub datatype: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelatedCollectionFieldKind {
    Literal,
    Iri,
    Any,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelatedCollectionField {
    pub key: String,
    pub predicate: String,
    pub kind: RelatedCollectionFieldKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelatedCollectionValue {
    Iri(String),
    Blank(String),
    Literal {
        value: String,
        datatype: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelatedCollectionCursor {
    pub parent_iri: String,
    pub sort_value: String,
    pub related_entity_iri: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelatedCollectionItem {
    pub related_entity_iri: String,
    pub sort_value: String,
    pub fields: BTreeMap<String, RelatedCollectionValue>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelatedCollectionPage {
    pub parent_iri: String,
    pub items: Vec<RelatedCollectionItem>,
    /// Exact number of matching related entities before applying this page's cursor.
    pub total_count: usize,
    pub has_more: bool,
    pub next_cursor: Option<RelatedCollectionCursor>,
}

fn get_related_collection_pages_current_snapshot(
    conn: &Connection,
    parent_iris: &[String],
    relation_predicate: &str,
    direction: &str,
    related_class_iri: &str,
    order_by_predicate: &str,
    order_direction: &str,
    after_cursors: &[RelatedCollectionCursor],
    fields: &[RelatedCollectionField],
    limit_per_parent: usize,
    snapshot_tx: i64,
) -> Result<Option<Vec<RelatedCollectionPage>>> {
    let parent_values = (0..parent_iris.len())
        .map(|index| format!("(?{})", index + 1))
        .collect::<Vec<_>>()
        .join(", ");
    let relation_param = parent_iris.len() + 1;
    let class_param = relation_param + 1;
    let order_param = class_param + 1;
    let snapshot_param = order_param + 1;
    let limit_param = snapshot_param + 1;
    let cursor_param = limit_param + 1;
    let field_param = cursor_param + parent_iris.len() * 3;
    let cursor_values = parent_iris
        .iter()
        .enumerate()
        .map(|(index, _)| {
            let first = cursor_param + index * 3;
            format!("(?{first}, ?{}, ?{})", first + 1, first + 2)
        })
        .collect::<Vec<_>>()
        .join(", ");

    let (related_expression, parent_expression, relation_join) = if direction == "incoming" {
        ("t.subject", "t.object", "t.object = parents.parent_iri")
    } else {
        ("t.object", "t.subject", "t.subject = parents.parent_iri")
    };
    let relation_index = if direction == "incoming" {
        "idx_cur_pos"
    } else {
        "idx_cur_spo"
    };
    let order_sql = if order_direction == "asc" {
        "ASC"
    } else {
        "DESC"
    };
    let cursor_sort_operator = if order_direction == "asc" { ">" } else { "<" };
    let projections = fields
        .iter()
        .enumerate()
        .map(|(index, field)| {
            let parameter = field_param + index;
            let type_filter = match field.kind {
                RelatedCollectionFieldKind::Literal => "p.object_type = 'literal'",
                RelatedCollectionFieldKind::Iri => "p.object_type = 'iri'",
                RelatedCollectionFieldKind::Any => {
                    "p.object_type IN ('literal', 'iri', 'blank')"
                }
            };
            let lexical = "COALESCE(p.object_value, CAST(p.object_integer AS TEXT), CAST(p.object_number AS TEXT), CAST(p.object_boolean AS TEXT), p.object)";
            format!(
                "(SELECT CASE WHEN p.object_type = 'literal' THEN {lexical} ELSE p.object END
                  FROM triples p INDEXED BY idx_cur_spo
                  WHERE p.subject = page_rows.related_iri
                    AND p.predicate = ?{parameter}
                    AND p.is_current = 1 AND p.retracted = 0
                    AND {type_filter}
                  ORDER BY {lexical}, p.object_type, p.object_datatype
                  LIMIT 1) AS field_{index}_value,
                 (SELECT p.object_type
                    FROM triples p INDEXED BY idx_cur_spo
                   WHERE p.subject = page_rows.related_iri
                     AND p.predicate = ?{parameter}
                     AND p.is_current = 1 AND p.retracted = 0
                     AND {type_filter}
                   ORDER BY {lexical}, p.object_type, p.object_datatype
                   LIMIT 1) AS field_{index}_type,
                 (SELECT p.object_datatype
                    FROM triples p INDEXED BY idx_cur_spo
                   WHERE p.subject = page_rows.related_iri
                     AND p.predicate = ?{parameter}
                     AND p.is_current = 1 AND p.retracted = 0
                     AND p.object_type = 'literal'
                   ORDER BY {lexical}, p.object_datatype
                   LIMIT 1) AS field_{index}_datatype"
            )
        })
        .collect::<Vec<_>>()
        .join(",\n                ");

    let sql = format!(
        "WITH current_snapshot AS MATERIALIZED (
            SELECT COALESCE(MAX(tx), 0) AS max_tx FROM triples
         ),
         parents(parent_iri) AS (VALUES {parent_values}),
         cursors(parent_iri, sort_value, related_iri) AS (VALUES {cursor_values}),
         relation_values AS (
            SELECT {related_expression} AS related_iri, {parent_expression} AS parent_iri
              FROM parents CROSS JOIN current_snapshot CROSS JOIN triples t INDEXED BY {relation_index}
             WHERE current_snapshot.max_tx = ?{snapshot_param}
               AND {relation_join} AND t.predicate = ?{relation_param}
               AND t.object_type = 'iri' AND t.is_current = 1 AND t.retracted = 0
         ),
         related_entities AS (
            SELECT DISTINCT related_iri FROM relation_values
         ),
         typed AS (
            SELECT e.related_iri
              FROM related_entities e CROSS JOIN triples t INDEXED BY idx_cur_spo
             WHERE t.subject = e.related_iri AND t.predicate = 'rdf:type'
               AND t.object = ?{class_param} AND t.object_type = 'iri'
               AND t.is_current = 1 AND t.retracted = 0
         ),
         order_values AS (
            SELECT e.related_iri,
                   MIN(COALESCE(t.object_value, CAST(t.object_integer AS TEXT),
                                CAST(t.object_number AS TEXT), CAST(t.object_boolean AS TEXT), t.object)) AS order_value
              FROM related_entities e CROSS JOIN triples t INDEXED BY idx_cur_spo
             WHERE t.subject = e.related_iri AND t.predicate = ?{order_param}
               AND t.is_current = 1 AND t.retracted = 0
             GROUP BY e.related_iri
         ),
         candidates AS (
            SELECT parents.parent_iri, relation_values.related_iri, order_values.order_value
              FROM parents
              JOIN relation_values ON relation_values.parent_iri = parents.parent_iri
              JOIN typed ON typed.related_iri = relation_values.related_iri
              JOIN order_values ON order_values.related_iri = relation_values.related_iri
         ),
         parent_totals AS (
            SELECT parent_iri, COUNT(*) AS total_count FROM candidates GROUP BY parent_iri
         ),
         after_cursor AS (
            SELECT candidates.parent_iri, candidates.related_iri, candidates.order_value
              FROM candidates JOIN cursors ON cursors.parent_iri = candidates.parent_iri
             WHERE cursors.sort_value IS NULL
                OR candidates.order_value {cursor_sort_operator} cursors.sort_value
                OR (candidates.order_value = cursors.sort_value
                    AND candidates.related_iri > cursors.related_iri)
         ),
         ranked AS (
            SELECT parent_iri, related_iri, order_value,
                   ROW_NUMBER() OVER (PARTITION BY parent_iri ORDER BY order_value {order_sql}, related_iri ASC) AS rank
              FROM after_cursor
         ),
         page_rows AS (
            SELECT parent_iri, related_iri, order_value, rank
              FROM ranked WHERE rank <= ?{limit_param}
         ),
         page_projected AS (
            SELECT page_rows.parent_iri, page_rows.related_iri, page_rows.order_value, page_rows.rank,
                   {projections}
              FROM page_rows
         )
         SELECT current_snapshot.max_tx = ?{snapshot_param}, parents.parent_iri,
                COALESCE(parent_totals.total_count, 0), page_projected.related_iri,
                page_projected.order_value, page_projected.rank, {field_columns}
           FROM parents CROSS JOIN current_snapshot
           LEFT JOIN parent_totals ON parent_totals.parent_iri = parents.parent_iri
           LEFT JOIN page_projected ON page_projected.parent_iri = parents.parent_iri
          ORDER BY parents.parent_iri ASC, page_projected.rank ASC",
        field_columns = fields
            .iter()
            .enumerate()
            .map(|(index, _)| format!("page_projected.field_{index}_value, page_projected.field_{index}_type, page_projected.field_{index}_datatype"))
            .collect::<Vec<_>>()
            .join(", ")
    );

    let cursor_by_parent = after_cursors
        .iter()
        .map(|cursor| (cursor.parent_iri.as_str(), cursor))
        .collect::<std::collections::HashMap<_, _>>();
    let mut params = parent_iris
        .iter()
        .cloned()
        .map(SqlValue::Text)
        .collect::<Vec<_>>();
    params.extend([
        SqlValue::Text(relation_predicate.to_string()),
        SqlValue::Text(related_class_iri.to_string()),
        SqlValue::Text(order_by_predicate.to_string()),
        SqlValue::Integer(snapshot_tx),
        SqlValue::Integer((limit_per_parent + 1) as i64),
    ]);
    for parent_iri in parent_iris {
        if let Some(cursor) = cursor_by_parent.get(parent_iri.as_str()) {
            params.extend([
                SqlValue::Text(parent_iri.clone()),
                SqlValue::Text(cursor.sort_value.clone()),
                SqlValue::Text(cursor.related_entity_iri.clone()),
            ]);
        } else {
            params.extend([
                SqlValue::Text(parent_iri.clone()),
                SqlValue::Null,
                SqlValue::Null,
            ]);
        }
    }
    params.extend(
        fields
            .iter()
            .map(|field| SqlValue::Text(field.predicate.clone())),
    );

    let mut stmt = conn.prepare(&sql)?;
    let mut pages = parent_iris
        .iter()
        .map(|parent_iri| {
            (
                parent_iri.clone(),
                RelatedCollectionPage {
                    parent_iri: parent_iri.clone(),
                    items: Vec::new(),
                    total_count: 0,
                    has_more: false,
                    next_cursor: None,
                },
            )
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    let mut snapshot_is_current = true;
    let rows = stmt.query_map(params_from_iter(params), |row| {
        let is_current: bool = row.get(0)?;
        let parent_iri: String = row.get(1)?;
        let total_count: i64 = row.get(2)?;
        let related_entity_iri: Option<String> = row.get(3)?;
        let sort_value: Option<String> = row.get(4)?;
        if !is_current {
            snapshot_is_current = false;
        }
        if let Some(page) = pages.get_mut(&parent_iri) {
            page.total_count = total_count.max(0) as usize;
            if let (Some(related_entity_iri), Some(sort_value)) = (related_entity_iri, sort_value) {
                let mut projected_fields = BTreeMap::new();
                for (index, field) in fields.iter().enumerate() {
                    let value_col = 6 + index * 3;
                    let value: Option<String> = row.get(value_col)?;
                    let kind: Option<String> = row.get(value_col + 1)?;
                    let datatype: Option<String> = row.get(value_col + 2)?;
                    if let (Some(value), Some(kind)) = (value, kind) {
                        let projected = match kind.as_str() {
                            "iri" => RelatedCollectionValue::Iri(value),
                            "blank" => RelatedCollectionValue::Blank(value),
                            "literal" => RelatedCollectionValue::Literal { value, datatype },
                            _ => continue,
                        };
                        projected_fields.insert(field.key.clone(), projected);
                    }
                }
                page.items.push(RelatedCollectionItem {
                    related_entity_iri,
                    sort_value,
                    fields: projected_fields,
                });
            }
        }
        Ok(())
    })?;
    for result in rows {
        result?;
    }
    if !snapshot_is_current {
        return Ok(None);
    }
    for page in pages.values_mut() {
        if page.items.len() > limit_per_parent {
            page.items.pop();
            page.has_more = true;
            page.next_cursor = page.items.last().map(|item| RelatedCollectionCursor {
                parent_iri: page.parent_iri.clone(),
                sort_value: item.sort_value.clone(),
                related_entity_iri: item.related_entity_iri.clone(),
            });
        }
    }
    Ok(Some(pages.into_values().collect()))
}

/// Loads a bounded page of related entities for each bounded parent, including exact
/// per-parent totals and selected fields from one immutable snapshot. Pagination cursors
/// are independent per parent. All relationships, types, order values, and projected
/// fields use their latest fact at or before `snapshot_tx`, so writes/retractions after
/// that snapshot do not change the returned pages.
pub fn get_related_collection_pages(
    conn: &Connection,
    parent_iris: &[String],
    relation_predicate: &str,
    direction: &str,
    related_class_iri: &str,
    order_by_predicate: &str,
    order_direction: &str,
    after_cursors: &[RelatedCollectionCursor],
    fields: &[RelatedCollectionField],
    limit_per_parent: usize,
    snapshot_tx: i64,
) -> Result<Vec<RelatedCollectionPage>> {
    if parent_iris.is_empty() || parent_iris.len() > MAX_RELATED_PROJECTION_PARENTS {
        return Err(invalid_input(format!(
            "parent page must contain 1..={MAX_RELATED_PROJECTION_PARENTS} entities"
        )));
    }
    if parent_iris.iter().any(|parent| parent.trim().is_empty())
        || parent_iris
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len()
            != parent_iris.len()
    {
        return Err(invalid_input("parent IRIs must be non-empty and unique"));
    }
    if !matches!(direction, "incoming" | "outgoing") {
        return Err(invalid_input("direction must be 'incoming' or 'outgoing'"));
    }
    if !matches!(order_direction, "asc" | "desc") {
        return Err(invalid_input("order_direction must be 'asc' or 'desc'"));
    }
    if relation_predicate.is_empty()
        || related_class_iri.is_empty()
        || order_by_predicate.is_empty()
        || snapshot_tx < 0
    {
        return Err(invalid_input(
            "relation, class, ordering, and snapshot are required",
        ));
    }
    if fields.is_empty() || fields.len() > MAX_RELATED_PROJECTION_FIELDS {
        return Err(invalid_input(format!(
            "projection must contain 1..={MAX_RELATED_PROJECTION_FIELDS} fields"
        )));
    }
    if limit_per_parent == 0 || limit_per_parent > MAX_RELATED_COLLECTION_PER_PARENT {
        return Err(invalid_input(format!(
            "limit_per_parent must be 1..={MAX_RELATED_COLLECTION_PER_PARENT}"
        )));
    }
    let parent_set = parent_iris
        .iter()
        .map(String::as_str)
        .collect::<std::collections::HashSet<_>>();
    let mut cursor_parents = std::collections::HashSet::new();
    if after_cursors.iter().any(|cursor| {
        !parent_set.contains(cursor.parent_iri.as_str())
            || cursor.sort_value.is_empty()
            || cursor.related_entity_iri.is_empty()
            || !cursor_parents.insert(cursor.parent_iri.as_str())
    }) {
        return Err(invalid_input(
            "cursors must be unique, non-empty, and belong to the requested parents",
        ));
    }
    let mut field_keys = std::collections::HashSet::new();
    if fields.iter().any(|field| {
        field.key.trim().is_empty()
            || field.predicate.trim().is_empty()
            || !field_keys.insert(field.key.as_str())
    }) {
        return Err(invalid_input(
            "projection fields must have unique non-empty keys and predicates",
        ));
    }

    let projection_started = std::time::Instant::now();
    let projection_id = NEXT_PROJECTION_ID.fetch_add(1, Ordering::Relaxed);
    let current_attempt_started = std::time::Instant::now();
    let current_pages = get_related_collection_pages_current_snapshot(
        conn,
        parent_iris,
        relation_predicate,
        direction,
        related_class_iri,
        order_by_predicate,
        order_direction,
        after_cursors,
        fields,
        limit_per_parent,
        snapshot_tx,
    )?;
    let current_attempt_ms = current_attempt_started.elapsed().as_millis();
    if let Some(pages) = current_pages {
        if current_attempt_ms >= 100 {
            crate::diagnostics::log_backend("info", &format!(
                "[EAVTO] related_collection request_id={projection_id} snapshot_path=current current_attempt_ms={current_attempt_ms} total_ms={}",
                projection_started.elapsed().as_millis()
            ));
        }
        return Ok(pages);
    }

    let historical_started = std::time::Instant::now();

    let parent_values = (0..parent_iris.len())
        .map(|index| format!("(?{})", index + 1))
        .collect::<Vec<_>>()
        .join(", ");
    let relation_param = parent_iris.len() + 1;
    let class_param = relation_param + 1;
    let order_param = class_param + 1;
    let snapshot_param = order_param + 1;
    let limit_param = snapshot_param + 1;
    let cursor_param = limit_param + 1;
    let cursor_values = parent_iris
        .iter()
        .enumerate()
        .map(|(index, _)| {
            let first = cursor_param + index * 3;
            format!("(?{first}, ?{}, ?{})", first + 1, first + 2)
        })
        .collect::<Vec<_>>()
        .join(", ");
    let field_param = cursor_param + parent_iris.len() * 3;

    let (related_expression, parent_expression, relation_parent_join) = if direction == "incoming" {
        ("t.subject", "t.object", "t.object = parents.parent_iri")
    } else {
        ("t.object", "t.subject", "t.subject = parents.parent_iri")
    };
    let order_sql = if order_direction == "asc" {
        "ASC"
    } else {
        "DESC"
    };
    let cursor_sort_operator = if order_direction == "asc" { ">" } else { "<" };

    let projections = fields
        .iter()
        .enumerate()
        .map(|(index, field)| {
            let predicate_param = field_param + index;
            let type_filter = match field.kind {
                RelatedCollectionFieldKind::Literal => "p.object_type = 'literal'",
                RelatedCollectionFieldKind::Iri => "p.object_type = 'iri'",
                RelatedCollectionFieldKind::Any => {
                    "p.object_type IN ('literal', 'iri', 'blank')"
                }
            };
            let lexical = "COALESCE(p.object_value, CAST(p.object_integer AS TEXT), CAST(p.object_number AS TEXT), CAST(p.object_boolean AS TEXT), p.object)";
            let selected_value = format!(
                "(SELECT CASE WHEN p.object_type = 'literal' THEN {lexical} ELSE p.object END
                   FROM triples p
                  WHERE p.subject = page_rows.related_iri
                    AND p.predicate = ?{predicate_param}
                    AND {type_filter}
                    AND p.tx = (SELECT MAX(p2.tx) FROM triples p2
                                 WHERE p2.subject = p.subject AND p2.predicate = p.predicate
                                   AND p2.tx <= ?{snapshot_param})
                    AND p.retracted = 0
                  ORDER BY {lexical}, p.object_type, p.object_datatype
                  LIMIT 1) AS field_{index}_value"
            );
            let selected_type = format!(
                "(SELECT p.object_type FROM triples p
                  WHERE p.subject = page_rows.related_iri
                    AND p.predicate = ?{predicate_param}
                    AND {type_filter}
                    AND p.tx = (SELECT MAX(p2.tx) FROM triples p2
                                 WHERE p2.subject = p.subject AND p2.predicate = p.predicate
                                   AND p2.tx <= ?{snapshot_param})
                    AND p.retracted = 0
                  ORDER BY {lexical}, p.object_type, p.object_datatype
                  LIMIT 1) AS field_{index}_type"
            );
            let selected_datatype = format!(
                "(SELECT p.object_datatype FROM triples p
                  WHERE p.subject = page_rows.related_iri
                    AND p.predicate = ?{predicate_param}
                    AND p.object_type = 'literal'
                    AND p.tx = (SELECT MAX(p2.tx) FROM triples p2
                                 WHERE p2.subject = p.subject AND p2.predicate = p.predicate
                                   AND p2.tx <= ?{snapshot_param})
                    AND p.retracted = 0
                  ORDER BY {lexical}, p.object_datatype
                  LIMIT 1) AS field_{index}_datatype"
            );
            format!("{selected_value}, {selected_type}, {selected_datatype}")
        })
        .collect::<Vec<_>>()
        .join(",\n                ");

    let sql = format!(
        "WITH parents(parent_iri) AS (VALUES {parent_values}),
         cursors(parent_iri, sort_value, related_iri) AS (VALUES {cursor_values}),
         latest_relation AS (
            SELECT t.subject, MAX(t.tx) AS group_tx
              FROM parents JOIN triples t ON {relation_parent_join}
             WHERE t.predicate = ?{relation_param} AND t.tx <= ?{snapshot_param}
             GROUP BY t.subject
         ), relation_values AS (
            SELECT {related_expression} AS related_iri, {parent_expression} AS parent_iri
              FROM latest_relation lr JOIN triples t
                ON t.subject = lr.subject AND t.predicate = ?{relation_param} AND t.tx = lr.group_tx
             WHERE t.retracted = 0 AND t.object_type = 'iri'
         ), related_entities AS (
            SELECT DISTINCT related_iri FROM relation_values
         ), latest_type AS (
            SELECT t.subject, MAX(t.tx) AS group_tx
              FROM related_entities e JOIN triples t ON t.subject = e.related_iri
             WHERE t.predicate = 'rdf:type' AND t.tx <= ?{snapshot_param}
             GROUP BY t.subject
         ), typed AS (
            SELECT t.subject AS related_iri FROM latest_type ty JOIN triples t
              ON t.subject = ty.subject AND t.predicate = 'rdf:type' AND t.tx = ty.group_tx
             WHERE t.object = ?{class_param} AND t.object_type = 'iri' AND t.retracted = 0
         ), latest_order AS (
            SELECT t.subject, MAX(t.tx) AS group_tx
              FROM related_entities e JOIN triples t ON t.subject = e.related_iri
             WHERE t.predicate = ?{order_param} AND t.tx <= ?{snapshot_param}
             GROUP BY t.subject
         ), order_values AS (
            SELECT t.subject AS related_iri,
                   MIN(COALESCE(t.object_value, CAST(t.object_integer AS TEXT),
                                CAST(t.object_number AS TEXT), CAST(t.object_boolean AS TEXT), t.object)) AS order_value
              FROM latest_order lo JOIN triples t
                ON t.subject = lo.subject AND t.predicate = ?{order_param} AND t.tx = lo.group_tx
             WHERE t.retracted = 0
             GROUP BY t.subject
         ), candidates AS (
            SELECT parents.parent_iri, relation_values.related_iri, order_values.order_value
              FROM parents JOIN relation_values ON relation_values.parent_iri = parents.parent_iri
              JOIN typed ON typed.related_iri = relation_values.related_iri
              JOIN order_values ON order_values.related_iri = relation_values.related_iri
         ), parent_totals AS (
            SELECT parent_iri, COUNT(*) AS total_count FROM candidates GROUP BY parent_iri
         ), after_cursor AS (
            SELECT candidates.parent_iri, candidates.related_iri, candidates.order_value
              FROM candidates JOIN cursors ON cursors.parent_iri = candidates.parent_iri
             WHERE cursors.sort_value IS NULL
                OR candidates.order_value {cursor_sort_operator} cursors.sort_value
                OR (candidates.order_value = cursors.sort_value
                    AND candidates.related_iri > cursors.related_iri)
         ), ranked AS (
            SELECT parent_iri, related_iri, order_value,
                   ROW_NUMBER() OVER (PARTITION BY parent_iri ORDER BY order_value {order_sql}, related_iri ASC) AS rank
              FROM after_cursor
         ), page_rows AS (
            SELECT parent_iri, related_iri, order_value, rank
              FROM ranked WHERE rank <= ?{limit_param}
         ), page_projected AS (
            SELECT page_rows.parent_iri, page_rows.related_iri, page_rows.order_value, page_rows.rank,
                   {projections}
              FROM page_rows
         )
         SELECT parents.parent_iri, COALESCE(parent_totals.total_count, 0),
                page_projected.related_iri, page_projected.order_value, page_projected.rank, {field_columns}
           FROM parents
           LEFT JOIN parent_totals ON parent_totals.parent_iri = parents.parent_iri
           LEFT JOIN page_projected ON page_projected.parent_iri = parents.parent_iri
          ORDER BY parents.parent_iri ASC, page_projected.rank ASC",
        field_columns = fields
            .iter()
            .enumerate()
            .map(|(index, _)| format!("page_projected.field_{index}_value, page_projected.field_{index}_type, page_projected.field_{index}_datatype"))
            .collect::<Vec<_>>()
            .join(", ")
    );

    let cursor_by_parent = after_cursors
        .iter()
        .map(|cursor| (cursor.parent_iri.as_str(), cursor))
        .collect::<std::collections::HashMap<_, _>>();
    let mut params = parent_iris
        .iter()
        .cloned()
        .map(SqlValue::Text)
        .collect::<Vec<_>>();
    params.extend([
        SqlValue::Text(relation_predicate.to_string()),
        SqlValue::Text(related_class_iri.to_string()),
        SqlValue::Text(order_by_predicate.to_string()),
        SqlValue::Integer(snapshot_tx),
        SqlValue::Integer((limit_per_parent + 1) as i64),
    ]);
    for parent_iri in parent_iris {
        if let Some(cursor) = cursor_by_parent.get(parent_iri.as_str()) {
            params.extend([
                SqlValue::Text(parent_iri.clone()),
                SqlValue::Text(cursor.sort_value.clone()),
                SqlValue::Text(cursor.related_entity_iri.clone()),
            ]);
        } else {
            params.extend([
                SqlValue::Text(parent_iri.clone()),
                SqlValue::Null,
                SqlValue::Null,
            ]);
        }
    }
    params.extend(
        fields
            .iter()
            .map(|field| SqlValue::Text(field.predicate.clone())),
    );

    let mut pages = parent_iris
        .iter()
        .map(|parent_iri| {
            (
                parent_iri.clone(),
                RelatedCollectionPage {
                    parent_iri: parent_iri.clone(),
                    items: Vec::new(),
                    total_count: 0,
                    has_more: false,
                    next_cursor: None,
                },
            )
        })
        .collect::<std::collections::BTreeMap<_, _>>();

    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(params_from_iter(params), |row| {
        let parent_iri: String = row.get(0)?;
        let total_count: i64 = row.get(1)?;
        let related_entity_iri: Option<String> = row.get(2)?;
        let sort_value: Option<String> = row.get(3)?;
        if let Some(page) = pages.get_mut(&parent_iri) {
            page.total_count = total_count.max(0) as usize;
            if let (Some(related_entity_iri), Some(sort_value)) = (related_entity_iri, sort_value) {
                let mut projected_fields = BTreeMap::new();
                for (index, field) in fields.iter().enumerate() {
                    let value_col = 5 + index * 3;
                    let value: Option<String> = row.get(value_col)?;
                    let kind: Option<String> = row.get(value_col + 1)?;
                    let datatype: Option<String> = row.get(value_col + 2)?;
                    if let (Some(value), Some(kind)) = (value, kind) {
                        let projected = match kind.as_str() {
                            "iri" => RelatedCollectionValue::Iri(value),
                            "blank" => RelatedCollectionValue::Blank(value),
                            "literal" => RelatedCollectionValue::Literal { value, datatype },
                            _ => continue,
                        };
                        projected_fields.insert(field.key.clone(), projected);
                    }
                }
                page.items.push(RelatedCollectionItem {
                    related_entity_iri,
                    sort_value,
                    fields: projected_fields,
                });
            }
        }
        Ok(parent_iri)
    })?;
    for result in rows {
        result?;
    }

    for page in pages.values_mut() {
        if page.items.len() > limit_per_parent {
            page.items.pop();
            page.has_more = true;
            page.next_cursor = page.items.last().map(|item| RelatedCollectionCursor {
                parent_iri: page.parent_iri.clone(),
                sort_value: item.sort_value.clone(),
                related_entity_iri: item.related_entity_iri.clone(),
            });
        }
    }

    let historical_ms = historical_started.elapsed().as_millis();
    if projection_started.elapsed().as_millis() >= 100 {
        crate::diagnostics::log_backend("info", &format!(
            "[EAVTO] related_collection request_id={projection_id} snapshot_path=historical current_attempt_ms={current_attempt_ms} historical_ms={historical_ms} total_ms={}",
            projection_started.elapsed().as_millis()
        ));
    }
    Ok(pages.into_values().collect())
}

/// Returns a bounded set of related entities for a bounded parent page. One SQL query
/// ranks candidates independently per parent, applies `limit_per_parent`, and projects
/// scalar fields at the same immutable snapshot.
pub fn get_related_projection_page(
    conn: &Connection,
    parent_iris: &[String],
    relation_predicate: &str,
    direction: &str,
    related_class_iri: &str,
    order_by_predicate: &str,
    order_direction: &str,
    fields: &[RelatedProjectionField],
    limit_per_parent: usize,
    snapshot_tx: i64,
) -> Result<Vec<RelatedProjectionRow>> {
    if parent_iris.is_empty() || parent_iris.len() > MAX_RELATED_PROJECTION_PARENTS {
        return Err(invalid_input(format!(
            "parent page must contain 1..={MAX_RELATED_PROJECTION_PARENTS} entities"
        )));
    }
    if !matches!(direction, "incoming" | "outgoing") {
        return Err(invalid_input("direction must be 'incoming' or 'outgoing'"));
    }
    if !matches!(order_direction, "asc" | "desc") {
        return Err(invalid_input("order_direction must be 'asc' or 'desc'"));
    }
    if relation_predicate.is_empty()
        || related_class_iri.is_empty()
        || order_by_predicate.is_empty()
        || snapshot_tx < 0
    {
        return Err(invalid_input(
            "relation, class, ordering, and snapshot are required",
        ));
    }
    if fields.is_empty() || fields.len() > MAX_RELATED_PROJECTION_FIELDS {
        return Err(invalid_input(format!(
            "projection must contain 1..={MAX_RELATED_PROJECTION_FIELDS} fields"
        )));
    }
    if limit_per_parent == 0 || limit_per_parent > MAX_RELATED_PROJECTION_PER_PARENT {
        return Err(invalid_input(format!(
            "limit_per_parent must be 1..={MAX_RELATED_PROJECTION_PER_PARENT}"
        )));
    }
    let mut seen = std::collections::HashSet::new();
    if fields.iter().any(|field| {
        field.key.trim().is_empty()
            || field.predicate.trim().is_empty()
            || !seen.insert(field.key.as_str())
    }) {
        return Err(invalid_input(
            "projection fields must have unique non-empty keys and predicates",
        ));
    }

    let parent_values = (0..parent_iris.len())
        .map(|index| format!("(?{})", index + 1))
        .collect::<Vec<_>>()
        .join(", ");
    let relation_param = parent_iris.len() + 1;
    let class_param = relation_param + 1;
    let order_param = class_param + 1;
    let snapshot_param = order_param + 1;
    let per_parent_param = snapshot_param + 1;
    let mut field_param = per_parent_param + 1;

    let (related_expression, parent_expression) = if direction == "incoming" {
        ("t.subject", "t.object")
    } else {
        ("t.object", "t.subject")
    };
    let relation_parent_join = if direction == "incoming" {
        "t.object = parents.parent_iri"
    } else {
        "t.subject = parents.parent_iri"
    };
    let order_sql = if order_direction == "asc" {
        "ASC"
    } else {
        "DESC"
    };
    let projections = fields
        .iter()
        .map(|field| {
            let parameter = field_param;
            field_param += 1;
            format!(
                "(SELECT COALESCE(p.object_value, CAST(p.object_integer AS TEXT), CAST(p.object_number AS TEXT))
                   FROM triples p
                  WHERE p.subject = ranked.related_iri
                    AND p.predicate = ?{parameter}
                    AND p.object_type = 'literal'
                    AND p.tx = (SELECT MAX(p2.tx) FROM triples p2
                                 WHERE p2.subject = p.subject AND p2.predicate = p.predicate
                                   AND p2.tx <= ?{snapshot_param})
                    AND p.retracted = 0
                  ORDER BY COALESCE(p.object_value, CAST(p.object_integer AS TEXT), CAST(p.object_number AS TEXT))
                  LIMIT 1) AS field_{},
                 (SELECT p.object_datatype
                    FROM triples p
                   WHERE p.subject = ranked.related_iri
                     AND p.predicate = ?{parameter}
                     AND p.object_type = 'literal'
                     AND p.tx = (SELECT MAX(p2.tx) FROM triples p2
                                  WHERE p2.subject = p.subject AND p2.predicate = p.predicate
                                    AND p2.tx <= ?{snapshot_param})
                     AND p.retracted = 0
                   ORDER BY COALESCE(p.object_value, CAST(p.object_integer AS TEXT), CAST(p.object_number AS TEXT))
                   LIMIT 1) AS field_{}_datatype",
                fields.iter().position(|candidate| candidate.key == field.key).unwrap()
                , fields.iter().position(|candidate| candidate.key == field.key).unwrap()
            )
        })
        .collect::<Vec<_>>()
        .join(",\n                ");

    let sql = format!(
        "WITH parents(parent_iri) AS (VALUES {parent_values}),
         latest_relation AS (
            SELECT t.subject, MAX(t.tx) AS group_tx
              FROM parents JOIN triples t ON {relation_parent_join}
             WHERE t.predicate = ?{relation_param} AND t.tx <= ?{snapshot_param}
             GROUP BY t.subject
         ), relation_values AS (
            SELECT {related_expression} AS related_iri, {parent_expression} AS parent_iri
              FROM latest_relation lr JOIN triples t
                ON t.subject = lr.subject AND t.predicate = ?{relation_param} AND t.tx = lr.group_tx
             WHERE t.retracted = 0 AND t.object_type = 'iri'
         ), related_entities AS (
            SELECT DISTINCT related_iri FROM relation_values
         ), latest_type AS (
            SELECT t.subject, MAX(t.tx) AS group_tx
              FROM related_entities e JOIN triples t ON t.subject = e.related_iri
             WHERE t.predicate = 'rdf:type' AND t.tx <= ?{snapshot_param}
             GROUP BY t.subject
         ), typed AS (
            SELECT t.subject AS related_iri FROM latest_type ty JOIN triples t
              ON t.subject = ty.subject AND t.predicate = 'rdf:type' AND t.tx = ty.group_tx
             WHERE t.object = ?{class_param} AND t.object_type = 'iri' AND t.retracted = 0
         ), latest_order AS (
            SELECT t.subject, MAX(t.tx) AS group_tx
              FROM related_entities e JOIN triples t ON t.subject = e.related_iri
             WHERE t.predicate = ?{order_param} AND t.tx <= ?{snapshot_param}
             GROUP BY t.subject
         ), order_values AS (
            SELECT t.subject AS related_iri,
                   MIN(COALESCE(t.object_value, CAST(t.object_integer AS TEXT), CAST(t.object_number AS TEXT), t.object)) AS order_value
              FROM latest_order lo JOIN triples t
                ON t.subject = lo.subject AND t.predicate = ?{order_param} AND t.tx = lo.group_tx
             WHERE t.retracted = 0
             GROUP BY t.subject
         ), candidates AS (
            SELECT parents.parent_iri, relation_values.related_iri, order_values.order_value
              FROM parents JOIN relation_values ON relation_values.parent_iri = parents.parent_iri
              JOIN typed ON typed.related_iri = relation_values.related_iri
              JOIN order_values ON order_values.related_iri = relation_values.related_iri
         ), ranked AS (
            SELECT parent_iri, related_iri, order_value,
                   ROW_NUMBER() OVER (PARTITION BY parent_iri ORDER BY order_value {order_sql}, related_iri ASC) AS rank
              FROM candidates
         ), limited AS (
            SELECT parent_iri, related_iri FROM ranked WHERE rank <= ?{per_parent_param}
         )
         SELECT ranked.parent_iri, ranked.related_iri, {projections}
           FROM limited AS ranked
          ORDER BY ranked.parent_iri ASC, ranked.related_iri ASC"
    );

    let mut params = parent_iris
        .iter()
        .cloned()
        .map(SqlValue::Text)
        .collect::<Vec<_>>();
    params.extend([
        SqlValue::Text(relation_predicate.to_string()),
        SqlValue::Text(related_class_iri.to_string()),
        SqlValue::Text(order_by_predicate.to_string()),
        SqlValue::Integer(snapshot_tx),
        SqlValue::Integer(limit_per_parent as i64),
    ]);
    params.extend(
        fields
            .iter()
            .map(|field| SqlValue::Text(field.predicate.clone())),
    );

    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt
        .query_map(params_from_iter(params), |row| {
            let mut projected_fields = BTreeMap::new();
            for (index, field) in fields.iter().enumerate() {
                let value: Option<String> = row.get(index * 2 + 2)?;
                let datatype: Option<String> = row.get(index * 2 + 3)?;
                if let Some(value) = value {
                    projected_fields.insert(
                        field.key.clone(),
                        RelatedProjectionValue { value, datatype },
                    );
                }
            }
            Ok(RelatedProjectionRow {
                parent_iri: row.get(0)?,
                related_entity_iri: row.get(1)?,
                fields: projected_fields,
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(rows)
}

fn invalid_input(message: impl Into<String>) -> Box<dyn std::error::Error> {
    Box::new(std::io::Error::new(
        std::io::ErrorKind::InvalidInput,
        message.into(),
    ))
}
