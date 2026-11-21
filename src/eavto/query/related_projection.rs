use rusqlite::{params_from_iter, types::Value as SqlValue, Connection};
use std::collections::BTreeMap;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

pub const MAX_RELATED_PROJECTION_PARENTS: usize = 100;
pub const MAX_RELATED_PROJECTION_FIELDS: usize = 25;
pub const MAX_RELATED_PROJECTION_PER_PARENT: usize = 10;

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
