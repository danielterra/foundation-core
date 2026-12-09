use rusqlite::{params_from_iter, types::Value, Connection};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

pub struct IntegrityBatchTarget<'a> {
    pub predicate: &'a str,
    pub accepted_types: &'a [String],
    pub requires_key: bool,
}
pub struct IntegrityBatchQuery<'a> {
    pub type_predicate: &'a str,
    pub observation_types: &'a [String],
    pub characteristic_predicates: &'a [String],
    pub targets: &'a [IntegrityBatchTarget<'a>],
    pub key_predicate: &'a str,
    pub snapshot_tx: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntegrityTargetPolicy {
    ExactlyOne,
    AllRequired,
}

fn build_sql_with_key_policy(
    q: &IntegrityBatchQuery<'_>,
    current: bool,
    has_key: bool,
    policy: IntegrityTargetPolicy,
) -> (String, Vec<Value>) {
    let mut params = Vec::<Value>::new();
    let mut bind = |v: &str| {
        params.push(Value::Text(v.to_string()));
        format!("?{}", params.len())
    };
    let type_p = bind(q.type_predicate);
    let obs: Vec<_> = q.observation_types.iter().map(|x| bind(x)).collect();
    let characteristics: Vec<_> = q
        .characteristic_predicates
        .iter()
        .map(|x| bind(x))
        .collect();
    let key = if has_key {
        bind(q.key_predicate)
    } else {
        "NULL".into()
    };
    let target_params: Vec<_> = q.targets.iter().map(|t| bind(t.predicate)).collect();
    let accepted: Vec<Vec<String>> = q
        .targets
        .iter()
        .map(|t| t.accepted_types.iter().map(|v| bind(v)).collect())
        .collect();
    params.push(Value::Integer(q.snapshot_tx));
    let snap = format!("?{}", params.len());
    let (rel_idx, sub_idx, active_rel, active_fact) = if current {
        (
            "idx_cur_pos",
            "idx_cur_spo",
            format!("t.is_current=1 AND t.retracted=0 AND {snap} IS NOT NULL"),
            "f.is_current=1 AND f.retracted=0".to_string(),
        )
    } else {
        ("idx_pos","idx_spr",format!("t.retracted=0 AND t.tx<={snap} AND t.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject=t.subject AND x.predicate=t.predicate AND x.tx<={snap})"),format!("f.retracted=0 AND f.tx<={snap} AND f.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject=f.subject AND x.predicate=f.predicate AND x.tx<={snap})"))
    };
    let type_active = if current {
        "ty.is_current=1 AND ty.retracted=0".to_string()
    } else {
        format!("ty.retracted=0 AND ty.tx<={snap} AND ty.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject=ty.subject AND x.predicate=ty.predicate AND x.tx<={snap})")
    };
    let target_in = target_params.join(",");
    let facts_predicates = std::iter::once(type_p.clone())
        .chain(target_params.iter().cloned())
        .chain(std::iter::once(key.clone()))
        .collect::<Vec<_>>()
        .join(",");
    let mut invalid_target = String::new();
    let mut requires_key = String::new();
    for (i, t) in q.targets.iter().enumerate() {
        let predicate = &target_params[i];
        let types = accepted[i].join(",");
        invalid_target.push_str(&format!(" OR (f.predicate={predicate} AND (f.object_type!='iri' OR trim(COALESCE(f.object,''))='' OR NOT EXISTS(SELECT 1 FROM triples ty INDEXED BY {sub_idx} WHERE ty.subject=f.object AND ty.predicate={type_p} AND ty.object_type='iri' AND ty.object IN ({types}) AND {type_active})))"));
        if t.requires_key {
            requires_key.push_str(&format!(" OR f.predicate={predicate}"));
        }
    }
    let per_target_counts=target_params.iter().enumerate().map(|(i,p)|format!(", COUNT(DISTINCT CASE WHEN f.predicate={p} AND f.object_type='iri' THEN f.object END) target_{i}_count")).collect::<String>();
    let target_test = match policy {
        IntegrityTargetPolicy::ExactlyOne => "target_count!=1".to_string(),
        IntegrityTargetPolicy::AllRequired => target_params
            .iter()
            .enumerate()
            .map(|(i, _)| format!("target_{i}_count!=1"))
            .collect::<Vec<_>>()
            .join(" OR "),
    };
    let sql=format!("WITH candidates(subject) AS (
      SELECT t.subject FROM triples t INDEXED BY {rel_idx} WHERE t.predicate={type_p} AND t.object_type='iri' AND t.object IN ({obs}) AND {active_rel}
      UNION SELECT t.subject FROM triples t INDEXED BY {rel_idx} WHERE t.predicate IN ({characteristics}) AND {active_rel}
    ), aggregate AS (
      SELECT c.subject,
        MAX(CASE WHEN f.predicate={type_p} AND f.object_type='iri' AND f.object IN ({obs}) THEN 1 ELSE 0 END) is_observation,
        COUNT(DISTINCT CASE WHEN f.predicate IN ({target_in}) AND f.object_type='iri' THEN f.predicate||char(0)||f.object END) target_count,
        MAX(CASE WHEN 0 {invalid_target} THEN 1 ELSE 0 END) invalid_target,
        MAX(CASE WHEN 0 {requires_key} THEN 1 ELSE 0 END) needs_key,
        COUNT(DISTINCT CASE WHEN f.predicate={key} AND f.object_type='literal' AND f.object_datatype='xsd:string' AND f.object_language IS NULL AND trim(f.object_value)!='' THEN f.object_value END) key_count,
        MAX(CASE WHEN f.predicate={key} AND (f.object_type!='literal' OR f.object_datatype!='xsd:string' OR f.object_language IS NOT NULL OR trim(f.object_value)='') THEN 1 ELSE 0 END) invalid_key {per_target_counts}
      FROM candidates c LEFT JOIN triples f INDEXED BY {sub_idx}
      ON f.subject=c.subject AND f.predicate IN ({facts_predicates}) AND {active_fact} GROUP BY c.subject
    ) SELECT EXISTS(SELECT 1 FROM aggregate WHERE is_observation=0 OR ({target_test}) OR invalid_target=1 OR (needs_key=1 AND (key_count!=1 OR invalid_key=1)) OR (needs_key=0 AND (key_count!=0 OR invalid_key=1)) LIMIT 1)",obs=obs.join(","),characteristics=characteristics.join(","));
    (sql, params)
}

/// SQL-only aggregate guard: detects malformed members without returning them.
/// Schema and accepted subclasses must be validated by the OWL caller first.
pub fn any_malformed_integrity_candidate(
    conn: &Connection,
    q: &IntegrityBatchQuery<'_>,
) -> Result<bool> {
    any_malformed_integrity_candidate_with_policy(conn, q, true, IntegrityTargetPolicy::ExactlyOne)
}

pub fn any_malformed_integrity_candidate_without_key(
    conn: &Connection,
    q: &IntegrityBatchQuery<'_>,
) -> Result<bool> {
    any_malformed_integrity_candidate_with_policy(conn, q, false, IntegrityTargetPolicy::ExactlyOne)
}

pub fn any_malformed_integrity_candidate_all_required(
    conn: &Connection,
    q: &IntegrityBatchQuery<'_>,
    has_key: bool,
) -> Result<bool> {
    any_malformed_integrity_candidate_with_policy(
        conn,
        q,
        has_key,
        IntegrityTargetPolicy::AllRequired,
    )
}

fn any_malformed_integrity_candidate_with_policy(
    conn: &Connection,
    q: &IntegrityBatchQuery<'_>,
    has_key: bool,
    policy: IntegrityTargetPolicy,
) -> Result<bool> {
    if conn.is_autocommit()
        || q.snapshot_tx < 0
        || q.snapshot_tx > super::current_snapshot_tx(conn)?
        || q.observation_types.is_empty()
        || q.observation_types.len() > 256
        || q.characteristic_predicates.is_empty()
        || q.characteristic_predicates.len() > 50
        || q.targets.is_empty()
        || q.targets.len() > 8
        || (!has_key && q.targets.iter().any(|t| t.requires_key))
        || q.targets
            .iter()
            .any(|t| t.accepted_types.is_empty() || t.accepted_types.len() > 256)
    {
        return Err("invalid integrity batch arguments".into());
    }
    let (sql, args) = build_sql_with_key_policy(
        q,
        q.snapshot_tx == super::current_snapshot_tx(conn)?,
        has_key,
        policy,
    );
    Ok(conn.query_row(&sql, params_from_iter(args), |r| r.get(0))?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eavto::test_helpers::setup_test_db;
    #[test]
    fn plan_uses_indexes_for_current_and_historical_paths() {
        let c = setup_test_db();
        c.execute_batch("CREATE INDEX idx_cur_pos ON triples(predicate,object,object_value) WHERE is_current=1 AND retracted=0; CREATE INDEX idx_cur_spo ON triples(subject,predicate) WHERE is_current=1 AND retracted=0; CREATE INDEX idx_pos ON triples(predicate,object,object_value,subject,tx,origin_id)").unwrap();
        let observation = vec!["t:Observation".to_string()];
        let predicates = vec!["t:target".to_string(), "t:key".to_string()];
        let types = vec!["t:Target".to_string()];
        let targets = [IntegrityBatchTarget {
            predicate: "t:target",
            accepted_types: &types,
            requires_key: true,
        }];
        let q = IntegrityBatchQuery {
            type_predicate: "rdf:type",
            observation_types: &observation,
            characteristic_predicates: &predicates,
            targets: &targets,
            key_predicate: "t:key",
            snapshot_tx: 0,
        };
        for current in [true, false] {
            let (sql, args) =
                build_sql_with_key_policy(&q, current, true, IntegrityTargetPolicy::ExactlyOne);
            let mut stmt = c.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
            let plan: Vec<String> = stmt
                .query_map(params_from_iter(args), |r| r.get(3))
                .unwrap()
                .map(|r| r.unwrap())
                .collect();
            assert!(
                plan.iter().any(
                    |x| x.contains(if current { "idx_cur_pos" } else { "idx_pos" })
                        && x.contains("predicate=?")
                ),
                "{plan:?}"
            );
            assert!(
                plan.iter().any(
                    |x| x.contains(if current { "idx_cur_spo" } else { "idx_spr" })
                        && x.contains("subject=?")
                ),
                "{plan:?}"
            );
        }
    }
}
