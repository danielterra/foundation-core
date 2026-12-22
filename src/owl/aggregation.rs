use rusqlite::Connection;

const NUMERIC_RANGES: &[&str] = &[
    "xsd:integer",
    "xsd:decimal",
    "xsd:float",
    "xsd:double",
    "xsd:int",
    "xsd:long",
    "xsd:short",
    "xsd:byte",
    "xsd:nonNegativeInteger",
    "xsd:positiveInteger",
];

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AggregationFunc {
    Sum,
    Avg,
    Min,
    Max,
    Count,
}

#[derive(Debug, Clone)]
pub struct AggregationCall {
    pub func: AggregationFunc,
    pub temporal: Option<super::temporal_aggregation::TemporalAggregationSpec>,
    pub source_prop: String,
    pub sub_prop: Option<String>,
    /// Optional JSON filter applied to each distinct related individual by COUNT.
    pub filters: Vec<AggregationFilter>,
}

#[derive(Debug, Clone, serde::Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct AggregationFilter {
    pub property_iri: String,
    pub operator: String,
    #[serde(default)]
    pub value: Option<String>,
}

fn func_from_name(name: &str) -> Option<AggregationFunc> {
    match name {
        "SOMA" | "SUM" => Some(AggregationFunc::Sum),
        "MÉDIA" | "MEDIA" | "AVG" => Some(AggregationFunc::Avg),
        "MÍNIMO" | "MINIMO" | "MIN" => Some(AggregationFunc::Min),
        "MÁXIMO" | "MAXIMO" | "MAX" => Some(AggregationFunc::Max),
        "CONTAR" | "COUNT" => Some(AggregationFunc::Count),
        _ => None,
    }
}

/// Parse a single aggregation call from a string.
///
/// Accepted syntax:
/// - `SOMA({{sourceProp}}.subProp)` — Sum, Avg, Min, Max require a sub-property
/// - `CONTAR({{sourceProp}})` — Count does not accept a sub-property
///
/// Navigation direction (forward or inverse) is determined automatically at evaluation
/// time by comparing the instance type with the `rdfs:domain` of `sourceProp`.
pub fn parse_aggregation_call(s: &str) -> Result<AggregationCall, String> {
    let s = s.trim();

    // @story foundation:UserStory_1797955838984
    // @ac foundation:AcceptanceCriterion_1797955881481
    if s.starts_with('{') {
        let spec = super::temporal_aggregation::TemporalAggregationSpec::parse(s)?;
        let mut call = parse_aggregation_call(&spec.expression)?;
        call.temporal = Some(spec);
        return Ok(call);
    }
    let paren_pos = s
        .find('(')
        .ok_or_else(|| format!("Sintaxe de agregação inválida: '(' esperado em '{}'", s))?;

    let func_name = s[..paren_pos].trim();
    let func = func_from_name(func_name).ok_or_else(|| {
        format!(
            "Função de agregação desconhecida '{}'. Use: SOMA, MÉDIA, MÍNIMO, MÁXIMO, CONTAR \
         (ou SUM, AVG, MIN, MAX, COUNT)",
            func_name
        )
    })?;

    let after_paren = &s[paren_pos + 1..];
    let close_pos = after_paren.find(')').ok_or_else(|| {
        format!(
            "Sintaxe de agregação inválida: ')' não encontrado em '{}'",
            s
        )
    })?;

    let after_call = after_paren[close_pos + 1..].trim();
    let filters = if after_call.is_empty() {
        Vec::new()
    } else if let Some(json) = after_call.strip_prefix("FILTER").map(str::trim) {
        #[derive(serde::Deserialize)]
        struct FilterConfig {
            filters: Vec<AggregationFilter>,
        }
        if !json.starts_with('{') {
            return Err("FILTER exige um objeto JSON com `filters`".into());
        }
        serde_json::from_str::<FilterConfig>(json)
            .map_err(|e| format!("FILTER JSON inválido: {e}"))?
            .filters
    } else {
        return Err(format!("Conteúdo inesperado após ')': '{}'", after_call));
    };

    let inner = after_paren[..close_pos].trim();

    if !inner.starts_with("{{") {
        return Err(format!(
            "Sintaxe de agregação inválida: esperado '{{{{' após '(' em '{}'",
            s
        ));
    }
    let brace_end = inner.find("}}").ok_or_else(|| {
        format!(
            "Sintaxe de agregação inválida: '}}}}' não encontrado em '{}'",
            s
        )
    })?;
    let source_prop = inner[2..brace_end].trim().to_string();
    if source_prop.is_empty() {
        return Err(format!("Propriedade de origem vazia em '{}'", s));
    }

    let after_brace = inner[brace_end + 2..].trim();

    let sub_prop = if after_brace.is_empty() {
        None
    } else if after_brace.starts_with('.') {
        let sp = after_brace[1..].trim().to_string();
        if sp.is_empty() {
            return Err(format!("Sub-propriedade vazia após '.' em '{}'", s));
        }
        Some(sp)
    } else {
        return Err(format!(
            "Sintaxe de agregação inválida: conteúdo inesperado após '}}}}': '{}' em '{}'",
            after_brace, s
        ));
    };

    match func {
        AggregationFunc::Count => {
            if sub_prop.is_some() {
                return Err("CONTAR/COUNT não aceita sub-propriedade. \
                     Use CONTAR({{prop}}) sem '.'"
                    .to_string());
            }
            for filter in &filters {
                if filter.property_iri.trim().is_empty() {
                    return Err("IRI de propriedade do filtro vazio".into());
                }
                match filter.operator.as_str() {
                    "exists" | "not_exists" if filter.value.is_none() => {}
                    "eq" | "neq" if filter.value.is_some() => {}
                    "exists" | "not_exists" => {
                        return Err("exists/not_exists não aceitam value".into())
                    }
                    "eq" | "neq" => return Err("eq/neq exigem value".into()),
                    other => {
                        return Err(format!("Operador de filtro COUNT não suportado: {other}"))
                    }
                }
            }
        }
        _ => {
            if !filters.is_empty() {
                return Err("FILTER é suportado somente por CONTAR/COUNT".into());
            }
            if sub_prop.is_none() {
                return Err(format!(
                    "A função '{}' requer uma sub-propriedade numérica. \
                     Use {}({{{{prop}}}}.subProp)",
                    func_name, func_name
                ));
            }
        }
    }

    Ok(AggregationCall {
        func,
        temporal: None,
        source_prop,
        sub_prop,
        filters,
    })
}

/// Validate that `s` is a syntactically correct aggregation call.
pub fn validate_aggregation(s: &str) -> Result<(), crate::owl::OwlError> {
    parse_aggregation_call(s.trim())
        .map(|_| ())
        .map_err(crate::owl::OwlError::ValidationError)
}

fn validate_iri_format(iri: &str, role: &str) -> Result<(), crate::owl::OwlError> {
    if !iri.contains(':') {
        return Err(crate::owl::OwlError::ValidationError(format!(
            "{} '{}' não é um IRI válido; use o prefixo namespace (ex: foundation:{})",
            role, iri, iri
        )));
    }
    Ok(())
}

fn validate_iri_exists(
    conn: &Connection,
    iri: &str,
    role: &str,
) -> Result<(), crate::owl::OwlError> {
    let exists: bool = conn
        .query_row(
            "SELECT COUNT(*) FROM triples \
         WHERE subject = ?1 AND predicate = 'rdf:type' AND retracted = 0",
            rusqlite::params![iri],
            |row| row.get::<_, i64>(0),
        )
        .map(|c| c > 0)
        .unwrap_or(false);

    if !exists {
        return Err(crate::owl::OwlError::ValidationError(format!(
            "{} '{}' não encontrada; verifique o IRI completo com prefixo namespace",
            role, iri
        )));
    }
    Ok(())
}

/// Validate that the sub-property of a Sum/Avg/Min/Max aggregation has a numeric range.
/// Count does not require a sub-property and is always accepted.
/// Both source_prop and sub_prop must be valid IRIs with namespace prefixes and must exist.
pub fn validate_aggregation_references(
    conn: &Connection,
    s: &str,
) -> Result<(), crate::owl::OwlError> {
    let call = parse_aggregation_call(s.trim()).map_err(crate::owl::OwlError::ValidationError)?;

    validate_iri_format(&call.source_prop, "Propriedade de origem")?;
    validate_iri_exists(conn, &call.source_prop, "Propriedade de origem")?;

    if let Some(spec) = &call.temporal {
        validate_iri_format(&spec.timestamp_property, "Temporal timestamp")?;
        let timestamp = crate::owl::Property::get(conn, &spec.timestamp_property)?;
        if !timestamp.is_some_and(|p| p.property_type == crate::owl::PropertyType::DatatypeProperty && p.ranges == ["xsd:dateTime"]) {
            return Err(crate::owl::OwlError::ValidationError("timestampProperty must be an xsd:dateTime property".into()));
        }
        let source = crate::owl::Property::get(conn, &call.source_prop)?;
        if !source.is_some_and(|p| p.property_type == crate::owl::PropertyType::ObjectProperty) {
            return Err(crate::owl::OwlError::ValidationError("Temporal aggregation requires an object relationship".into()));
        }
    }
    for filter in &call.filters {
        validate_iri_format(&filter.property_iri, "Propriedade do filtro")?;
        validate_iri_exists(conn, &filter.property_iri, "Propriedade do filtro")?;
        if let Some(value) = &filter.value {
            if value.trim().is_empty() {
                return Err(crate::owl::OwlError::ValidationError(
                    "Valor de filtro COUNT vazio".into(),
                ));
            }
            let property_type: Option<String> = conn.query_row(
                "SELECT object FROM triples WHERE subject=?1 AND predicate='rdf:type' AND retracted=0 AND is_current=1 AND object IN ('owl:ObjectProperty','owl:DatatypeProperty') ORDER BY tx DESC LIMIT 1",
                rusqlite::params![filter.property_iri], |row| row.get(0),
            ).ok();
            match property_type.as_deref() {
                Some("owl:ObjectProperty") => {
                    validate_iri_exists(conn, value, "Referência do filtro")?
                }
                Some("owl:DatatypeProperty") => {
                    let range: Option<String> = conn.query_row(
                        "SELECT object FROM triples WHERE subject=?1 AND predicate='rdfs:range' AND retracted=0 AND is_current=1 ORDER BY tx DESC LIMIT 1",
                        rusqlite::params![filter.property_iri], |row| row.get(0),
                    ).ok();
                    let valid = match range.as_deref() {
                        Some("xsd:integer" | "xsd:int" | "xsd:long" | "xsd:short" | "xsd:byte") => {
                            value.parse::<i64>().is_ok()
                        }
                        Some("xsd:decimal" | "xsd:float" | "xsd:double") => {
                            value.parse::<f64>().is_ok()
                        }
                        Some("xsd:boolean") => value.parse::<bool>().is_ok(),
                        _ => true,
                    };
                    if !valid {
                        return Err(crate::owl::OwlError::ValidationError(format!(
                            "Valor '{}' não corresponde ao range da propriedade '{}'",
                            value, filter.property_iri
                        )));
                    }
                }
                _ => {
                    return Err(crate::owl::OwlError::ValidationError(format!(
                        "'{}' não está declarada como ObjectProperty ou DatatypeProperty",
                        filter.property_iri
                    )))
                }
            }
        }
    }
    if call.func == AggregationFunc::Count {
        return Ok(());
    }

    let sub_prop = call.sub_prop.as_ref().ok_or_else(|| {
        crate::owl::OwlError::ValidationError(
            "Sub-propriedade ausente para função de agregação não-Count".to_string(),
        )
    })?;

    validate_iri_format(sub_prop, "Sub-propriedade")?;
    validate_iri_exists(conn, sub_prop, "Sub-propriedade")?;

    let range: Option<String> = conn
        .query_row(
            "SELECT object FROM triples \
         WHERE subject = ?1 AND predicate = 'rdfs:range' AND retracted = 0 LIMIT 1",
            rusqlite::params![sub_prop],
            |row| row.get::<_, Option<String>>(0),
        )
        .unwrap_or(None);

    if let Some(r) = range.as_deref() {
        if !NUMERIC_RANGES.contains(&r) {
            return Err(crate::owl::OwlError::ValidationError(format!(
                "Sub-propriedade '{}' tem range não-numérico '{}'; \
                 SOMA/MÉDIA/MÍNIMO/MÁXIMO exigem sub-propriedade numérica",
                sub_prop, r
            )));
        }
    }

    Ok(())
}

/// Determines whether navigation should be inverse by comparing the instance type
/// with the property's `rdfs:domain`.
///
/// - If the instance type matches the domain → forward navigation (subject = instance)
/// - Otherwise → inverse navigation (object = instance)
pub(super) fn is_inverse_navigation(conn: &Connection, instance_iri: &str, source_prop: &str) -> bool {
    let domain: Option<String> = conn
        .query_row(
            "SELECT object FROM triples \
         WHERE subject = ? AND predicate = 'rdfs:domain' AND retracted = 0 \
         ORDER BY tx DESC LIMIT 1",
            rusqlite::params![source_prop],
            |row| row.get(0),
        )
        .ok();

    let instance_type: Option<String> = conn
        .query_row(
            "SELECT object FROM triples \
         WHERE subject = ? AND predicate = 'rdf:type' AND retracted = 0 \
         ORDER BY tx DESC LIMIT 1",
            rusqlite::params![instance_iri],
            |row| row.get(0),
        )
        .ok();

    match (domain, instance_type) {
        (Some(d), Some(t)) => d != t,
        _ => false,
    }
}

/// Evaluate an aggregation formula for a specific instance.
///
/// Loads the `foundation:aggregation` triple for `property_iri`, parses it,
/// queries all related instances via `source_prop`, then applies the aggregation function.
pub fn evaluate_aggregation_for_instance(
    conn: &Connection,
    instance_iri: &str,
    property_iri: &str,
) -> Result<String, String> {
    evaluate_aggregation_at(conn, instance_iri, property_iri, None)
}

/// Evaluate a COUNT aggregation against the immutable graph at a historical transaction.
pub fn evaluate_aggregation_for_instance_as_of(
    conn: &Connection,
    instance_iri: &str,
    property_iri: &str,
    snapshot_tx: i64,
) -> Result<String, String> {
    evaluate_aggregation_at(conn, instance_iri, property_iri, Some(snapshot_tx))
}

/// Check whether a candidate IRI is related to an aggregation owner at a snapshot.
pub fn aggregation_related_candidate_as_of(
    conn: &Connection,
    owner_iri: &str,
    source_prop: &str,
    candidate_iri: &str,
    snapshot_tx: i64,
) -> Result<bool, String> {
    let inverse = is_inverse_navigation(conn, owner_iri, source_prop);
    let (subject, expected) = if inverse {
        (candidate_iri, owner_iri)
    } else {
        (owner_iri, candidate_iri)
    };
    let values =
        crate::eavto::query::get_by_entity_predicate_as_of(conn, subject, source_prop, snapshot_tx)
            .map_err(|e| format!("Falha ao consultar relação histórica: {e}"))?;
    Ok(values
        .triples
        .iter()
        .any(|triple| triple.object.as_iri() == Some(expected)))
}

/// Whether one related individual contributes to a COUNT at the requested snapshot.
pub fn aggregation_count_candidate_eligible_as_of(
    conn: &Connection,
    owner_iri: &str,
    property_iri: &str,
    candidate_iri: &str,
    snapshot_tx: i64,
) -> Result<bool, String> {
    let formula = conn.query_row(
        "SELECT object_value FROM triples WHERE subject=?1 AND predicate='foundation:aggregation' AND tx=(SELECT MAX(tx) FROM triples WHERE subject=?1 AND predicate='foundation:aggregation' AND tx<=?2) AND retracted=0 LIMIT 1",
        rusqlite::params![property_iri, snapshot_tx],
        |row| row.get::<_, String>(0),
    ).map_err(|e| format!("Falha ao carregar agregação histórica: {e}"))?;
    let call = parse_aggregation_call(&formula)?;
    if call.func != AggregationFunc::Count {
        return Err("A fórmula não é CONTAR/COUNT".into());
    }
    if !aggregation_related_candidate_as_of(
        conn,
        owner_iri,
        &call.source_prop,
        candidate_iri,
        snapshot_tx,
    )? {
        return Ok(false);
    }
    for filter in &call.filters {
        let values = crate::eavto::query::get_by_entity_predicate_as_of(
            conn,
            candidate_iri,
            &filter.property_iri,
            snapshot_tx,
        )
        .map_err(|e| format!("Falha ao avaliar filtro COUNT: {e}"))?
        .triples;
        let present = !values.is_empty();
        let matches = match filter.operator.as_str() {
            "exists" => present,
            "not_exists" => !present,
            "eq" => values.iter().any(|triple| {
                aggregation_object_matches(&triple.object, filter.value.as_deref().unwrap_or(""))
            }),
            "neq" => {
                present
                    && values.iter().all(|triple| {
                        !aggregation_object_matches(
                            &triple.object,
                            filter.value.as_deref().unwrap_or(""),
                        )
                    })
            }
            _ => false,
        };
        if !matches {
            return Ok(false);
        }
    }
    Ok(true)
}

fn evaluate_aggregation_at(
    conn: &Connection,
    instance_iri: &str,
    property_iri: &str,
    snapshot_tx: Option<i64>,
) -> Result<String, String> {
    let formula = if let Some(snapshot_tx) = snapshot_tx {
        conn.query_row(
            "SELECT object_value FROM triples \
             WHERE subject=?1 AND predicate='foundation:aggregation' \
               AND tx=(SELECT MAX(tx) FROM triples WHERE subject=?1 AND predicate='foundation:aggregation' AND tx<=?2) \
               AND retracted=0 LIMIT 1",
            rusqlite::params![property_iri, snapshot_tx],
            |row| row.get::<_, String>(0),
        )
    } else {
        conn.query_row(
            "SELECT object_value FROM triples \
             WHERE subject=?1 AND predicate='foundation:aggregation' AND retracted=0 \
             ORDER BY tx DESC LIMIT 1",
            rusqlite::params![property_iri],
            |row| row.get::<_, String>(0),
        )
    }
    .map_err(|e| format!("Falha ao carregar agregação para {}: {}", property_iri, e))?;

    let call = parse_aggregation_call(formula.trim())
        .map_err(|e| format!("Fórmula de agregação inválida '{}': {}", formula, e))?;

    if call.temporal.is_some() {
        // Temporal series are only computed by the incremental materializer.
        return Err("Read temporal aggregates from the materialized rdf:JSON property".into());
    }
    let inverse = is_inverse_navigation(conn, instance_iri, &call.source_prop);

    if call.func == AggregationFunc::Count {
        let snapshot_tx = match snapshot_tx {
            Some(snapshot_tx) => snapshot_tx,
            None => crate::eavto::query::current_snapshot_tx(conn)
                .map_err(|e| format!("Falha ao obter snapshot da agregação: {e}"))?,
        };
        let count = count_related_candidates_with_filters(
            conn,
            instance_iri,
            &call.source_prop,
            inverse,
            &call.filters,
            snapshot_tx,
        )?;
        return Ok(count.to_string());
    }

    let related_iris: Vec<String> = if let Some(snapshot_tx) = snapshot_tx {
        if call.func != AggregationFunc::Count {
            return Err("Historical evaluation is currently supported only for COUNT".into());
        }
        if inverse {
            let mut stmt = conn.prepare(
                "WITH latest AS (SELECT subject, MAX(tx) AS tx FROM triples WHERE predicate=?1 AND tx<=?3 GROUP BY subject) \
                 SELECT DISTINCT t.subject FROM triples t JOIN latest l ON l.subject=t.subject AND l.tx=t.tx \
                 WHERE t.predicate=?1 AND t.object=?2 AND t.object_type='iri' AND t.retracted=0",
            ).map_err(|e| format!("Erro na query inversa histórica: {e}"))?;
            let values = stmt
                .query_map(
                    rusqlite::params![call.source_prop, instance_iri, snapshot_tx],
                    |row| row.get::<_, String>(0),
                )
                .map_err(|e| format!("Erro na query inversa histórica: {e}"))?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|e| format!("Erro na query inversa histórica: {e}"))?;
            values
        } else {
            let mut stmt = conn.prepare(
                "WITH latest AS (SELECT MAX(tx) AS tx FROM triples WHERE subject=?1 AND predicate=?2 AND tx<=?3) \
                 SELECT DISTINCT t.object FROM triples t JOIN latest l ON l.tx=t.tx \
                 WHERE t.subject=?1 AND t.predicate=?2 AND t.object_type='iri' AND t.object IS NOT NULL AND t.retracted=0",
            ).map_err(|e| format!("Erro na query histórica: {e}"))?;
            let values = stmt
                .query_map(
                    rusqlite::params![instance_iri, call.source_prop, snapshot_tx],
                    |row| row.get::<_, String>(0),
                )
                .map_err(|e| format!("Erro na query histórica: {e}"))?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|e| format!("Erro na query histórica: {e}"))?;
            values
        }
    } else if inverse {
        let mut stmt = conn
            .prepare(
                "SELECT DISTINCT subject FROM triples \
             WHERE predicate = ?1 AND object = ?2 AND object_type = 'iri' \
               AND retracted = 0 AND is_current = 1",
            )
            .map_err(|e| format!("Erro na query inversa: {}", e))?;
        let rows = stmt
            .query_map(rusqlite::params![call.source_prop, instance_iri], |row| {
                row.get::<_, String>(0)
            })
            .map_err(|e| format!("Erro na query inversa: {}", e))?;
        rows.filter_map(|r| r.ok()).collect()
    } else {
        let mut stmt = conn
            .prepare(
                "SELECT DISTINCT object FROM triples \
             WHERE subject = ?1 AND predicate = ?2 AND retracted = 0 AND object IS NOT NULL \
               AND is_current = 1",
            )
            .map_err(|e| format!("Erro na query: {}", e))?;
        let rows = stmt
            .query_map(rusqlite::params![instance_iri, call.source_prop], |row| {
                row.get::<_, String>(0)
            })
            .map_err(|e| format!("Erro na query: {}", e))?;
        rows.filter_map(|r| r.ok()).collect()
    };

    let sub_prop = call
        .sub_prop
        .as_ref()
        .ok_or_else(|| "Sub-propriedade ausente para função de agregação não-Count".to_string())?;
    let mut values: Vec<f64> = Vec::new();

    for related_iri in &related_iris {
        let val: Option<String> = conn
            .query_row(
                "SELECT object_value FROM triples \
             WHERE subject = ? AND predicate = ? AND retracted = 0 \
             ORDER BY tx DESC LIMIT 1",
                rusqlite::params![related_iri, sub_prop],
                |row| row.get::<_, Option<String>>(0),
            )
            .unwrap_or(None);

        match val {
            Some(v) => {
                let n: f64 = v.parse().map_err(|_| {
                    format!(
                        "Sub-propriedade '{}' valor '{}' em '{}' não é numérico",
                        sub_prop, v, related_iri
                    )
                })?;
                values.push(n);
            }
            None => {}
        }
    }

    if values.is_empty() {
        return match call.func {
            AggregationFunc::Sum => Ok("0".to_string()),
            _ => Err(format!(
                "Não é possível computar MÉDIA/MÍNIMO/MÁXIMO: \
                 nenhum relacionado encontrado via '{}' em '{}'",
                call.source_prop, instance_iri
            )),
        };
    }

    let result = match call.func {
        AggregationFunc::Sum => values.iter().sum(),
        AggregationFunc::Avg => values.iter().sum::<f64>() / values.len() as f64,
        AggregationFunc::Min => values.iter().cloned().fold(f64::INFINITY, f64::min),
        AggregationFunc::Max => values.iter().cloned().fold(f64::NEG_INFINITY, f64::max),
        AggregationFunc::Count => unreachable!(),
    };

    Ok(crate::owl::formula::format_calculated_number(result))
}

const AGGREGATION_CANDIDATES_PER_PAGE: usize = 512;
const AGGREGATION_FILTERS_PER_BATCH: usize = 32;

/// Count related candidates without retaining the full relationship set or issuing a property
/// point-read for every candidate/filter pair. Candidate and filter pages are bounded, and
/// property values are consumed row-by-row so multivalued properties retain exact semantics.
fn count_related_candidates_with_filters(
    conn: &Connection,
    owner: &str,
    source_property: &str,
    inverse: bool,
    filters: &[AggregationFilter],
    snapshot_tx: i64,
) -> Result<usize, String> {
    let current_tx = crate::eavto::query::current_snapshot_tx(conn)
        .map_err(|e| format!("Falha ao obter snapshot atual: {e}"))?;
    if snapshot_tx < 0 || snapshot_tx > current_tx {
        return Err("Snapshot da agregação inválido".into());
    }
    let use_current_index = snapshot_tx == current_tx && !conn.is_autocommit();
    let mut cursor: Option<String> = None;
    let mut count = 0usize;

    loop {
        let candidates = related_candidate_page(
            conn,
            owner,
            source_property,
            inverse,
            snapshot_tx,
            use_current_index,
            cursor.as_deref(),
        )?;
        if candidates.is_empty() {
            break;
        }

        let mut eligible = vec![true; candidates.len()];
        for (filter_offset, filter_batch) in
            filters.chunks(AGGREGATION_FILTERS_PER_BATCH).enumerate()
        {
            let batch_results = evaluate_filter_batch(
                conn,
                &candidates,
                filter_batch,
                filter_offset * AGGREGATION_FILTERS_PER_BATCH,
                snapshot_tx,
                use_current_index,
            )?;
            for (candidate_index, candidate_filters) in batch_results.iter().enumerate() {
                if eligible[candidate_index]
                    && candidate_filters.iter().any(|(filter, present, matched)| {
                        !aggregation_filter_result(filter, *present, *matched)
                    })
                {
                    eligible[candidate_index] = false;
                }
            }
        }
        count += eligible
            .into_iter()
            .filter(|is_eligible| *is_eligible)
            .count();
        cursor = candidates.last().cloned();
        if candidates.len() < AGGREGATION_CANDIDATES_PER_PAGE {
            break;
        }
    }
    Ok(count)
}

fn related_candidate_page(
    conn: &Connection,
    owner: &str,
    source_property: &str,
    inverse: bool,
    snapshot_tx: i64,
    use_current_index: bool,
    cursor: Option<&str>,
) -> Result<Vec<String>, String> {
    let sql = match (inverse, use_current_index) {
        (false, true) => {
            "SELECT DISTINCT t.object FROM triples t INDEXED BY idx_spo \
             WHERE t.subject=?1 AND t.predicate=?2 AND t.object_type='iri' AND t.object IS NOT NULL \
               AND t.is_current=1 AND t.retracted=0 AND (?3 IS NULL OR t.object>?3) \
             ORDER BY t.object LIMIT ?4"
        }
        (true, true) => {
            "SELECT DISTINCT t.subject FROM triples t INDEXED BY idx_osp \
             WHERE t.predicate=?1 AND t.object=?2 AND t.object_type='iri' \
               AND t.is_current=1 AND t.retracted=0 AND (?3 IS NULL OR t.subject>?3) \
             ORDER BY t.subject LIMIT ?4"
        }
        (false, false) => {
            "SELECT DISTINCT t.object FROM triples t INDEXED BY idx_spo \
             WHERE t.subject=?1 AND t.predicate=?2 AND t.object_type='iri' AND t.object IS NOT NULL \
               AND t.tx<=?3 AND t.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr \
                 WHERE x.subject=t.subject AND x.predicate=t.predicate AND x.tx<=?3) \
               AND t.retracted=0 AND (?4 IS NULL OR t.object>?4) ORDER BY t.object LIMIT ?5"
        }
        (true, false) => {
            "SELECT DISTINCT t.subject FROM triples t INDEXED BY idx_osp \
             WHERE t.predicate=?1 AND t.object=?2 AND t.object_type='iri' AND t.tx<=?3 \
               AND t.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr \
                 WHERE x.subject=t.subject AND x.predicate=t.predicate AND x.tx<=?3) \
               AND t.retracted=0 AND (?4 IS NULL OR t.subject>?4) ORDER BY t.subject LIMIT ?5"
        }
    };
    let mut statement = conn
        .prepare(sql)
        .map_err(|e| format!("Falha ao preparar página de candidatos COUNT: {e}"))?;
    let mut rows = if use_current_index {
        statement.query(rusqlite::params![
            if inverse { source_property } else { owner },
            if inverse { owner } else { source_property },
            cursor,
            AGGREGATION_CANDIDATES_PER_PAGE as i64,
        ])
    } else {
        statement.query(rusqlite::params![
            if inverse { source_property } else { owner },
            if inverse { owner } else { source_property },
            snapshot_tx,
            cursor,
            AGGREGATION_CANDIDATES_PER_PAGE as i64,
        ])
    }
    .map_err(|e| format!("Falha ao consultar página de candidatos COUNT: {e}"))?;
    let mut candidates = Vec::with_capacity(AGGREGATION_CANDIDATES_PER_PAGE);
    while let Some(row) = rows
        .next()
        .map_err(|e| format!("Falha ao ler página de candidatos COUNT: {e}"))?
    {
        candidates.push(
            row.get::<_, String>(0)
                .map_err(|e| format!("IRI de candidato COUNT inválida: {e}"))?,
        );
    }
    Ok(candidates)
}

/// Rows include a candidate index, filter index, and all columns needed to compare any EAVTO
/// object variant. Full value sets are scanned, never truncated, but only one bounded page is
/// held by SQLite at a time.
fn evaluate_filter_batch<'a>(
    conn: &Connection,
    candidates: &[String],
    filters: &'a [AggregationFilter],
    filter_offset: usize,
    snapshot_tx: i64,
    use_current_index: bool,
) -> Result<Vec<Vec<(&'a AggregationFilter, bool, bool)>>, String> {
    if candidates.is_empty() || filters.is_empty() {
        return Ok(vec![Vec::new(); candidates.len()]);
    }
    let mut args = Vec::with_capacity(candidates.len() + filters.len() + 1);
    let mut candidate_rows = Vec::with_capacity(candidates.len());
    for (index, candidate) in candidates.iter().enumerate() {
        args.push(rusqlite::types::Value::Text(candidate.clone()));
        candidate_rows.push(format!("({index},?{})", args.len()));
    }
    let mut filter_rows = Vec::with_capacity(filters.len());
    for (index, filter) in filters.iter().enumerate() {
        args.push(rusqlite::types::Value::Text(filter.property_iri.clone()));
        filter_rows.push(format!("({},?{})", filter_offset + index, args.len()));
    }
    let index = if use_current_index {
        "idx_cur_spo"
    } else {
        "idx_spr"
    };
    let active = if use_current_index {
        "t.is_current=1 AND t.retracted=0".to_string()
    } else {
        args.push(rusqlite::types::Value::Integer(snapshot_tx));
        let snapshot_parameter = args.len();
        format!(
            "t.retracted=0 AND t.tx<=?{snapshot_parameter} AND t.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr \
               WHERE x.subject=t.subject AND x.predicate=t.predicate AND x.tx<=?{snapshot_parameter})"
        )
    };
    let sql = format!(
        "WITH input(pos,subject) AS (VALUES {}), filters(fpos,predicate) AS (VALUES {}) \
         SELECT i.pos,f.fpos,t.object_type,t.object,t.object_value,t.object_datatype, \
                t.object_language,t.object_integer,t.object_number,t.object_boolean \
         FROM input i CROSS JOIN filters f JOIN triples t INDEXED BY {index} \
           ON t.subject=i.subject AND t.predicate=f.predicate AND {active} \
         ORDER BY i.pos,f.fpos",
        candidate_rows.join(","),
        filter_rows.join(",")
    );
    let mut statement = conn
        .prepare(&sql)
        .map_err(|e| format!("Falha ao preparar filtros em lote do COUNT: {e}"))?;
    let mut rows = statement
        .query(rusqlite::params_from_iter(args))
        .map_err(|e| format!("Falha ao consultar filtros em lote do COUNT: {e}; SQL: {sql}"))?;
    let mut result = vec![vec![(false, false); filters.len()]; candidates.len()];
    while let Some(row) = rows
        .next()
        .map_err(|e| format!("Falha ao ler filtros em lote do COUNT: {e}"))?
    {
        let candidate_index = row
            .get::<_, i64>(0)
            .map_err(|e| format!("Índice de candidato COUNT inválido: {e}"))?
            as usize;
        let global_filter_index =
            row.get::<_, i64>(1)
                .map_err(|e| format!("Índice de filtro COUNT inválido: {e}"))? as usize;
        let filter_index = global_filter_index.saturating_sub(filter_offset);
        if candidate_index >= candidates.len() || filter_index >= filters.len() {
            return Err("A consulta em lote COUNT retornou um índice inválido".into());
        }
        let values = &mut result[candidate_index][filter_index];
        values.0 = true;
        if aggregation_row_matches(row, filters[filter_index].value.as_deref().unwrap_or(""))
            .map_err(|e| format!("Falha ao comparar valor de filtro COUNT: {e}"))?
        {
            values.1 = true;
        }
    }
    Ok(result
        .into_iter()
        .map(|candidate| {
            candidate
                .into_iter()
                .enumerate()
                .map(|(index, (present, matched))| (&filters[index], present, matched))
                .collect()
        })
        .collect())
}

fn aggregation_row_matches(row: &rusqlite::Row<'_>, expected: &str) -> rusqlite::Result<bool> {
    let kind: String = row.get(2)?;
    if kind == "iri" || kind == "blank" {
        return Ok(row.get::<_, Option<String>>(3)?.as_deref() == Some(expected));
    }
    if let Some(value) = row.get::<_, Option<i64>>(7)? {
        return Ok(expected.parse::<i64>().ok() == Some(value));
    }
    if let Some(value) = row.get::<_, Option<f64>>(8)? {
        return Ok(expected.parse::<f64>().ok().is_some_and(|v| v == value));
    }
    let datatype: Option<String> = row.get(5)?;
    if datatype.as_deref() == Some("xsd:dateTime") {
        return Ok(row.get::<_, Option<String>>(4)?.as_deref() == Some(expected));
    }
    if let Some(value) = row.get::<_, Option<i64>>(9)? {
        return Ok(expected.parse::<bool>().ok() == Some(value != 0));
    }
    Ok(row.get::<_, Option<String>>(4)?.as_deref() == Some(expected))
}

pub(super) fn aggregation_filter_result(filter: &AggregationFilter, present: bool, matched: bool) -> bool {
    match filter.operator.as_str() {
        "exists" => present,
        "not_exists" => !present,
        "eq" => matched,
        "neq" => present && !matched,
        _ => false,
    }
}

pub(super) fn aggregation_object_matches(object: &crate::eavto::Object, expected: &str) -> bool {
    match object {
        crate::eavto::Object::Iri(value) | crate::eavto::Object::Blank(value) => value == expected,
        crate::eavto::Object::Literal { value, .. } => value == expected,
        crate::eavto::Object::Integer(value) => expected.parse::<i64>().ok() == Some(*value),
        crate::eavto::Object::Number(value) => {
            expected.parse::<f64>().ok().is_some_and(|v| v == *value)
        }
        crate::eavto::Object::Boolean(value) => expected.parse::<bool>().ok() == Some(*value),
        crate::eavto::Object::DateTime(value) => value == expected,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eavto::test_helpers::setup_test_db as base_test_db;

    fn setup_test_db() -> Connection {
        let conn = base_test_db();
        conn.execute_batch(
            "CREATE INDEX idx_spo ON triples(subject,predicate,object,object_value,tx,origin_id);
             CREATE INDEX idx_pos ON triples(predicate,object,object_value,subject,tx,origin_id);
             CREATE INDEX idx_osp ON triples(object,subject,predicate,tx,origin_id) WHERE object_type='iri';
             CREATE INDEX idx_cur_spo ON triples(subject,predicate) WHERE is_current=1 AND retracted=0;
             CREATE INDEX idx_cur_pos ON triples(predicate,object,object_value) WHERE is_current=1 AND retracted=0;",
        )
        .unwrap();
        conn
    }

    fn insert_tx(conn: &Connection) -> i64 {
        conn.execute(
            "INSERT INTO transactions (origin, created_at) VALUES ('test', 0)",
            [],
        )
        .unwrap();
        conn.last_insert_rowid()
    }

    fn insert_aggregation(conn: &Connection, tx: i64, property_iri: &str, formula: &str) {
        conn.execute(
            "INSERT INTO triples \
             (subject, predicate, object_value, object_type, \
              object_datatype, origin_id, tx, created_at, retracted) \
             VALUES (?, 'foundation:aggregation', ?, 'literal', 'xsd:string', 1, ?, 0, 0)",
            rusqlite::params![property_iri, formula, tx],
        )
        .unwrap();
    }

    fn insert_object_ref(conn: &Connection, tx: i64, subject: &str, predicate: &str, object: &str) {
        conn.execute(
            "INSERT INTO triples \
             (subject, predicate, object, object_type, \
              object_datatype, origin_id, tx, created_at, retracted) \
             VALUES (?, ?, ?, 'iri', 'xsd:string', 1, ?, 0, 0)",
            rusqlite::params![subject, predicate, object, tx],
        )
        .unwrap();
    }

    fn insert_numeric_value(
        conn: &Connection,
        tx: i64,
        subject: &str,
        predicate: &str,
        value: &str,
    ) {
        conn.execute(
            "INSERT INTO triples \
             (subject, predicate, object_value, object_type, \
              object_datatype, origin_id, tx, created_at, retracted) \
             VALUES (?, ?, ?, 'literal', 'xsd:decimal', 1, ?, 0, 0)",
            rusqlite::params![subject, predicate, value, tx],
        )
        .unwrap();
    }

    fn insert_range(conn: &Connection, tx: i64, property_iri: &str, range: &str) {
        conn.execute(
            "INSERT INTO triples \
             (subject, predicate, object, object_type, \
              object_datatype, origin_id, tx, created_at, retracted) \
             VALUES (?, 'rdfs:range', ?, 'iri', 'xsd:string', 1, ?, 0, 0)",
            rusqlite::params![property_iri, range, tx],
        )
        .unwrap();
    }

    fn insert_rdf_type(conn: &Connection, tx: i64, subject: &str, rdf_type: &str) {
        conn.execute(
            "INSERT INTO triples \
             (subject, predicate, object, object_type, \
              object_datatype, origin_id, tx, created_at, retracted) \
             VALUES (?, 'rdf:type', ?, 'iri', 'xsd:string', 1, ?, 0, 0)",
            rusqlite::params![subject, rdf_type, tx],
        )
        .unwrap();
    }

    #[test]
    fn test_evaluate_aggregation_sum() {
        let conn = setup_test_db();
        let tx = insert_tx(&conn);
        insert_aggregation(&conn, tx, "p:total", "SOMA({{p:hasItem}}.p:value)");
        insert_object_ref(&conn, tx, "inst:parent", "p:hasItem", "inst:child1");
        insert_object_ref(&conn, tx, "inst:parent", "p:hasItem", "inst:child2");
        insert_object_ref(&conn, tx, "inst:parent", "p:hasItem", "inst:child3");
        insert_numeric_value(&conn, tx, "inst:child1", "p:value", "10");
        insert_numeric_value(&conn, tx, "inst:child2", "p:value", "20");
        insert_numeric_value(&conn, tx, "inst:child3", "p:value", "30");

        let result = evaluate_aggregation_for_instance(&conn, "inst:parent", "p:total").unwrap();
        assert_eq!(result, "60");
    }

    #[test]
    fn count_filter_matches_literal_reference_and_relation_presence() {
        let conn = setup_test_db();
        let tx = insert_tx(&conn);
        insert_aggregation(
            &conn,
            tx,
            "p:count",
            r#"CONTAR({{p:hasItem}}) FILTER {"filters":[{"propertyIri":"p:status","operator":"eq","value":"active"},{"propertyIri":"p:status","operator":"neq","value":"inactive"},{"propertyIri":"p:status","operator":"exists"},{"propertyIri":"p:manager","operator":"eq","value":"inst:manager"},{"propertyIri":"p:missing","operator":"not_exists"}]}"#,
        );
        insert_object_ref(&conn, tx, "inst:parent", "p:hasItem", "inst:a");
        insert_object_ref(&conn, tx, "inst:parent", "p:hasItem", "inst:b");
        insert_object_ref(&conn, tx, "inst:parent", "p:hasItem", "inst:c");
        insert_numeric_value(&conn, tx, "inst:a", "p:status", "active");
        insert_numeric_value(&conn, tx, "inst:b", "p:status", "inactive");
        insert_numeric_value(&conn, tx, "inst:c", "p:status", "active");
        insert_object_ref(&conn, tx, "inst:a", "p:manager", "inst:manager");
        insert_object_ref(&conn, tx, "inst:c", "p:manager", "inst:other-manager");
        assert_eq!(
            evaluate_aggregation_for_instance(&conn, "inst:parent", "p:count").unwrap(),
            "1"
        );
    }

    #[test]
    fn filtered_count_preserves_multivalues_absence_retraction_and_snapshot() {
        use crate::eavto::{store, Object, Triple};

        let mut conn = setup_test_db();
        let initial = insert_tx(&conn);
        insert_aggregation(
            &conn,
            initial,
            "p:count-not-active",
            r#"CONTAR({{p:hasItem}}) FILTER {"filters":[{"propertyIri":"p:status","operator":"neq","value":"active"},{"propertyIri":"p:status","operator":"exists"},{"propertyIri":"p:missing","operator":"not_exists"}]}"#,
        );
        insert_aggregation(
            &conn,
            initial,
            "p:count-active",
            r#"CONTAR({{p:hasItem}}) FILTER {"filters":[{"propertyIri":"p:status","operator":"eq","value":"active"}]}"#,
        );
        let mut triples = vec![
            Triple::new("inst:parent", "p:hasItem", Object::Iri("inst:a".into())),
            Triple::new("inst:parent", "p:hasItem", Object::Iri("inst:b".into())),
            Triple::new("inst:parent", "p:hasItem", Object::Iri("inst:c".into())),
            Triple::new(
                "inst:a",
                "p:status",
                Object::Literal {
                    value: "active".into(),
                    datatype: Some("xsd:string".into()),
                    language: None,
                },
            ),
            Triple::new(
                "inst:a",
                "p:status",
                Object::Literal {
                    value: "archived".into(),
                    datatype: Some("xsd:string".into()),
                    language: None,
                },
            ),
            Triple::new(
                "inst:b",
                "p:status",
                Object::Literal {
                    value: "inactive".into(),
                    datatype: Some("xsd:string".into()),
                    language: None,
                },
            ),
            Triple::new(
                "inst:b",
                "p:status",
                Object::Literal {
                    value: "archived".into(),
                    datatype: Some("xsd:string".into()),
                    language: None,
                },
            ),
        ];
        for triple in &mut triples {
            triple.tx = initial;
            triple.origin_id = 1;
        }
        store::assert_triples(&mut conn, &triples, "test").unwrap();
        let before_retraction = crate::eavto::query::current_snapshot_tx(&conn).unwrap();
        assert_eq!(
            evaluate_aggregation_for_instance_as_of(
                &conn,
                "inst:parent",
                "p:count-not-active",
                before_retraction,
            )
            .unwrap(),
            "1"
        );
        assert_eq!(
            evaluate_aggregation_for_instance_as_of(
                &conn,
                "inst:parent",
                "p:count-active",
                before_retraction,
            )
            .unwrap(),
            "1"
        );

        let active_a = Triple::new(
            "inst:a",
            "p:status",
            Object::Literal {
                value: "active".into(),
                datatype: Some("xsd:string".into()),
                language: None,
            },
        );
        store::retract_triples(&mut conn, &[active_a], "test").unwrap();
        let after_retraction = crate::eavto::query::current_snapshot_tx(&conn).unwrap();
        assert_eq!(
            evaluate_aggregation_for_instance_as_of(
                &conn,
                "inst:parent",
                "p:count-active",
                before_retraction,
            )
            .unwrap(),
            "1"
        );
        assert_eq!(
            evaluate_aggregation_for_instance_as_of(
                &conn,
                "inst:parent",
                "p:count-active",
                after_retraction,
            )
            .unwrap(),
            "0"
        );
    }

    #[test]
    fn filtered_count_pages_one_hundred_thousand_candidates() {
        let conn = setup_test_db();
        let tx = insert_tx(&conn);
        insert_aggregation(
            &conn,
            tx,
            "p:count-active",
            r#"CONTAR({{p:hasItem}}) FILTER {"filters":[{"propertyIri":"p:status","operator":"eq","value":"active"}]}"#,
        );
        conn.execute(
            "WITH RECURSIVE n(value) AS (SELECT 1 UNION ALL SELECT value+1 FROM n WHERE value<100000) \
             INSERT INTO triples(subject,predicate,object,object_type,object_datatype,tx,origin_id,retracted,created_at,is_current) \
             SELECT 'inst:parent','p:hasItem','inst:item-'||printf('%06d',value),'iri','xsd:string',?1,1,0,0,1 FROM n",
            [tx],
        )
        .unwrap();
        conn.execute(
            "WITH RECURSIVE n(value) AS (SELECT 1 UNION ALL SELECT value+1 FROM n WHERE value<100000) \
             INSERT INTO triples(subject,predicate,object_value,object_type,object_datatype,tx,origin_id,retracted,created_at,is_current) \
             SELECT 'inst:item-'||printf('%06d',value),'p:status','active','literal','xsd:string',?1,1,0,0,1 FROM n WHERE value%2=0",
            [tx],
        )
        .unwrap();
        conn.execute_batch("BEGIN DEFERRED").unwrap();
        let started = std::time::Instant::now();
        let result =
            evaluate_aggregation_for_instance_as_of(&conn, "inst:parent", "p:count-active", tx)
                .unwrap();
        eprintln!(
            "AGGREGATION_FILTERED_COUNT_100K elapsed_ms={}",
            started.elapsed().as_millis()
        );
        assert_eq!(result, "50000");
        conn.execute_batch("ROLLBACK").unwrap();
    }

    #[test]
    fn count_filter_as_of_reports_exact_before_and_after_values() {
        let conn = setup_test_db();
        let before_tx = insert_tx(&conn);
        insert_aggregation(
            &conn,
            before_tx,
            "p:count",
            r#"CONTAR({{p:hasItem}}) FILTER {"filters":[{"propertyIri":"p:status","operator":"eq","value":"active"}]}"#,
        );
        insert_object_ref(&conn, before_tx, "inst:parent", "p:hasItem", "inst:child");
        insert_numeric_value(&conn, before_tx, "inst:child", "p:status", "active");

        let after_tx = insert_tx(&conn);
        insert_numeric_value(&conn, after_tx, "inst:child", "p:status", "inactive");
        conn.execute(
            "UPDATE triples SET is_current=0 WHERE subject='inst:child' AND predicate='p:status' AND tx=?1",
            [before_tx],
        ).unwrap();
        assert_eq!(
            evaluate_aggregation_for_instance_as_of(&conn, "inst:parent", "p:count", before_tx)
                .unwrap(),
            "1"
        );
        assert_eq!(
            evaluate_aggregation_for_instance_as_of(&conn, "inst:parent", "p:count", after_tx)
                .unwrap(),
            "0"
        );
        assert!(aggregation_related_candidate_as_of(
            &conn,
            "inst:parent",
            "p:hasItem",
            "inst:child",
            before_tx
        )
        .unwrap());
    }

    #[test]
    fn inverse_count_as_of_uses_latest_owner_after_relation_replacement() {
        let conn = setup_test_db();
        let before_tx = insert_tx(&conn);
        insert_aggregation(&conn, before_tx, "p:count", "CONTAR({{p:hasParent}})");
        conn.execute(
            "INSERT INTO triples (subject,predicate,object,object_type,object_datatype,origin_id,tx,created_at,retracted) VALUES ('p:hasParent','rdfs:domain','p:Child','iri','xsd:string',1,?1,0,0)",
            [before_tx],
        ).unwrap();
        insert_rdf_type(&conn, before_tx, "inst:owner-a", "p:Parent");
        insert_rdf_type(&conn, before_tx, "inst:owner-b", "p:Parent");
        insert_rdf_type(&conn, before_tx, "inst:child", "p:Child");
        insert_object_ref(
            &conn,
            before_tx,
            "inst:child",
            "p:hasParent",
            "inst:owner-a",
        );

        let after_tx = insert_tx(&conn);
        insert_object_ref(&conn, after_tx, "inst:child", "p:hasParent", "inst:owner-b");
        conn.execute(
            "UPDATE triples SET is_current=0 WHERE subject='inst:child' AND predicate='p:hasParent' AND tx=?1",
            [before_tx],
        ).unwrap();
        assert_eq!(
            evaluate_aggregation_for_instance_as_of(&conn, "inst:owner-a", "p:count", before_tx)
                .unwrap(),
            "1"
        );
        assert_eq!(
            evaluate_aggregation_for_instance_as_of(&conn, "inst:owner-b", "p:count", before_tx)
                .unwrap(),
            "0"
        );
        assert_eq!(
            evaluate_aggregation_for_instance_as_of(&conn, "inst:owner-a", "p:count", after_tx)
                .unwrap(),
            "0"
        );
        assert_eq!(
            evaluate_aggregation_for_instance_as_of(&conn, "inst:owner-b", "p:count", after_tx)
                .unwrap(),
            "1"
        );
    }

    #[test]
    fn test_evaluate_aggregation_avg() {
        let conn = setup_test_db();
        let tx = insert_tx(&conn);
        insert_aggregation(&conn, tx, "p:avg", "MÉDIA({{p:hasItem}}.p:value)");
        insert_object_ref(&conn, tx, "inst:parent", "p:hasItem", "inst:child1");
        insert_object_ref(&conn, tx, "inst:parent", "p:hasItem", "inst:child2");
        insert_object_ref(&conn, tx, "inst:parent", "p:hasItem", "inst:child3");
        insert_numeric_value(&conn, tx, "inst:child1", "p:value", "10");
        insert_numeric_value(&conn, tx, "inst:child2", "p:value", "20");
        insert_numeric_value(&conn, tx, "inst:child3", "p:value", "30");

        let result = evaluate_aggregation_for_instance(&conn, "inst:parent", "p:avg").unwrap();
        let parsed: f64 = result.parse().unwrap();
        assert!(
            (parsed - 20.0).abs() < 1e-10,
            "expected 20.0, got {}",
            result
        );
    }

    #[test]
    fn test_evaluate_aggregation_min() {
        let conn = setup_test_db();
        let tx = insert_tx(&conn);
        insert_aggregation(&conn, tx, "p:minval", "MÍNIMO({{p:hasItem}}.p:value)");
        insert_object_ref(&conn, tx, "inst:parent", "p:hasItem", "inst:child1");
        insert_object_ref(&conn, tx, "inst:parent", "p:hasItem", "inst:child2");
        insert_object_ref(&conn, tx, "inst:parent", "p:hasItem", "inst:child3");
        insert_numeric_value(&conn, tx, "inst:child1", "p:value", "10");
        insert_numeric_value(&conn, tx, "inst:child2", "p:value", "3");
        insert_numeric_value(&conn, tx, "inst:child3", "p:value", "7");

        let result = evaluate_aggregation_for_instance(&conn, "inst:parent", "p:minval").unwrap();
        assert_eq!(result, "3");
    }

    #[test]
    fn test_evaluate_aggregation_max() {
        let conn = setup_test_db();
        let tx = insert_tx(&conn);
        insert_aggregation(&conn, tx, "p:maxval", "MÁXIMO({{p:hasItem}}.p:value)");
        insert_object_ref(&conn, tx, "inst:parent", "p:hasItem", "inst:child1");
        insert_object_ref(&conn, tx, "inst:parent", "p:hasItem", "inst:child2");
        insert_object_ref(&conn, tx, "inst:parent", "p:hasItem", "inst:child3");
        insert_numeric_value(&conn, tx, "inst:child1", "p:value", "10");
        insert_numeric_value(&conn, tx, "inst:child2", "p:value", "3");
        insert_numeric_value(&conn, tx, "inst:child3", "p:value", "7");

        let result = evaluate_aggregation_for_instance(&conn, "inst:parent", "p:maxval").unwrap();
        assert_eq!(result, "10");
    }

    #[test]
    fn test_evaluate_aggregation_count() {
        let conn = setup_test_db();
        let tx = insert_tx(&conn);
        insert_aggregation(&conn, tx, "p:count", "CONTAR({{p:hasItem}})");
        insert_object_ref(&conn, tx, "inst:parent", "p:hasItem", "inst:child1");
        insert_object_ref(&conn, tx, "inst:parent", "p:hasItem", "inst:child2");
        insert_object_ref(&conn, tx, "inst:parent", "p:hasItem", "inst:child3");
        insert_object_ref(&conn, tx, "inst:parent", "p:hasItem", "inst:child4");

        let result = evaluate_aggregation_for_instance(&conn, "inst:parent", "p:count").unwrap();
        assert_eq!(result, "4");
    }

    #[test]
    fn test_count_inverse_ignores_superseded_relationship_rows() {
        let conn = setup_test_db();
        let tx = insert_tx(&conn);
        insert_aggregation(&conn, tx, "p:count", "CONTAR({{p:hasParent}})");
        conn.execute(
            "INSERT INTO triples (subject,predicate,object,object_type,object_datatype,origin_id,tx,created_at,retracted)
             VALUES ('p:hasParent','rdfs:domain','p:Child','iri','xsd:string',1,?1,0,0)",
            [tx],
        ).unwrap();
        insert_rdf_type(&conn, tx, "inst:parent", "p:Parent");
        insert_rdf_type(&conn, tx, "inst:other-parent", "p:Parent");
        insert_rdf_type(&conn, tx, "inst:child", "p:Child");
        insert_object_ref(&conn, tx, "inst:child", "p:hasParent", "inst:parent");

        let replacement_tx = insert_tx(&conn);
        insert_object_ref(
            &conn,
            replacement_tx,
            "inst:child",
            "p:hasParent",
            "inst:other-parent",
        );
        conn.execute(
            "UPDATE triples SET is_current=0 WHERE subject='inst:child' AND predicate='p:hasParent' AND tx=?1",
            [tx],
        ).unwrap();

        assert_eq!(
            evaluate_aggregation_for_instance(&conn, "inst:parent", "p:count").unwrap(),
            "0"
        );
        assert_eq!(
            evaluate_aggregation_for_instance(&conn, "inst:other-parent", "p:count").unwrap(),
            "1"
        );
    }

    #[test]
    fn test_evaluate_aggregation_avg_empty_fails() {
        let conn = setup_test_db();
        let tx = insert_tx(&conn);
        insert_aggregation(&conn, tx, "p:avg", "MÉDIA({{p:hasItem}}.p:value)");

        let err = evaluate_aggregation_for_instance(&conn, "inst:parent", "p:avg").unwrap_err();
        assert!(
            err.to_lowercase().contains("média")
                || err.to_lowercase().contains("media")
                || err.contains("related")
                || err.contains("relacionad"),
            "unexpected error: {}",
            err
        );
    }

    #[test]
    fn test_evaluate_aggregation_missing_subprop_skips() {
        let conn = setup_test_db();
        let tx = insert_tx(&conn);
        insert_aggregation(&conn, tx, "p:total", "SOMA({{p:hasItem}}.p:missing)");
        insert_object_ref(&conn, tx, "inst:parent", "p:hasItem", "inst:child1");

        let result = evaluate_aggregation_for_instance(&conn, "inst:parent", "p:total").unwrap();
        assert_eq!(result, "0");
    }

    #[test]
    fn test_evaluate_aggregation_partial_missing_subprop_sums_present_values() {
        let conn = setup_test_db();
        let tx = insert_tx(&conn);
        insert_aggregation(&conn, tx, "p:total", "SOMA({{p:hasItem}}.p:value)");
        insert_object_ref(&conn, tx, "inst:parent", "p:hasItem", "inst:child1");
        insert_object_ref(&conn, tx, "inst:parent", "p:hasItem", "inst:child2");
        insert_numeric_value(&conn, tx, "inst:child1", "p:value", "100");

        let result = evaluate_aggregation_for_instance(&conn, "inst:parent", "p:total").unwrap();
        assert_eq!(result, "100");
    }

    #[test]
    fn test_validate_aggregation_valid_syntax_soma() {
        assert!(validate_aggregation("SOMA({{p:items}}.p:value)").is_ok());
    }

    #[test]
    fn test_validate_aggregation_valid_syntax_count() {
        assert!(validate_aggregation("CONTAR({{p:members}})").is_ok());
    }

    #[test]
    fn test_validate_aggregation_valid_syntax_english() {
        assert!(validate_aggregation("SUM({{p:items}}.p:value)").is_ok());
        assert!(validate_aggregation("COUNT({{p:items}})").is_ok());
        assert!(validate_aggregation("AVG({{p:items}}.p:value)").is_ok());
        assert!(validate_aggregation("MIN({{p:items}}.p:value)").is_ok());
        assert!(validate_aggregation("MAX({{p:items}}.p:value)").is_ok());
    }

    #[test]
    fn test_validate_aggregation_rejects_arithmetic() {
        let err = validate_aggregation("SOMA({{p:items}}.p:value) + 5").unwrap_err();
        assert!(
            !err.to_string().is_empty(),
            "should return a non-empty error"
        );
    }

    #[test]
    fn test_validate_aggregation_references_accepts_object_property_source() {
        let conn = setup_test_db();
        let tx = insert_tx(&conn);
        insert_rdf_type(&conn, tx, "p:sourceProp", "owl:ObjectProperty");
        insert_rdf_type(&conn, tx, "p:subProp", "owl:DatatypeProperty");
        insert_range(&conn, tx, "p:subProp", "xsd:decimal");
        let result = validate_aggregation_references(&conn, "SOMA({{p:sourceProp}}.p:subProp)");
        assert!(
            result.is_ok(),
            "should accept object property as source: {:?}",
            result
        );
    }

    #[test]
    fn test_validate_aggregation_references_rejects_bare_source_prop() {
        let conn = setup_test_db();
        let err = validate_aggregation_references(&conn, "SOMA({{bareSourceProp}}.p:subProp)")
            .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("bareSourceProp") && (msg.contains("IRI") || msg.contains("prefixo")),
            "error should mention invalid IRI: {}",
            msg
        );
    }

    #[test]
    fn test_validate_aggregation_references_rejects_bare_sub_prop() {
        let conn = setup_test_db();
        let tx = insert_tx(&conn);
        insert_rdf_type(&conn, tx, "p:sourceProp", "owl:ObjectProperty");
        let err = validate_aggregation_references(&conn, "SOMA({{p:sourceProp}}.bareSubProp)")
            .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("bareSubProp") && (msg.contains("IRI") || msg.contains("prefixo")),
            "error should mention invalid IRI: {}",
            msg
        );
    }

    #[test]
    fn test_validate_aggregation_references_rejects_nonexistent_source_prop() {
        let conn = setup_test_db();
        let err = validate_aggregation_references(&conn, "SOMA({{p:nonexistent}}.p:subProp)")
            .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("p:nonexistent")
                && (msg.contains("encontrada") || msg.contains("not found")),
            "error should mention nonexistent property: {}",
            msg
        );
    }

    #[test]
    fn test_validate_aggregation_references_count_accepts_bare_source_iri_format_check() {
        let conn = setup_test_db();
        let tx = insert_tx(&conn);
        insert_rdf_type(&conn, tx, "p:members", "owl:ObjectProperty");
        let result = validate_aggregation_references(&conn, "CONTAR({{p:members}})");
        assert!(
            result.is_ok(),
            "CONTAR with valid source_prop should pass: {:?}",
            result
        );
    }

    #[test]
    fn test_parse_aggregation_call_soma() {
        let call = parse_aggregation_call("SOMA({{p:items}}.p:value)").unwrap();
        assert_eq!(call.func, AggregationFunc::Sum);
        assert_eq!(call.source_prop, "p:items");
        assert_eq!(call.sub_prop.as_deref(), Some("p:value"));
    }

    #[test]
    fn test_parse_aggregation_call_count_no_subprop() {
        let call = parse_aggregation_call("CONTAR({{p:members}})").unwrap();
        assert_eq!(call.func, AggregationFunc::Count);
        assert_eq!(call.source_prop, "p:members");
        assert!(call.sub_prop.is_none());
    }

    #[test]
    fn test_parse_aggregation_call_rejects_count_with_subprop() {
        let err = parse_aggregation_call("CONTAR({{p:members}}.p:name)").unwrap_err();
        assert!(!err.is_empty(), "should return non-empty error");
    }

    #[test]
    fn test_parse_aggregation_call_rejects_sum_without_subprop() {
        let err = parse_aggregation_call("SOMA({{p:items}})").unwrap_err();
        assert!(!err.is_empty(), "should return non-empty error");
    }

    #[test]
    fn test_parse_aggregation_call_rejects_unknown_function() {
        let err = parse_aggregation_call("UNKNOWN({{p:items}}.p:value)").unwrap_err();
        assert!(!err.is_empty(), "should return non-empty error");
    }

    #[test]
    fn test_evaluate_aggregation_sum_returns_integer_when_whole() {
        let conn = setup_test_db();
        let tx = insert_tx(&conn);
        insert_aggregation(&conn, tx, "p:total", "SOMA({{p:hasItem}}.p:value)");
        insert_object_ref(&conn, tx, "inst:parent", "p:hasItem", "inst:child1");
        insert_numeric_value(&conn, tx, "inst:child1", "p:value", "5");

        let result = evaluate_aggregation_for_instance(&conn, "inst:parent", "p:total").unwrap();
        assert!(
            !result.contains('.'),
            "integer result should not have decimal point: {}",
            result
        );
        assert_eq!(result, "5");
    }

    #[test]
    fn test_evaluate_aggregation_avg_returns_decimal() {
        let conn = setup_test_db();
        let tx = insert_tx(&conn);
        insert_aggregation(&conn, tx, "p:avg", "MÉDIA({{p:hasItem}}.p:value)");
        insert_object_ref(&conn, tx, "inst:parent", "p:hasItem", "inst:child1");
        insert_object_ref(&conn, tx, "inst:parent", "p:hasItem", "inst:child2");
        insert_numeric_value(&conn, tx, "inst:child1", "p:value", "1");
        insert_numeric_value(&conn, tx, "inst:child2", "p:value", "2");

        let result = evaluate_aggregation_for_instance(&conn, "inst:parent", "p:avg").unwrap();
        let parsed: f64 = result.parse().unwrap();
        assert!((parsed - 1.5).abs() < 1e-10, "expected 1.5, got {}", result);
    }
}
