use super::*;

impl Individual {
    pub fn get_from_retracted(conn: &Connection, iri: impl Into<String>) -> Result<Option<Self>> {
        let iri = iri.into();
        let retracted = query::get_retracted_by_entity(conn, &iri)?;
        if retracted.triples.is_empty() {
            return Ok(None);
        }

        let label = retracted
            .triples
            .iter()
            .find(|t| t.predicate == rdfs::LABEL)
            .and_then(|t| t.object.as_literal());

        let icon = retracted
            .triples
            .iter()
            .find(|t| t.predicate == "foundation:hasIcon")
            .and_then(|t| match &t.object {
                Object::Iri(iri) => crate::owl::icon_iri_to_display(conn, iri),
                Object::Literal { value, .. } => Some(crate::owl::icon_literal_to_display(value)),
                _ => None,
            });

        let comment = retracted
            .triples
            .iter()
            .find(|t| t.predicate == rdfs::COMMENT)
            .and_then(|t| t.object.as_literal());

        let prop_triples: Vec<_> = retracted
            .triples
            .into_iter()
            .filter(|t| {
                t.predicate != rdfs::LABEL
                    && t.predicate != rdfs::COMMENT
                    && t.predicate != "foundation:hasIcon"
            })
            .collect();

        let property_tx: Vec<i64> = prop_triples.iter().map(|t| t.tx).collect();
        let properties: Vec<(String, Object)> = prop_triples
            .into_iter()
            .map(|t| (t.predicate, t.object))
            .collect();

        Ok(Some(Self {
            iri,
            label,
            icon,
            comment,
            types: Vec::new(),
            properties,
            property_tx,
            backlinks: Vec::new(),
            forward_group_totals: std::collections::HashMap::new(),
            forward_value_cutoffs: std::collections::HashMap::new(),
        }))
    }

    /// Checks for any current direct fact without loading properties or backlinks.
    pub fn exists(conn: &Connection, iri: &str) -> Result<bool> {
        Ok(query::entity_exists(conn, iri)?)
    }

    /// Returns the first typed value of a direct property at the requested snapshot.
    pub fn first_property_value_as_of(
        conn: &Connection,
        iri: &str,
        property: &str,
        snapshot_tx: i64,
    ) -> Result<Option<Object>> {
        Ok(
            query::first_by_entity_predicate_as_of(conn, iri, property, snapshot_tx)?
                .map(|triple| triple.object),
        )
    }

    pub fn get(conn: &Connection, iri: impl Into<String>) -> Result<Option<Self>> {
        let snapshot_tx = query::current_snapshot_tx(conn)?;
        Self::get_with_property_page(
            conn,
            iri,
            snapshot_tx,
            rdfs::LABEL,
            rdfs::COMMENT,
            "foundation:hasIcon",
            rdf::TYPE,
            5,
        )
    }

    /// Load an entity shell and the first page of values for each property at a stable snapshot.
    /// Values are fetched in bounded pages so large collections are never materialized here.
    /// The caller supplies system predicate IRIs so the generic OWL layer does not depend on a
    /// domain vocabulary.
    pub fn get_with_property_page(
        conn: &Connection,
        iri: impl Into<String>,
        snapshot_tx: i64,
        label_predicate: &str,
        comment_predicate: &str,
        icon_predicate: &str,
        type_predicate: &str,
        per_property_limit: usize,
    ) -> Result<Option<Self>> {
        let iri = iri.into();
        let started = std::time::Instant::now();
        let label_triples =
            query::get_by_entity_predicate_as_of(conn, &iri, label_predicate, snapshot_tx)?;
        let comment_triples =
            query::get_by_entity_predicate_as_of(conn, &iri, comment_predicate, snapshot_tx)?;
        let icon_triples =
            query::get_by_entity_predicate_as_of(conn, &iri, icon_predicate, snapshot_tx)?;
        let type_triples =
            query::get_by_entity_predicate_as_of(conn, &iri, type_predicate, snapshot_tx)?;

        let excluded = [
            label_predicate,
            comment_predicate,
            icon_predicate,
            type_predicate,
        ];
        let property_rows = query::get_entity_property_triples_grouped_limited_as_of(
            conn,
            &iri,
            snapshot_tx,
            per_property_limit,
            &excluded,
        )?;

        if label_triples.triples.is_empty()
            && comment_triples.triples.is_empty()
            && icon_triples.triples.is_empty()
            && type_triples.triples.is_empty()
            && property_rows.is_empty()
        {
            return Ok(None);
        }

        let label = label_triples
            .triples
            .first()
            .and_then(|triple| triple.object.as_literal());
        let comment = comment_triples
            .triples
            .first()
            .and_then(|triple| triple.object.as_literal());
        let icon = icon_triples
            .triples
            .first()
            .and_then(|triple| match &triple.object {
                Object::Iri(icon_iri) => crate::owl::icon_iri_to_display(conn, icon_iri),
                Object::Literal { value, .. } => Some(crate::owl::icon_literal_to_display(value)),
                _ => None,
            });
        let types: Vec<Thing> = type_triples
            .triples
            .iter()
            .filter_map(|triple| triple.object.as_iri())
            .map(|type_iri| Thing::get(conn, type_iri))
            .collect();

        let mut properties = Vec::with_capacity(property_rows.len());
        let mut property_tx = Vec::with_capacity(property_rows.len());
        let mut forward_group_totals = std::collections::HashMap::new();
        let mut forward_value_cutoffs = std::collections::HashMap::new();
        let mut values_seen = std::collections::HashMap::<String, usize>::new();

        for row in property_rows {
            let predicate = row.triple.predicate.clone();
            let seen = values_seen.entry(predicate.clone()).or_default();
            *seen += 1;
            if row.group_total > per_property_limit {
                forward_group_totals.insert(predicate.clone(), row.group_total);
                if *seen == per_property_limit {
                    let object_key = row
                        .triple
                        .object
                        .as_iri()
                        .map(str::to_string)
                        .or_else(|| row.triple.object.as_literal())
                        .unwrap_or_default();
                    forward_value_cutoffs.insert(predicate.clone(), (row.triple.tx, object_key));
                }
            }
            property_tx.push(row.triple.tx);
            properties.push((predicate, row.triple.object));
        }

        let backlinks = query::get_backlinks_grouped_limited(conn, &iri, 5)?;
        let elapsed = started.elapsed().as_millis();
        if elapsed > 30 {
            crate::diagnostics::log_backend(
                "debug",
                &format!(
                    "[OWL] Individual::get_with_property_page({}) props={} backlinks={} {}ms",
                    iri,
                    properties.len(),
                    backlinks.len(),
                    elapsed
                ),
            );
        }

        Ok(Some(Self {
            iri,
            label,
            icon,
            comment,
            types,
            properties,
            property_tx,
            backlinks,
            forward_group_totals,
            forward_value_cutoffs,
        }))
    }

    /// Retract all triples for the given entity IRI, including references to it from other entities.
    ///
    /// Cascade rules are configured on the CLASS, not the property:
    /// - `foundation:cascadeDeleteDomain propIRI` — when this class is retracted, also retract all
    ///   subjects that hold `(subject, propIRI, this_iri)` (children reference the parent)
    /// - `foundation:cascadeDeleteRange propIRI` — when this class is retracted, also retract all
    ///   IRIs that this entity references via `(this_iri, propIRI, target)` (parent references children)
    pub fn retract(conn: &mut Connection, iri: &str, origin: &str) -> Result<()> {
        let mut summary = Vec::new();
        let mut retracted = Vec::new();
        Self::retract_inner(conn, iri, origin, &mut summary, &mut retracted)
    }

    /// Retract an individual and return a per-rule cascade summary: `(property_iri, direction, count)`.
    pub fn retract_with_summary(
        conn: &mut Connection,
        iri: &str,
        origin: &str,
    ) -> Result<Vec<(String, String, usize)>> {
        let mut summary: Vec<(String, String, usize)> = Vec::new();
        let mut retracted = Vec::new();
        Self::retract_inner(conn, iri, origin, &mut summary, &mut retracted)?;
        Ok(summary)
    }

    /// Retract an individual and return all IRIs that were retracted (root + cascade children).
    pub fn retract_collecting(
        conn: &mut Connection,
        iri: &str,
        origin: &str,
    ) -> Result<Vec<String>> {
        let mut summary = Vec::new();
        let mut retracted = Vec::new();
        Self::retract_inner(conn, iri, origin, &mut summary, &mut retracted)?;
        Ok(retracted)
    }

    /// Retract an individual and return both all retracted IRIs and the cascade summary.
    pub fn retract_collecting_with_summary(
        conn: &mut Connection,
        iri: &str,
        origin: &str,
    ) -> Result<(Vec<String>, Vec<(String, String, usize)>)> {
        let mut summary = Vec::new();
        let mut retracted = Vec::new();
        Self::retract_inner(conn, iri, origin, &mut summary, &mut retracted)?;
        Ok((retracted, summary))
    }

    fn retract_inner(
        conn: &mut Connection,
        iri: &str,
        origin: &str,
        summary: &mut Vec<(String, String, usize)>,
        retracted: &mut Vec<String>,
    ) -> Result<()> {
        crate::owl::check_system_locked(conn, iri, None)?;
        retracted.push(iri.to_string());

        let type_iris: Vec<String> = query::get_by_entity_predicate(conn, iri, rdf::TYPE)
            .map(|r| {
                r.triples
                    .into_iter()
                    .filter_map(|t| t.object.as_iri().map(|s| s.to_string()))
                    .collect()
            })
            .unwrap_or_default();

        for class_iri in &type_iris {
            let domain_props: Vec<String> =
                query::get_by_entity_predicate(conn, class_iri, "foundation:cascadeDeleteDomain")
                    .map(|r| {
                        r.triples
                            .into_iter()
                            .filter_map(|t| t.object.as_iri().map(|s| s.to_string()))
                            .collect()
                    })
                    .unwrap_or_default();

            for prop in &domain_props {
                let children: Vec<String> = query::get_by_predicate_object(conn, prop, iri)
                    .map(|r| r.triples.into_iter().map(|t| t.subject).collect())
                    .unwrap_or_default();
                let count = children.len();
                for child in children {
                    Self::retract_inner(conn, &child, origin, summary, retracted)?;
                }
                if count > 0 {
                    summary.push((prop.clone(), "domain".to_string(), count));
                }
            }

            let range_props: Vec<String> =
                query::get_by_entity_predicate(conn, class_iri, "foundation:cascadeDeleteRange")
                    .map(|r| {
                        r.triples
                            .into_iter()
                            .filter_map(|t| t.object.as_iri().map(|s| s.to_string()))
                            .collect()
                    })
                    .unwrap_or_default();

            for prop in &range_props {
                let targets: Vec<String> = query::get_by_entity_predicate(conn, iri, prop)
                    .map(|r| {
                        r.triples
                            .into_iter()
                            .filter_map(|t| t.object.as_iri().map(|s| s.to_string()))
                            .collect()
                    })
                    .unwrap_or_default();
                let count = targets.len();
                for target in targets {
                    Self::retract_inner(conn, &target, origin, summary, retracted)?;
                }
                if count > 0 {
                    summary.push((prop.clone(), "range".to_string(), count));
                }
            }
        }

        let mut triples = query::get_by_entity(conn, iri)?.triples;
        triples.extend(query::get_by_object_iri(conn, iri)?.triples);
        if !triples.is_empty() {
            store::retract_triples(conn, &triples, origin)?;
        }
        Ok(())
    }

    /// Compute the cascade delete impact without performing any writes.
    /// Returns `(cascade_items, backlink_count)` where:
    /// - `cascade_items`: list of `(iri, label, type_label)` for each individual cascade-retracted
    /// - `backlink_count`: triples from other entities pointing to this IRI (references cleaned up,
    ///   those entities are NOT deleted)
    pub fn compute_delete_impact(
        conn: &Connection,
        iri: &str,
    ) -> Result<(Vec<(String, String, String)>, usize)> {
        let mut visited = std::collections::HashSet::new();
        let mut cascade_items: Vec<(String, String, String)> = Vec::new();
        compute_impact_inner(conn, iri, &mut visited, &mut cascade_items)?;
        let backlink_count = query::get_by_object_iri(conn, iri)?.triples.len();
        Ok((cascade_items, backlink_count))
    }

    pub fn restore(conn: &mut Connection, iri: &str, origin: &str) -> Result<()> {
        let retract_tx = query::get_retraction_tx(conn, iri)?.ok_or_else(|| {
            OwlError::NotFound(format!(
                "Individual '{}' has no retracted triples to restore",
                iri
            ))
        })?;

        let last_active = query::get_last_active_by_entity_before_tx(conn, iri, retract_tx)?;
        if last_active.triples.is_empty() {
            return Err(OwlError::NotFound(format!(
                "No active triples found for '{}' before retraction tx {}",
                iri, retract_tx
            )));
        }

        let triples: Vec<Triple> = last_active
            .triples
            .into_iter()
            .map(|t| Triple::new(t.subject, t.predicate, t.object))
            .collect();

        store::assert_triples(conn, &triples, origin)?;
        Ok(())
    }

    pub fn search(conn: &Connection) -> Result<Vec<String>> {
        let result = query::get_by_predicate(conn, rdf::TYPE)?;
        let mut seen = std::collections::HashSet::new();
        let iris = result
            .triples
            .into_iter()
            .filter_map(|t| {
                if let Some(class_iri) = t.object.as_iri() {
                    if !class_iri.starts_with("owl:")
                        && !class_iri.starts_with("rdfs:")
                        && !class_iri.starts_with("rdf:")
                        && class_iri != "owl:Class"
                        && seen.insert(t.subject.clone())
                    {
                        Some(t.subject)
                    } else {
                        None
                    }
                } else {
                    None
                }
            })
            .collect();
        Ok(iris)
    }

    /// Batch-loads active triples for a list of individual IRIs in a single query.
    pub fn batch_load_triples(
        conn: &Connection,
        iris: &[String],
    ) -> Result<std::collections::HashMap<String, Vec<Triple>>> {
        query::batch_load_triples_for_subjects(conn, iris)
            .map_err(|e| OwlError::DatabaseError(e.to_string()))
    }

    /// Batch-loads retracted triples for a list of individual IRIs in a single query.
    pub fn batch_load_retracted_triples(
        conn: &Connection,
        iris: &[String],
    ) -> Result<std::collections::HashMap<String, Vec<Triple>>> {
        query::batch_load_retracted_triples_for_subjects(conn, iris)
            .map_err(|e| OwlError::DatabaseError(e.to_string()))
    }
}

fn entity_label_and_type(conn: &Connection, iri: &str) -> (String, String) {
    let label = query::get_by_entity_predicate(conn, iri, rdfs::LABEL)
        .ok()
        .and_then(|r| r.triples.into_iter().next())
        .and_then(|t| t.object.as_literal().map(|s| s.to_string()))
        .unwrap_or_else(|| iri.to_string());
    let type_label = query::get_by_entity_predicate(conn, iri, rdf::TYPE)
        .ok()
        .and_then(|r| r.triples.into_iter().next())
        .and_then(|t| t.object.as_iri().map(|s| s.to_string()))
        .and_then(|class_iri| {
            query::get_by_entity_predicate(conn, &class_iri, rdfs::LABEL)
                .ok()
                .and_then(|r| r.triples.into_iter().next())
                .and_then(|t| t.object.as_literal().map(|s| s.to_string()))
        })
        .unwrap_or_default();
    (label, type_label)
}

fn compute_impact_inner(
    conn: &Connection,
    iri: &str,
    visited: &mut std::collections::HashSet<String>,
    cascade_items: &mut Vec<(String, String, String)>,
) -> Result<()> {
    if !visited.insert(iri.to_string()) {
        return Ok(());
    }

    let type_iris: Vec<String> = query::get_by_entity_predicate(conn, iri, rdf::TYPE)
        .map(|r| {
            r.triples
                .into_iter()
                .filter_map(|t| t.object.as_iri().map(|s| s.to_string()))
                .collect()
        })
        .unwrap_or_default();

    for class_iri in &type_iris {
        let domain_props: Vec<String> =
            query::get_by_entity_predicate(conn, class_iri, "foundation:cascadeDeleteDomain")
                .map(|r| {
                    r.triples
                        .into_iter()
                        .filter_map(|t| t.object.as_iri().map(|s| s.to_string()))
                        .collect()
                })
                .unwrap_or_default();

        for prop in &domain_props {
            let children: Vec<String> = query::get_by_predicate_object(conn, prop, iri)
                .map(|r| r.triples.into_iter().map(|t| t.subject).collect())
                .unwrap_or_default();
            for child in children {
                let (label, type_label) = entity_label_and_type(conn, &child);
                cascade_items.push((child.clone(), label, type_label));
                compute_impact_inner(conn, &child, visited, cascade_items)?;
            }
        }

        let range_props: Vec<String> =
            query::get_by_entity_predicate(conn, class_iri, "foundation:cascadeDeleteRange")
                .map(|r| {
                    r.triples
                        .into_iter()
                        .filter_map(|t| t.object.as_iri().map(|s| s.to_string()))
                        .collect()
                })
                .unwrap_or_default();

        for prop in &range_props {
            let targets: Vec<String> = query::get_by_entity_predicate(conn, iri, prop)
                .map(|r| {
                    r.triples
                        .into_iter()
                        .filter_map(|t| t.object.as_iri().map(|s| s.to_string()))
                        .collect()
                })
                .unwrap_or_default();
            for target in targets {
                let (label, type_label) = entity_label_and_type(conn, &target);
                cascade_items.push((target.clone(), label, type_label));
                compute_impact_inner(conn, &target, visited, cascade_items)?;
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eavto::test_helpers::setup_test_db;
    use crate::owl::vocabulary::rdf;

    #[test]
    fn test_get_from_retracted_returns_none_when_nothing_retracted() {
        let mut conn = setup_test_db();

        store::assert_triples(
            &mut conn,
            &[Triple::new(
                "foundation:Alice",
                rdf::TYPE,
                Object::Iri("foundation:Person".to_string()),
            )],
            "test",
        )
        .unwrap();

        let result = Individual::get_from_retracted(&conn, "foundation:Alice").unwrap();
        assert!(
            result.is_none(),
            "No retracted triples → should return None"
        );
    }

    #[test]
    fn test_get_from_retracted_returns_none_for_unknown_iri() {
        let conn = setup_test_db();

        let result = Individual::get_from_retracted(&conn, "foundation:Unknown").unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_get_from_retracted_finds_deleted_individual() {
        let mut conn = setup_test_db();

        store::assert_triples(
            &mut conn,
            &[
                Triple::new(
                    "foundation:Alice",
                    rdf::TYPE,
                    Object::Iri("foundation:Person".to_string()),
                ),
                Triple::new(
                    "foundation:Alice",
                    rdfs::LABEL,
                    Object::Literal {
                        value: "Alice".to_string(),
                        datatype: Some("xsd:string".to_string()),
                        language: None,
                    },
                ),
                Triple::new("foundation:Alice", "foundation:age", Object::Integer(30)),
            ],
            "test",
        )
        .unwrap();

        Individual::retract(&mut conn, "foundation:Alice", "test").unwrap();

        let result = Individual::get_from_retracted(&conn, "foundation:Alice").unwrap();
        assert!(result.is_some(), "Should find retracted individual");

        let ind = result.unwrap();
        assert_eq!(ind.iri, "foundation:Alice");
        assert_eq!(ind.label, Some("Alice".to_string()));
        assert!(ind.properties.iter().any(|(p, _)| p == "foundation:age"));
    }

    #[test]
    fn test_get_from_retracted_extracts_label_and_comment() {
        let mut conn = setup_test_db();

        store::assert_triples(
            &mut conn,
            &[
                Triple::new(
                    "foundation:Bob",
                    rdf::TYPE,
                    Object::Iri("foundation:Person".to_string()),
                ),
                Triple::new(
                    "foundation:Bob",
                    rdfs::LABEL,
                    Object::Literal {
                        value: "Bob Smith".to_string(),
                        datatype: Some("xsd:string".to_string()),
                        language: None,
                    },
                ),
                Triple::new(
                    "foundation:Bob",
                    rdfs::COMMENT,
                    Object::Literal {
                        value: "A test person".to_string(),
                        datatype: Some("xsd:string".to_string()),
                        language: None,
                    },
                ),
            ],
            "test",
        )
        .unwrap();

        Individual::retract(&mut conn, "foundation:Bob", "test").unwrap();

        let ind = Individual::get_from_retracted(&conn, "foundation:Bob")
            .unwrap()
            .unwrap();
        assert_eq!(ind.label, Some("Bob Smith".to_string()));
        assert_eq!(ind.comment, Some("A test person".to_string()));
    }

    #[test]
    fn test_get_from_retracted_excludes_label_and_comment_from_properties() {
        let mut conn = setup_test_db();

        store::assert_triples(
            &mut conn,
            &[
                Triple::new(
                    "foundation:Bob",
                    rdf::TYPE,
                    Object::Iri("foundation:Person".to_string()),
                ),
                Triple::new(
                    "foundation:Bob",
                    rdfs::LABEL,
                    Object::Literal {
                        value: "Bob".to_string(),
                        datatype: Some("xsd:string".to_string()),
                        language: None,
                    },
                ),
                Triple::new(
                    "foundation:Bob",
                    rdfs::COMMENT,
                    Object::Literal {
                        value: "A comment".to_string(),
                        datatype: Some("xsd:string".to_string()),
                        language: None,
                    },
                ),
                Triple::new("foundation:Bob", "foundation:score", Object::Integer(42)),
            ],
            "test",
        )
        .unwrap();

        Individual::retract(&mut conn, "foundation:Bob", "test").unwrap();

        let ind = Individual::get_from_retracted(&conn, "foundation:Bob")
            .unwrap()
            .unwrap();
        assert!(!ind.properties.iter().any(|(p, _)| p == rdfs::LABEL));
        assert!(!ind.properties.iter().any(|(p, _)| p == rdfs::COMMENT));
        assert!(ind.properties.iter().any(|(p, _)| p == "foundation:score"));
    }

    #[test]
    fn test_batch_load_triples_returns_empty_for_empty_input() {
        let conn = setup_test_db();
        let result = Individual::batch_load_triples(&conn, &[]).unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn test_batch_load_triples_returns_triples_for_known_iris() {
        let mut conn = setup_test_db();
        store::assert_triples(
            &mut conn,
            &[
                Triple::new("foundation:Alice", "foundation:score", Object::Integer(1)),
                Triple::new("foundation:Bob", "foundation:score", Object::Integer(2)),
            ],
            "test",
        )
        .unwrap();

        let iris = vec!["foundation:Alice".to_string(), "foundation:Bob".to_string()];
        let result = Individual::batch_load_triples(&conn, &iris).unwrap();

        assert!(
            result.contains_key("foundation:Alice"),
            "Alice should be in batch result"
        );
        assert!(
            result.contains_key("foundation:Bob"),
            "Bob should be in batch result"
        );
    }

    #[test]
    fn test_batch_load_triples_omits_unknown_iris() {
        let conn = setup_test_db();
        let iris = vec!["foundation:Ghost".to_string()];
        let result = Individual::batch_load_triples(&conn, &iris).unwrap();
        assert!(
            !result.contains_key("foundation:Ghost"),
            "Unknown IRI must not appear in result"
        );
    }

    #[test]
    fn test_batch_load_retracted_triples_empty_for_active_individuals() {
        let mut conn = setup_test_db();
        store::assert_triples(
            &mut conn,
            &[Triple::new(
                "foundation:Alice",
                "foundation:score",
                Object::Integer(1),
            )],
            "test",
        )
        .unwrap();

        let iris = vec!["foundation:Alice".to_string()];
        let result = Individual::batch_load_retracted_triples(&conn, &iris).unwrap();
        assert!(
            !result.contains_key("foundation:Alice"),
            "Active individual must not appear in retracted batch"
        );
    }

    #[test]
    fn test_batch_load_retracted_triples_returns_retracted_individuals() {
        let mut conn = setup_test_db();
        store::assert_triples(
            &mut conn,
            &[Triple::new(
                "foundation:Alice",
                rdf::TYPE,
                Object::Iri("foundation:Person".to_string()),
            )],
            "test",
        )
        .unwrap();
        Individual::retract(&mut conn, "foundation:Alice", "test").unwrap();

        let iris = vec!["foundation:Alice".to_string()];
        let result = Individual::batch_load_retracted_triples(&conn, &iris).unwrap();
        assert!(
            result.contains_key("foundation:Alice"),
            "Retracted individual should appear in retracted batch"
        );
    }

    #[test]
    fn test_retract_cascades_domain_children() {
        let mut conn = setup_test_db();

        store::assert_triples(
            &mut conn,
            &[
                Triple::new(
                    "foundation:Conv1",
                    rdf::TYPE,
                    Object::Iri("foundation:AIConversation".to_string()),
                ),
                Triple::new(
                    "foundation:Msg1",
                    rdf::TYPE,
                    Object::Iri("foundation:AIConversationMessage".to_string()),
                ),
                Triple::new(
                    "foundation:Msg1",
                    "foundation:partOfConversation",
                    Object::Iri("foundation:Conv1".to_string()),
                ),
                Triple::new(
                    "foundation:AIConversation",
                    "foundation:cascadeDeleteDomain",
                    Object::Iri("foundation:partOfConversation".to_string()),
                ),
            ],
            "test",
        )
        .unwrap();

        Individual::retract(&mut conn, "foundation:Conv1", "test").unwrap();

        let conv = Individual::get(&conn, "foundation:Conv1").unwrap();
        assert!(conv.is_none(), "Conversation must be retracted");

        let msg = Individual::get(&conn, "foundation:Msg1").unwrap();
        assert!(
            msg.is_none(),
            "Message must be cascade-retracted via cascadeDeleteDomain"
        );
    }

    #[test]
    fn test_retract_cascades_range_targets() {
        let mut conn = setup_test_db();

        store::assert_triples(
            &mut conn,
            &[
                Triple::new(
                    "foundation:Parent1",
                    rdf::TYPE,
                    Object::Iri("foundation:Container".to_string()),
                ),
                Triple::new(
                    "foundation:Child1",
                    rdf::TYPE,
                    Object::Iri("foundation:Item".to_string()),
                ),
                Triple::new(
                    "foundation:Parent1",
                    "foundation:hasChild",
                    Object::Iri("foundation:Child1".to_string()),
                ),
                Triple::new(
                    "foundation:Container",
                    "foundation:cascadeDeleteRange",
                    Object::Iri("foundation:hasChild".to_string()),
                ),
            ],
            "test",
        )
        .unwrap();

        Individual::retract(&mut conn, "foundation:Parent1", "test").unwrap();

        let parent = Individual::get(&conn, "foundation:Parent1").unwrap();
        assert!(parent.is_none(), "Parent must be retracted");

        let child = Individual::get(&conn, "foundation:Child1").unwrap();
        assert!(
            child.is_none(),
            "Child must be cascade-retracted via cascadeDeleteRange"
        );
    }

    #[test]
    fn test_compute_delete_impact_zero_for_isolated_entity() {
        let mut conn = setup_test_db();

        store::assert_triples(
            &mut conn,
            &[Triple::new(
                "foundation:Orphan",
                rdf::TYPE,
                Object::Iri("foundation:Thing".to_string()),
            )],
            "test",
        )
        .unwrap();

        let (items, backlinks) =
            Individual::compute_delete_impact(&conn, "foundation:Orphan").unwrap();
        assert_eq!(items.len(), 0, "No cascade rules → cascade count must be 0");
        assert_eq!(
            backlinks, 0,
            "No references to this entity → backlink count must be 0"
        );
    }

    #[test]
    fn test_compute_delete_impact_cascade_domain() {
        let mut conn = setup_test_db();

        store::assert_triples(
            &mut conn,
            &[
                Triple::new(
                    "foundation:Parent",
                    rdf::TYPE,
                    Object::Iri("foundation:Container".to_string()),
                ),
                Triple::new(
                    "foundation:Child1",
                    rdf::TYPE,
                    Object::Iri("foundation:Item".to_string()),
                ),
                Triple::new(
                    "foundation:Child2",
                    rdf::TYPE,
                    Object::Iri("foundation:Item".to_string()),
                ),
                Triple::new(
                    "foundation:Child1",
                    "foundation:partOf",
                    Object::Iri("foundation:Parent".to_string()),
                ),
                Triple::new(
                    "foundation:Child2",
                    "foundation:partOf",
                    Object::Iri("foundation:Parent".to_string()),
                ),
                Triple::new(
                    "foundation:Container",
                    "foundation:cascadeDeleteDomain",
                    Object::Iri("foundation:partOf".to_string()),
                ),
            ],
            "test",
        )
        .unwrap();

        let (items, _) = Individual::compute_delete_impact(&conn, "foundation:Parent").unwrap();
        assert_eq!(
            items.len(),
            2,
            "Two children via cascadeDeleteDomain → cascade count must be 2"
        );
    }

    #[test]
    fn test_compute_delete_impact_cascade_range() {
        let mut conn = setup_test_db();

        store::assert_triples(
            &mut conn,
            &[
                Triple::new(
                    "foundation:Parent",
                    rdf::TYPE,
                    Object::Iri("foundation:Container".to_string()),
                ),
                Triple::new(
                    "foundation:Child1",
                    rdf::TYPE,
                    Object::Iri("foundation:Item".to_string()),
                ),
                Triple::new(
                    "foundation:Child2",
                    rdf::TYPE,
                    Object::Iri("foundation:Item".to_string()),
                ),
                Triple::new(
                    "foundation:Parent",
                    "foundation:hasChild",
                    Object::Iri("foundation:Child1".to_string()),
                ),
                Triple::new(
                    "foundation:Parent",
                    "foundation:hasChild",
                    Object::Iri("foundation:Child2".to_string()),
                ),
                Triple::new(
                    "foundation:Container",
                    "foundation:cascadeDeleteRange",
                    Object::Iri("foundation:hasChild".to_string()),
                ),
            ],
            "test",
        )
        .unwrap();

        let (items, _) = Individual::compute_delete_impact(&conn, "foundation:Parent").unwrap();
        assert_eq!(
            items.len(),
            2,
            "Two targets via cascadeDeleteRange → cascade count must be 2"
        );
    }

    #[test]
    fn test_compute_delete_impact_backlinks_no_cascade() {
        let mut conn = setup_test_db();

        store::assert_triples(
            &mut conn,
            &[
                Triple::new(
                    "foundation:Target",
                    rdf::TYPE,
                    Object::Iri("foundation:TypeA".to_string()),
                ),
                Triple::new(
                    "foundation:Ref1",
                    "foundation:linksTo",
                    Object::Iri("foundation:Target".to_string()),
                ),
                Triple::new(
                    "foundation:Ref2",
                    "foundation:linksTo",
                    Object::Iri("foundation:Target".to_string()),
                ),
                Triple::new(
                    "foundation:Ref3",
                    "foundation:linksTo",
                    Object::Iri("foundation:Target".to_string()),
                ),
            ],
            "test",
        )
        .unwrap();

        let (items, backlinks) =
            Individual::compute_delete_impact(&conn, "foundation:Target").unwrap();
        assert_eq!(
            items.len(),
            0,
            "TypeA has no cascade rules → cascade count must be 0"
        );
        assert_eq!(
            backlinks, 3,
            "Three entities reference this target → backlink count must be 3"
        );
    }

    #[test]
    fn test_compute_delete_impact_transitive_cascade() {
        let mut conn = setup_test_db();

        store::assert_triples(
            &mut conn,
            &[
                Triple::new(
                    "foundation:Grandparent",
                    rdf::TYPE,
                    Object::Iri("foundation:Level0".to_string()),
                ),
                Triple::new(
                    "foundation:Parent",
                    rdf::TYPE,
                    Object::Iri("foundation:Level1".to_string()),
                ),
                Triple::new(
                    "foundation:Child",
                    rdf::TYPE,
                    Object::Iri("foundation:Level2".to_string()),
                ),
                Triple::new(
                    "foundation:Parent",
                    "foundation:partOf",
                    Object::Iri("foundation:Grandparent".to_string()),
                ),
                Triple::new(
                    "foundation:Child",
                    "foundation:partOf",
                    Object::Iri("foundation:Parent".to_string()),
                ),
                Triple::new(
                    "foundation:Level0",
                    "foundation:cascadeDeleteDomain",
                    Object::Iri("foundation:partOf".to_string()),
                ),
                Triple::new(
                    "foundation:Level1",
                    "foundation:cascadeDeleteDomain",
                    Object::Iri("foundation:partOf".to_string()),
                ),
            ],
            "test",
        )
        .unwrap();

        let (items, _) =
            Individual::compute_delete_impact(&conn, "foundation:Grandparent").unwrap();
        assert_eq!(
            items.len(),
            2,
            "Parent + Child via transitive cascade → cascade count must be 2"
        );
    }

    #[test]
    fn test_retract_without_cascade_rules_leaves_references_intact() {
        let mut conn = setup_test_db();

        store::assert_triples(
            &mut conn,
            &[
                Triple::new(
                    "foundation:EntityA",
                    rdf::TYPE,
                    Object::Iri("foundation:TypeA".to_string()),
                ),
                Triple::new(
                    "foundation:EntityB",
                    rdf::TYPE,
                    Object::Iri("foundation:TypeB".to_string()),
                ),
                Triple::new(
                    "foundation:EntityB",
                    "foundation:linksTo",
                    Object::Iri("foundation:EntityA".to_string()),
                ),
            ],
            "test",
        )
        .unwrap();

        Individual::retract(&mut conn, "foundation:EntityA", "test").unwrap();

        let entity_b = Individual::get(&conn, "foundation:EntityB").unwrap();
        assert!(
            entity_b.is_some(),
            "EntityB must survive when TypeA has no cascade rules"
        );
    }

    // ── Individual::get ──────────────────────────────────────────────────────

    #[test]
    fn test_get_existing_with_label_and_type() {
        let mut conn = setup_test_db();
        store::assert_triples(
            &mut conn,
            &[
                Triple::new(
                    "test:Alice",
                    rdf::TYPE,
                    Object::Iri("test:Person".to_string()),
                ),
                Triple::new(
                    "test:Alice",
                    "rdfs:label",
                    Object::Literal {
                        value: "Alice".to_string(),
                        datatype: Some("xsd:string".to_string()),
                        language: None,
                    },
                ),
            ],
            "test",
        )
        .unwrap();

        let ind = Individual::get(&conn, "test:Alice").unwrap();
        assert!(ind.is_some(), "existing individual must be returned");
        let ind = ind.unwrap();
        assert_eq!(ind.iri, "test:Alice");
        assert_eq!(ind.label, Some("Alice".to_string()));
        assert!(ind.types.iter().any(|t| t.iri == "test:Person"));
    }

    #[test]
    fn test_get_with_property_page_loads_bounded_values_and_preserves_snapshot() {
        let mut conn = setup_test_db();
        let mut triples = vec![
            Triple::new(
                "test:LargeEntity",
                rdf::TYPE,
                Object::Iri("test:Item".to_string()),
            ),
            Triple::new(
                "test:LargeEntity",
                rdfs::LABEL,
                Object::Literal {
                    value: "Large entity".to_string(),
                    datatype: Some("xsd:string".to_string()),
                    language: None,
                },
            ),
        ];
        for index in 0..7 {
            triples.push(Triple::new(
                "test:LargeEntity",
                "test:tag",
                Object::Literal {
                    value: format!("tag-{index}"),
                    datatype: Some("xsd:string".to_string()),
                    language: None,
                },
            ));
        }
        store::assert_triples(&mut conn, &triples, "test").unwrap();
        let snapshot_tx = query::current_snapshot_tx(&conn).unwrap();

        let first_page = Individual::get_with_property_page(
            &conn,
            "test:LargeEntity",
            snapshot_tx,
            rdfs::LABEL,
            rdfs::COMMENT,
            "test:icon",
            rdf::TYPE,
            5,
        )
        .unwrap()
        .unwrap();
        let first_tags: Vec<_> = first_page
            .properties
            .iter()
            .filter(|(predicate, _)| predicate == "test:tag")
            .collect();
        assert_eq!(first_tags.len(), 5);
        assert_eq!(first_page.forward_group_totals.get("test:tag"), Some(&7));

        let (cursor_tx, cursor_key) = first_page.forward_value_cutoffs["test:tag"].clone();
        let continuation = query::get_property_values_page(
            &conn,
            "test:LargeEntity",
            "test:tag",
            Some((cursor_tx, cursor_key)),
            5,
            snapshot_tx,
        )
        .unwrap();
        assert_eq!(continuation.len(), 2);
        assert_eq!(
            continuation
                .iter()
                .filter_map(|row| row.object_value.as_deref())
                .collect::<std::collections::HashSet<_>>()
                .len(),
            2
        );

        let tags = query::get_by_entity_predicate_as_of(
            &conn,
            "test:LargeEntity",
            "test:tag",
            snapshot_tx,
        )
        .unwrap();
        store::retract_triples(&mut conn, &tags.triples, "test").unwrap();
        let after_retraction_tx = query::current_snapshot_tx(&conn).unwrap();

        let historical = Individual::get_with_property_page(
            &conn,
            "test:LargeEntity",
            snapshot_tx,
            rdfs::LABEL,
            rdfs::COMMENT,
            "test:icon",
            rdf::TYPE,
            5,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            historical
                .properties
                .iter()
                .filter(|(predicate, _)| predicate == "test:tag")
                .count(),
            5,
            "later retraction must not alter an earlier snapshot"
        );

        let current = Individual::get_with_property_page(
            &conn,
            "test:LargeEntity",
            after_retraction_tx,
            rdfs::LABEL,
            rdfs::COMMENT,
            "test:icon",
            rdf::TYPE,
            5,
        )
        .unwrap()
        .unwrap();
        assert!(
            current
                .properties
                .iter()
                .all(|(predicate, _)| predicate != "test:tag"),
            "the current snapshot must exclude values retracted after the old snapshot"
        );
    }

    #[test]
    fn test_get_nonexistent_returns_none() {
        let conn = setup_test_db();
        let result = Individual::get(&conn, "test:Nonexistent").unwrap();
        assert!(result.is_none(), "non-existent IRI must return None");
    }

    #[test]
    fn exists_matches_get_for_current_direct_facts() {
        let mut conn = setup_test_db();
        let a = Triple::new("ex:partial", "ex:first", Object::Iri("ex:value".into()));
        let b = Triple::new("ex:partial", "ex:second", Object::Iri("ex:other".into()));
        let backlink = Triple::new("ex:source", "ex:link", Object::Iri("ex:target".into()));
        store::assert_triples(&mut conn, &[a.clone(), b.clone(), backlink], "test").unwrap();
        for iri in ["ex:missing", "ex:target", "ex:partial"] {
            assert_eq!(
                Individual::exists(&conn, iri).unwrap(),
                Individual::get(&conn, iri).unwrap().is_some()
            );
        }
        assert!(!Individual::exists(&conn, "ex:target").unwrap());
        assert!(Individual::exists(&conn, "ex:partial").unwrap());
        store::retract_triples(&mut conn, &[a], "test").unwrap();
        assert!(Individual::exists(&conn, "ex:partial").unwrap());
        store::retract_triples(&mut conn, &[b], "test").unwrap();
        assert!(!Individual::exists(&conn, "ex:partial").unwrap());
        assert_eq!(
            Individual::exists(&conn, "ex:partial").unwrap(),
            Individual::get(&conn, "ex:partial").unwrap().is_some()
        );
        conn.execute_batch("DROP VIEW triples_current").unwrap();
        assert!(Individual::exists(&conn, "ex:partial").is_err());
    }

    #[test]
    fn exists_respects_transaction_and_concurrent_wal_snapshot() {
        let initial = setup_test_db();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("exists.db");
        initial
            .execute("VACUUM INTO ?1", [path.to_str().unwrap()])
            .unwrap();
        let reader = Connection::open(&path).unwrap();
        reader.pragma_update(None, "journal_mode", "WAL").unwrap();
        let mut writer = Connection::open(&path).unwrap();
        reader.execute_batch("BEGIN").unwrap();
        assert!(!Individual::exists(&reader, "ex:new").unwrap());
        store::with_transaction(&mut writer, |conn| {
            store::assert_triples(
                conn,
                &[Triple::new(
                    "ex:new",
                    "ex:property",
                    Object::Iri("ex:value".into()),
                )],
                "test",
            )
            .map_err(|e| e.to_string())?;
            assert!(Individual::exists(conn, "ex:new").unwrap());
            Ok(())
        })
        .unwrap();
        assert!(!Individual::exists(&reader, "ex:new").unwrap());
        reader.execute_batch("COMMIT").unwrap();
        assert!(Individual::exists(&reader, "ex:new").unwrap());
        assert!(Individual::get(&reader, "ex:new").unwrap().is_some());
    }

    #[test]
    fn first_property_value_matches_snapshot_order_and_types() {
        let mut conn = setup_test_db();
        let values = [
            ("ex:iri", Object::Iri("ex:ref".into())),
            ("ex:blank", Object::Blank("_:node".into())),
            (
                "ex:literal",
                Object::Literal {
                    value: "olá".into(),
                    datatype: None,
                    language: Some("pt".into()),
                },
            ),
            ("ex:integer", Object::Integer(42)),
            ("ex:number", Object::Number(2.5)),
            ("ex:boolean", Object::Boolean(true)),
            (
                "ex:datetime",
                Object::DateTime("2026-01-02T03:04:05Z".into()),
            ),
        ];
        for (predicate, object) in values {
            store::assert_triples(
                &mut conn,
                &[Triple::new("ex:subject", predicate, object)],
                "test",
            )
            .unwrap();
        }
        let a = Triple::new("ex:subject", "ex:multiple", Object::Iri("ex:a".into()));
        let z = Triple::new("ex:subject", "ex:multiple", Object::Iri("ex:z".into()));
        store::assert_triples(&mut conn, &[z.clone(), a.clone()], "test").unwrap();
        store::assert_triples(
            &mut conn,
            &[
                Triple::new("ex:subject", "ex:tie", Object::Iri("ex:same".into())),
                Triple::new(
                    "ex:subject",
                    "ex:tie",
                    Object::Literal {
                        value: "ex:same".into(),
                        datatype: None,
                        language: None,
                    },
                ),
            ],
            "test",
        )
        .unwrap();
        let old = query::current_snapshot_tx(&conn).unwrap();
        for predicate in [
            "ex:iri",
            "ex:blank",
            "ex:literal",
            "ex:integer",
            "ex:number",
            "ex:boolean",
            "ex:datetime",
            "ex:multiple",
            "ex:tie",
            "ex:missing",
        ] {
            let expected =
                query::get_by_entity_predicate_as_of(&conn, "ex:subject", predicate, old)
                    .unwrap()
                    .triples
                    .into_iter()
                    .next()
                    .map(|t| format!("{:?}", t.object));
            let actual =
                Individual::first_property_value_as_of(&conn, "ex:subject", predicate, old)
                    .unwrap()
                    .map(|o| format!("{o:?}"));
            assert_eq!(actual, expected, "{predicate}");
        }
        assert!(
            matches!(Individual::first_property_value_as_of(&conn, "ex:subject", "ex:multiple", old).unwrap(), Some(Object::Iri(v)) if v == "ex:a")
        );
        store::retract_triples(&mut conn, &[a, z], "test").unwrap();
        let now = query::current_snapshot_tx(&conn).unwrap();
        assert!(
            Individual::first_property_value_as_of(&conn, "ex:subject", "ex:multiple", now)
                .unwrap()
                .is_none()
        );
        assert!(
            Individual::first_property_value_as_of(&conn, "ex:subject", "ex:multiple", old)
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn first_property_value_respects_transaction_and_wal_snapshot() {
        let initial = setup_test_db();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("first-value.db");
        initial
            .execute("VACUUM INTO ?1", [path.to_str().unwrap()])
            .unwrap();
        let reader = Connection::open(&path).unwrap();
        reader.pragma_update(None, "journal_mode", "WAL").unwrap();
        let mut writer = Connection::open(&path).unwrap();
        reader.execute_batch("BEGIN").unwrap();
        let old = query::current_snapshot_tx(&reader).unwrap();
        store::with_transaction(&mut writer, |conn| {
            store::assert_triples(
                conn,
                &[Triple::new("ex:new", "ex:property", Object::Integer(7))],
                "test",
            )
            .map_err(|e| e.to_string())?;
            let tx = query::current_snapshot_tx(conn).unwrap();
            assert!(matches!(
                Individual::first_property_value_as_of(conn, "ex:new", "ex:property", tx).unwrap(),
                Some(Object::Integer(7))
            ));
            Ok(())
        })
        .unwrap();
        assert!(
            Individual::first_property_value_as_of(&reader, "ex:new", "ex:property", old)
                .unwrap()
                .is_none()
        );
        reader.execute_batch("COMMIT").unwrap();
        let now = query::current_snapshot_tx(&reader).unwrap();
        assert!(matches!(
            Individual::first_property_value_as_of(&reader, "ex:new", "ex:property", now).unwrap(),
            Some(Object::Integer(7))
        ));
    }

    #[test]
    #[ignore = "synthetic backlink performance measurement"]
    fn exists_avoids_loading_many_backlinks() {
        let mut conn = setup_test_db();
        conn.execute_batch(
            "CREATE INDEX idx_cur_spo ON triples(subject, predicate)
                 WHERE is_current = 1 AND retracted = 0;
             CREATE INDEX idx_cur_pos ON triples(predicate, object, object_value)
                 WHERE is_current = 1 AND retracted = 0;",
        )
        .unwrap();
        let mut facts = vec![Triple::new(
            "ex:target",
            "ex:label",
            Object::Iri("ex:value".into()),
        )];
        facts.extend((0..10_000).map(|i| {
            Triple::new(
                format!("ex:source-{i}"),
                "ex:link",
                Object::Iri("ex:target".into()),
            )
        }));
        store::assert_triples(&mut conn, &facts, "test").unwrap();
        let start = std::time::Instant::now();
        let prior = Individual::get(&conn, "ex:target").unwrap().is_some();
        let prior_time = start.elapsed();
        let start = std::time::Instant::now();
        let current = Individual::exists(&conn, "ex:target").unwrap();
        let current_time = start.elapsed();
        let snapshot = query::current_snapshot_tx(&conn).unwrap();
        let start = std::time::Instant::now();
        let value =
            Individual::first_property_value_as_of(&conn, "ex:target", "ex:label", snapshot)
                .unwrap();
        let value_time = start.elapsed();
        assert!(matches!(value, Some(Object::Iri(v)) if v == "ex:value"));
        let lookup_plan = conn.prepare("EXPLAIN QUERY PLAN SELECT t.subject, t.predicate, t.object, t.object_value, t.object_datatype, t.object_language, t.object_type, t.object_number, t.object_integer, t.object_boolean, t.tx, t.origin_id, t.retracted, t.created_at FROM triples t WHERE t.subject = ?1 AND t.predicate = ?2 AND t.tx = (SELECT MAX(tx) FROM triples WHERE subject = ?1 AND predicate = ?2 AND tx <= ?3) AND t.retracted = 0 ORDER BY t.tx DESC, COALESCE(t.object, t.object_value) ASC LIMIT 1").unwrap()
            .query_map(rusqlite::params!["ex:target", "ex:label", snapshot], |row| row.get::<_, String>(3)).unwrap().collect::<std::result::Result<Vec<_>, _>>().unwrap();
        assert!(
            lookup_plan.iter().any(|line| line.contains("INDEX")),
            "{lookup_plan:?}"
        );
        let plan: String = conn
            .query_row(
                "EXPLAIN QUERY PLAN SELECT 1 FROM triples_current WHERE subject = ?1 LIMIT 1",
                ["ex:target"],
                |row| row.get(3),
            )
            .unwrap();
        assert!(
            plan.contains("idx_cur_spo") || plan.contains("idx_spr"),
            "{plan}"
        );
        assert!(prior && current);
        eprintln!("get={prior_time:?} exists={current_time:?} first_value={value_time:?} plan={lookup_plan:?}");
    }

    #[test]
    fn test_get_retracted_returns_none() {
        let mut conn = setup_test_db();
        store::assert_triples(
            &mut conn,
            &[Triple::new(
                "test:Bob",
                rdf::TYPE,
                Object::Iri("test:Person".to_string()),
            )],
            "test",
        )
        .unwrap();
        Individual::retract(&mut conn, "test:Bob", "test").unwrap();

        let result = Individual::get(&conn, "test:Bob").unwrap();
        assert!(
            result.is_none(),
            "retracted individual must return None from get"
        );
    }

    #[test]
    fn test_get_multi_value_property() {
        let mut conn = setup_test_db();
        store::assert_triples(
            &mut conn,
            &[
                Triple::new(
                    "test:Doc",
                    rdf::TYPE,
                    Object::Iri("test:Document".to_string()),
                ),
                Triple::new(
                    "test:Doc",
                    "test:tag",
                    Object::Literal {
                        value: "alpha".to_string(),
                        datatype: Some("xsd:string".to_string()),
                        language: None,
                    },
                ),
                Triple::new(
                    "test:Doc",
                    "test:tag",
                    Object::Literal {
                        value: "beta".to_string(),
                        datatype: Some("xsd:string".to_string()),
                        language: None,
                    },
                ),
            ],
            "test",
        )
        .unwrap();

        let ind = Individual::get(&conn, "test:Doc").unwrap().unwrap();
        let tag_count = ind
            .properties
            .iter()
            .filter(|(pred, _)| pred == "test:tag")
            .count();
        assert_eq!(tag_count, 2, "both tag values must be loaded");
    }

    #[test]
    fn test_get_includes_backlinks() {
        let mut conn = setup_test_db();
        store::assert_triples(
            &mut conn,
            &[
                Triple::new(
                    "test:Project",
                    rdf::TYPE,
                    Object::Iri("test:Project".to_string()),
                ),
                Triple::new("test:Task", rdf::TYPE, Object::Iri("test:Task".to_string())),
                Triple::new(
                    "test:Task",
                    "test:partOf",
                    Object::Iri("test:Project".to_string()),
                ),
            ],
            "test",
        )
        .unwrap();

        let ind = Individual::get(&conn, "test:Project").unwrap().unwrap();
        assert!(
            ind.backlinks.iter().any(|b| b.subject == "test:Task"),
            "backlinks must include test:Task which references test:Project"
        );
    }

    // ── Individual::restore ───────────────────────────────────────────────────

    #[test]
    fn test_restore_retracted_individual_comes_back() {
        let mut conn = setup_test_db();
        store::assert_triples(
            &mut conn,
            &[
                Triple::new(
                    "test:Ghost",
                    rdf::TYPE,
                    Object::Iri("test:Ghost".to_string()),
                ),
                Triple::new(
                    "test:Ghost",
                    "rdfs:label",
                    Object::Literal {
                        value: "Ghost".to_string(),
                        datatype: Some("xsd:string".to_string()),
                        language: None,
                    },
                ),
            ],
            "test",
        )
        .unwrap();
        Individual::retract(&mut conn, "test:Ghost", "test").unwrap();
        assert!(
            Individual::get(&conn, "test:Ghost").unwrap().is_none(),
            "pre-condition: must be retracted"
        );

        Individual::restore(&mut conn, "test:Ghost", "test").unwrap();

        let restored = Individual::get(&conn, "test:Ghost").unwrap();
        assert!(
            restored.is_some(),
            "after restore the individual must be visible again"
        );
        let restored = restored.unwrap();
        assert_eq!(restored.label, Some("Ghost".to_string()));
    }

    // ── Individual::search ────────────────────────────────────────────────────

    #[test]
    fn test_search_returns_domain_individuals() {
        let mut conn = setup_test_db();
        store::assert_triples(
            &mut conn,
            &[
                Triple::new(
                    "test:Alice",
                    rdf::TYPE,
                    Object::Iri("test:Person".to_string()),
                ),
                Triple::new(
                    "test:Bob",
                    rdf::TYPE,
                    Object::Iri("test:Person".to_string()),
                ),
            ],
            "test",
        )
        .unwrap();

        let results = Individual::search(&conn).unwrap();
        assert!(results.contains(&"test:Alice".to_string()));
        assert!(results.contains(&"test:Bob".to_string()));
    }

    #[test]
    fn test_search_empty_when_no_individuals() {
        let conn = setup_test_db();
        let results = Individual::search(&conn).unwrap();
        assert!(results.is_empty());
    }

    #[test]
    fn test_search_excludes_owl_typed_entities() {
        let mut conn = setup_test_db();
        store::assert_triples(
            &mut conn,
            &[
                Triple::new(
                    "test:MyClass",
                    rdf::TYPE,
                    Object::Iri("owl:Class".to_string()),
                ),
                Triple::new(
                    "test:MyProp",
                    rdf::TYPE,
                    Object::Iri("owl:ObjectProperty".to_string()),
                ),
                Triple::new(
                    "test:RealIndividual",
                    rdf::TYPE,
                    Object::Iri("test:SomeDomainClass".to_string()),
                ),
            ],
            "test",
        )
        .unwrap();

        let results = Individual::search(&conn).unwrap();
        assert!(
            !results.contains(&"test:MyClass".to_string()),
            "owl:Class-typed entity must be excluded"
        );
        assert!(
            !results.contains(&"test:MyProp".to_string()),
            "owl:ObjectProperty-typed entity must be excluded"
        );
        assert!(results.contains(&"test:RealIndividual".to_string()));
    }

    #[test]
    fn test_search_excludes_retracted_individuals() {
        let mut conn = setup_test_db();
        store::assert_triples(
            &mut conn,
            &[
                Triple::new(
                    "test:Active",
                    rdf::TYPE,
                    Object::Iri("test:Item".to_string()),
                ),
                Triple::new(
                    "test:Deleted",
                    rdf::TYPE,
                    Object::Iri("test:Item".to_string()),
                ),
            ],
            "test",
        )
        .unwrap();
        Individual::retract(&mut conn, "test:Deleted", "test").unwrap();

        let results = Individual::search(&conn).unwrap();
        assert!(results.contains(&"test:Active".to_string()));
        assert!(
            !results.contains(&"test:Deleted".to_string()),
            "retracted individual must not appear in search"
        );
    }
}
