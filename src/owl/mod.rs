pub mod aggregation;
pub mod temporal_aggregation;
pub mod cardinality;
mod class;
pub mod defaults;
pub mod expr;
pub(crate) mod initial_values;
pub mod formula;
mod graph_config;
mod icons;
mod individual;
pub mod maintenance;
pub mod materialization;
mod observation_integrity;
mod property;
pub mod query_property;
pub mod search;
mod thing;
pub(crate) mod validation_cache;
pub mod vocabulary;

pub use graph_config::{get_graph_node_type_config, load_graph_node_groups, GraphNodeTypeConfig};

pub use icons::{
    icon_iri_to_display, icon_literal_to_display, icon_name_to_iri, icon_store_value,
    seed_icon_library, validate_icon,
};

pub use crate::eavto::current_relationships::{
    current_relationship_projections_ready, disable_current_relationship_projections,
    start_current_relationship_projection_worker, OrderedRelationshipRule,
};
pub use crate::eavto::get_stats;
pub use crate::eavto::initialize_db;
pub use crate::eavto::query::get_predicates_for_subjects;
pub use crate::eavto::query::FilteredReferenceResult;
pub use crate::eavto::query::LiteralCandidates;
pub use crate::eavto::query::LiteralSubjectPage;
pub use crate::eavto::query::ReferencePairCandidates;
pub use crate::eavto::query::TypeBatchResult;
pub use crate::eavto::query::{
    ActionObservationAggregate, ActionObservationBatch, ObservationAction,
};
pub use crate::eavto::query::{BoundedPropertyValue, BoundedPropertyValues};
pub use crate::eavto::query::{DateTimePage, DateTimePageItem, DateTimePageStats};
pub use crate::eavto::query::{FactSubjectPage, HistoricalLexicalMatches};
pub use crate::eavto::query::{FilteredDateTimePage, FilteredDateTimePageItem};
pub use crate::eavto::query::{IntegerRelationPage, IntegerRelationPageItem};
pub use crate::eavto::query::{ObservationAggregate, ObservationAggregateQuery};
pub use crate::eavto::query::{
    PredicateReplayChange, PredicateReplayCoverage, PredicateReplayCursor, PredicateReplayPage,
    PredicateReplayTransaction,
};
pub use crate::eavto::query::{RecentRelatedSubject, RecordListCursor, RecordListKeysetPage};
pub use crate::eavto::query::{SingleReferenceCandidate, SingleReferenceCandidates};
pub use crate::eavto::Connection;
pub use crate::eavto::DbExecutor;
pub use crate::eavto::Object;
pub use crate::eavto::Triple;
pub use observation_integrity::{
    observation_integrity_all_required_as_of, observation_integrity_all_required_without_key_as_of,
    observation_integrity_as_of, observation_integrity_without_key_as_of, IntegrityProperty,
    IntegrityTarget, ObservationIntegrityNoKeyQuery, ObservationIntegrityQuery,
};

pub fn current_snapshot_tx(conn: &Connection) -> std::result::Result<i64, String> {
    crate::eavto::query::current_snapshot_tx(conn)
        .map_err(|e| OwlError::DatabaseError(e.to_string()).to_string())
}

pub fn historical_literal_subjects(
    conn: &Connection,
    predicate: &str,
    value: &str,
    datatype: &str,
) -> Result<Vec<String>> {
    crate::eavto::query::historical_literal_subjects(conn, predicate, value, datatype)
        .map_err(Into::into)
}

pub fn literal_candidates_as_of(
    conn: &Connection,
    predicate: &str,
    datatype: &str,
    values: &[String],
    snapshot_tx: i64,
) -> Result<Vec<LiteralCandidates>> {
    crate::eavto::query::literal_candidates_as_of(conn, predicate, datatype, values, snapshot_tx)
        .map_err(Into::into)
}

pub fn literal_subjects_page_as_of(
    conn: &Connection,
    predicate: &str,
    datatype: &str,
    value: &str,
    snapshot_tx: i64,
    cursor: Option<&str>,
    limit: usize,
) -> Result<LiteralSubjectPage> {
    crate::eavto::query::literal_subjects_page_as_of(
        conn,
        predicate,
        datatype,
        value,
        snapshot_tx,
        cursor,
        limit,
    )
    .map_err(Into::into)
}

pub fn reference_pair_candidates_as_of(
    conn: &Connection,
    first_predicate: &str,
    second_predicate: &str,
    class: &str,
    pairs: &[(String, String)],
    snapshot_tx: i64,
) -> Result<Vec<ReferencePairCandidates>> {
    if conn.is_autocommit()
        || snapshot_tx < 0
        || snapshot_tx > crate::eavto::query::current_snapshot_tx(conn)?
    {
        return Err(OwlError::ValidationError(
            "reference pair lookup requires a valid snapshot transaction".into(),
        ));
    }
    if !observation_integrity::has_type(conn, class, vocabulary::owl::CLASS, snapshot_tx)?
        && !observation_integrity::has_type(conn, class, vocabulary::rdfs::CLASS, snapshot_tx)?
    {
        return Err(OwlError::ValidationError(
            "reference pair class schema missing".into(),
        ));
    }
    let classes = observation_integrity::subclasses(conn, class, snapshot_tx)?;
    crate::eavto::query::reference_pair_candidates_as_of(
        conn,
        first_predicate,
        second_predicate,
        class,
        &classes,
        pairs,
        snapshot_tx,
    )
    .map_err(Into::into)
}

pub fn bounded_property_values_as_of(
    conn: &Connection,
    subjects: &[String],
    predicates: &[String],
    snapshot_tx: i64,
) -> Result<Vec<BoundedPropertyValues>> {
    crate::eavto::query::bounded_property_values_as_of(conn, subjects, predicates, snapshot_tx)
        .map_err(Into::into)
}

pub fn aggregate_action_observations_as_of(
    conn: &Connection,
    q: &ActionObservationBatch<'_>,
) -> Result<Vec<std::result::Result<ActionObservationAggregate, String>>> {
    crate::eavto::query::aggregate_action_observations_as_of(conn, q).map_err(Into::into)
}

pub fn match_instances_batch_as_of(
    conn: &Connection,
    class: &str,
    subjects: &[String],
    snapshot_tx: i64,
) -> Result<Vec<TypeBatchResult>> {
    if conn.is_autocommit()
        || snapshot_tx < 0
        || snapshot_tx > crate::eavto::query::current_snapshot_tx(conn)?
    {
        return Err(OwlError::ValidationError(
            "batch type lookup requires a valid snapshot transaction".into(),
        ));
    }
    if !observation_integrity::has_type(conn, class, vocabulary::owl::CLASS, snapshot_tx)?
        && !observation_integrity::has_type(conn, class, vocabulary::rdfs::CLASS, snapshot_tx)?
    {
        return Err(OwlError::ValidationError(
            "batch type class schema missing".into(),
        ));
    }
    let classes = observation_integrity::subclasses(conn, class, snapshot_tx)?;
    crate::eavto::query::match_types_batch_as_of(
        conn,
        vocabulary::rdf::TYPE,
        &classes,
        subjects,
        snapshot_tx,
    )
    .map_err(Into::into)
}

pub struct FilteredReferenceBatch<'a> {
    pub targets: &'a [String],
    pub item_class: &'a str,
    pub target_predicate: &'a str,
    pub candidate_predicate: &'a str,
    pub filter_predicate: &'a str,
    pub filter_value: &'a str,
    pub excluded_value: &'a str,
    pub snapshot_tx: i64,
}

pub fn filtered_reference_candidates_as_of(
    conn: &Connection,
    q: &FilteredReferenceBatch<'_>,
) -> Result<Vec<FilteredReferenceResult>> {
    use vocabulary::{owl, rdf, rdfs};
    if conn.is_autocommit()
        || q.snapshot_tx < 0
        || q.snapshot_tx > crate::eavto::query::current_snapshot_tx(conn)?
    {
        return Err(OwlError::ValidationError(
            "filtered references require a valid snapshot transaction".into(),
        ));
    }
    if !observation_integrity::has_type(conn, q.item_class, owl::CLASS, q.snapshot_tx)?
        && !observation_integrity::has_type(conn, q.item_class, rdfs::CLASS, q.snapshot_tx)?
    {
        return Err(OwlError::ValidationError(
            "item class schema missing".into(),
        ));
    }
    for p in [q.target_predicate, q.candidate_predicate] {
        if !observation_integrity::has_type(conn, p, owl::OBJECT_PROPERTY, q.snapshot_tx)? {
            return Err(OwlError::ValidationError(
                "reference property schema missing".into(),
            ));
        }
    }
    if !observation_integrity::has_type(
        conn,
        q.filter_predicate,
        owl::DATATYPE_PROPERTY,
        q.snapshot_tx,
    )? {
        return Err(OwlError::ValidationError(
            "filter property schema missing".into(),
        ));
    }
    let ranges = crate::eavto::query::get_property_values_page(
        conn,
        q.filter_predicate,
        rdfs::RANGE,
        None,
        2,
        q.snapshot_tx,
    )?;
    if ranges.len() != 1
        || ranges[0].object_type != "iri"
        || ranges[0].object.as_deref() != Some("xsd:string")
    {
        return Err(OwlError::ValidationError(
            "filter property range invalid".into(),
        ));
    }
    let classes = observation_integrity::subclasses(conn, q.item_class, q.snapshot_tx)?;
    crate::eavto::query::filtered_reference_candidates_as_of(
        conn,
        &crate::eavto::query::FilteredReferenceQuery {
            targets: q.targets,
            target_predicate: q.target_predicate,
            candidate_predicate: q.candidate_predicate,
            filter_predicate: q.filter_predicate,
            filter_value: q.filter_value,
            excluded_value: q.excluded_value,
            type_predicate: rdf::TYPE,
            accepted_item_types: &classes,
            snapshot_tx: q.snapshot_tx,
        },
    )
    .map_err(Into::into)
}

pub fn aggregate_observations_as_of(
    conn: &Connection,
    query: &ObservationAggregateQuery<'_>,
) -> Result<ObservationAggregate> {
    crate::eavto::query::aggregate_observations_as_of(conn, query).map_err(Into::into)
}

pub fn aggregate_observations_batch_isolated_as_of(
    conn: &Connection,
    queries: &[ObservationAggregateQuery<'_>],
) -> Result<Vec<std::result::Result<ObservationAggregate, String>>> {
    crate::eavto::query::aggregate_observations_batch_isolated_as_of(conn, queries)
        .map_err(Into::into)
}

pub fn has_invalid_observation_keys_as_of(
    conn: &Connection,
    target_predicate: &str,
    target_iri: &str,
    key_predicate: &str,
    snapshot_tx: i64,
) -> Result<bool> {
    crate::eavto::query::has_invalid_observation_keys_as_of(
        conn,
        target_predicate,
        target_iri,
        key_predicate,
        snapshot_tx,
    )
    .map_err(Into::into)
}

pub fn replay_predicate_changes(
    conn: &Connection,
    predicates: &[String],
    since_tx: i64,
    snapshot_tx: Option<i64>,
    cursor: Option<&PredicateReplayCursor>,
    limit: usize,
) -> Result<PredicateReplayPage> {
    crate::eavto::query::replay_predicate_changes(
        conn,
        predicates,
        since_tx,
        snapshot_tx,
        cursor,
        limit,
    )
    .map_err(Into::into)
}

/// Replay exact EAVTO value-set deltas by complete transaction. The caller
/// supplies the ontology predicates; this API has no domain vocabulary.
pub fn replay_predicate_value_deltas(
    conn: &Connection,
    predicates: &[String],
    since_tx: i64,
    snapshot_tx: Option<i64>,
    max_transactions: usize,
    max_groups_per_transaction: usize,
) -> Result<crate::eavto::query::PredicateValueDeltaPage> {
    crate::eavto::query::replay_predicate_value_deltas(
        conn,
        predicates,
        since_tx,
        snapshot_tx,
        max_transactions,
        max_groups_per_transaction,
    )
    .map_err(Into::into)
}

/// Read one subject/predicate value set at a historical transaction snapshot.
/// This is a generic ontology query; callers do not need access to EAVTO query internals.
pub fn entity_predicate_values_as_of(
    conn: &Connection,
    entity: &str,
    predicate: &str,
    snapshot_tx: i64,
) -> Result<Vec<Triple>> {
    crate::eavto::query::get_by_entity_predicate_as_of(conn, entity, predicate, snapshot_tx)
        .map(|result| result.triples)
        .map_err(Into::into)
}

pub fn with_read_snapshot<T>(
    conn: &Connection,
    operation: impl FnOnce(&Connection, i64) -> std::result::Result<T, String>,
) -> std::result::Result<T, String> {
    crate::eavto::snapshot::with_read_snapshot(conn, operation)
}

pub fn recent_related_subjects_as_of(
    conn: &Connection,
    relation_predicate: &str,
    object: &str,
    timestamp_predicate: &str,
    snapshot_tx: i64,
) -> std::result::Result<Vec<RecentRelatedSubject>, String> {
    crate::eavto::query::recent_related_subjects_as_of(
        conn,
        relation_predicate,
        object,
        timestamp_predicate,
        snapshot_tx,
    )
    .map_err(|e| OwlError::DatabaseError(e.to_string()).to_string())
}

pub fn list_records_keyset_page(
    conn: &Connection,
    query: RecordListQuery<'_>,
    cursor: Option<&RecordListCursor>,
) -> Result<RecordListKeysetPage> {
    crate::eavto::query::list_records_keyset_page(conn, query, cursor).map_err(Into::into)
}

pub use crate::eavto::query::BoundedFactSubjects;
pub fn bounded_class_or_predicate_subjects_as_of(
    conn: &Connection,
    type_predicate: &str,
    class_iri: &str,
    predicates: &[String],
    snapshot_tx: i64,
    limit: usize,
) -> Result<BoundedFactSubjects> {
    crate::eavto::query::bounded_class_or_predicate_subjects_as_of(
        conn,
        type_predicate,
        class_iri,
        predicates,
        snapshot_tx,
        limit,
    )
    .map_err(Into::into)
}

pub fn class_or_predicate_subjects_page_as_of(
    conn: &Connection,
    type_predicate: &str,
    class_iri: &str,
    predicates: &[String],
    after_subject: Option<&str>,
    limit: usize,
    snapshot_tx: i64,
) -> Result<FactSubjectPage> {
    crate::eavto::query::class_or_predicate_subjects_page_as_of(
        conn,
        type_predicate,
        class_iri,
        predicates,
        after_subject,
        limit,
        snapshot_tx,
    )
    .map_err(Into::into)
}

pub fn any_historical_lexical_value_as_of(
    conn: &Connection,
    predicates: &[String],
    value: &str,
    snapshot_tx: i64,
) -> Result<bool> {
    crate::eavto::query::any_historical_lexical_value_as_of(conn, predicates, value, snapshot_tx)
        .map_err(Into::into)
}

pub fn historical_lexical_matches_as_of(
    conn: &Connection,
    predicates: &[String],
    value: &str,
    snapshot_tx: i64,
) -> Result<HistoricalLexicalMatches> {
    crate::eavto::query::historical_lexical_matches_as_of(conn, predicates, value, snapshot_tx)
        .map_err(Into::into)
}

pub fn single_reference_candidates_as_of(
    conn: &Connection,
    predicate: &str,
    target: &str,
    limit: usize,
    snapshot: i64,
) -> Result<SingleReferenceCandidates> {
    crate::eavto::query::single_reference_candidates_as_of(conn, predicate, target, limit, snapshot)
        .map_err(Into::into)
}

/// Requires the caller to hold the serialized write transaction through creation.
pub fn subject_has_any_historical_use(conn: &Connection, iri: &str) -> Result<bool> {
    crate::eavto::query::subject_has_any_historical_use(conn, iri).map_err(Into::into)
}

pub fn single_reference_candidates_page_as_of(
    conn: &Connection,
    predicate: &str,
    target: &str,
    after_subject: Option<&str>,
    limit: usize,
    snapshot: i64,
) -> Result<SingleReferenceCandidates> {
    crate::eavto::query::single_reference_candidates_page_as_of(
        conn,
        predicate,
        target,
        after_subject,
        limit,
        snapshot,
    )
    .map_err(Into::into)
}

pub fn current_iri_reference_subjects_page(
    conn: &Connection,
    predicate: &str,
    target: &str,
    after_subject: Option<&str>,
    limit: usize,
) -> Result<(Vec<String>, bool)> {
    crate::eavto::query::current_iri_reference_subjects_page(
        conn,
        predicate,
        target,
        after_subject,
        limit,
    )
    .map_err(Into::into)
}

pub fn any_class_or_predicate_fact_as_of(
    conn: &Connection,
    type_predicate: &str,
    class_iri: &str,
    predicates: &[String],
    snapshot_tx: i64,
) -> Result<bool> {
    crate::eavto::query::any_class_or_predicate_fact_as_of(
        conn,
        type_predicate,
        class_iri,
        predicates,
        snapshot_tx,
    )
    .map_err(Into::into)
}

pub fn entity_last_tx(
    conn: &Connection,
    subject: &str,
) -> std::result::Result<Option<i64>, String> {
    crate::eavto::query::entity_last_tx(conn, subject).map_err(map_entity_revision_database_error)
}

fn map_entity_revision_database_error(error: Box<dyn std::error::Error>) -> String {
    OwlError::DatabaseError(error.to_string()).to_string()
}

/// Stable keyset page over a generic relation and date-time ordering property.
/// Domain predicates and status values are supplied by Core-Ontology callers.
#[allow(clippy::too_many_arguments)]
pub fn page_relation_by_datetime_as_of(
    conn: &Connection,
    membership_predicate: &str,
    membership_object: &str,
    snapshot_tx: i64,
    datetime_predicate: &str,
    range_start: Option<&str>,
    range_end: Option<&str>,
    ascending: bool,
    after: Option<(f64, &str)>,
    limit: i64,
    status_predicate: &str,
    end_predicate: &str,
    completed_status: &str,
    failed_status: &str,
) -> std::result::Result<DateTimePage, String> {
    crate::eavto::query::page_relation_by_datetime_as_of(
        conn,
        membership_predicate,
        membership_object,
        snapshot_tx,
        datetime_predicate,
        range_start,
        range_end,
        ascending,
        after,
        limit,
        status_predicate,
        end_predicate,
        completed_status,
        failed_status,
    )
    .map_err(|e| OwlError::DatabaseError(e.to_string()).to_string())
}

/// Stable, lightweight page for a relation keyed by UTC-canonical dateTime
/// values and filtered by latest literal values as of the snapshot. Unlike the
/// KPI-oriented date page, it does not aggregate the full matching set.
#[allow(clippy::too_many_arguments)]
pub fn page_relation_by_utc_datetime_filtered_as_of(
    conn: &Connection,
    membership_predicate: &str,
    membership_object: &str,
    snapshot_tx: i64,
    datetime_predicate: &str,
    literal_filters: &[(&str, &str)],
    ascending: bool,
    after: Option<(&str, &str)>,
    limit: usize,
) -> std::result::Result<FilteredDateTimePage, String> {
    crate::eavto::query::page_relation_by_utc_datetime_filtered_as_of(
        conn,
        membership_predicate,
        membership_object,
        snapshot_tx,
        datetime_predicate,
        literal_filters,
        ascending,
        after,
        limit,
    )
    .map_err(|e| OwlError::DatabaseError(e.to_string()).to_string())
}

/// Keyset page over current relation members ordered by a generic integer property.
/// Results are newest-first, with subject IRI as a stable tie-breaker.
#[allow(clippy::too_many_arguments)]
pub fn page_relation_by_integer_as_of(
    conn: &Connection,
    membership_predicate: &str,
    membership_object: &str,
    filter_predicate: &str,
    filter_object: &str,
    integer_predicate: &str,
    snapshot_tx: i64,
    after: Option<(i64, &str)>,
    limit: usize,
) -> std::result::Result<IntegerRelationPage, String> {
    crate::eavto::query::page_relation_by_integer_as_of(
        conn,
        membership_predicate,
        membership_object,
        filter_predicate,
        filter_object,
        integer_predicate,
        snapshot_tx,
        after,
        limit,
    )
    .map_err(|e| OwlError::DatabaseError(e.to_string()).to_string())
}

/// Stable keyset page over objects referenced by an owner through a relation.
#[allow(clippy::too_many_arguments)]
pub fn page_related_objects_by_datetime_as_of(
    conn: &Connection,
    owner_subject: &str,
    relation_predicate: &str,
    snapshot_tx: i64,
    datetime_predicate: &str,
    range_start: Option<&str>,
    range_end: Option<&str>,
    ascending: bool,
    after: Option<(f64, &str)>,
    limit: i64,
    status_predicate: &str,
    end_predicate: &str,
    completed_status: &str,
    failed_status: &str,
) -> std::result::Result<DateTimePage, String> {
    crate::eavto::query::page_related_objects_by_datetime_as_of(
        conn,
        owner_subject,
        relation_predicate,
        snapshot_tx,
        datetime_predicate,
        range_start,
        range_end,
        ascending,
        after,
        limit,
        status_predicate,
        end_predicate,
        completed_status,
        failed_status,
    )
    .map_err(|e| OwlError::DatabaseError(e.to_string()).to_string())
}
pub use class::{Class, ClassType};
pub use individual::{BulkRetractResult, Individual};
pub use property::{DomainLabel, Property, PropertyClassification, PropertyType};
pub use thing::Thing;

/// Append triples without retracting existing (subject, predicate) pairs.
/// Wraps `eavto::store::append_triples` so that `commands/` does not import `eavto/` directly.
pub fn batch_insert_triples(
    conn: &mut Connection,
    triples: &[Triple],
    origin: &str,
) -> std::result::Result<(), String> {
    crate::eavto::store::append_triples(conn, triples, origin)
        .map(|_| ())
        .map_err(|e| e.to_string())
}

/// Assert triples (retracts existing same-predicate values first).
/// Wraps `eavto::store::assert_triples` so that `commands/` does not import `eavto/` directly.
pub fn assert_raw_triples(
    conn: &mut Connection,
    triples: &[Triple],
    origin: &str,
) -> std::result::Result<i64, String> {
    crate::eavto::store::assert_triples(conn, triples, origin).map_err(|e| e.to_string())
}

pub use individual::{
    check_system_locked, find_entities_with_predicate, find_entities_with_property,
    find_entities_with_property_bounded, find_entities_with_property_keyset,
    get_all_current_triples, get_all_iri_properties, get_all_literal_properties,
    get_all_property_values, get_entity_status_info, get_iri_property, get_literal_property,
    has_property_iri, has_property_literal, is_instance_of, is_subclass_of, is_system_locked,
    list_ai_models_as_of, list_records_page, materialize_individual_shallow,
    replace_all_property_iris, replace_all_property_literals, set_system_locked, touch,
    validate_allowed_status, AiModelRow, EntityPropertyCursor, RecordListItem, RecordListPage,
    RecordListQuery, RecordStateGroup, ShallowValue, LAST_UPDATED_AT,
};

#[derive(Debug)]
pub enum OwlError {
    DatabaseError(String),
    ValidationError(String),
    NotFound(String),
    InvalidOperation(String),
    CardinalityViolation(String),
}

impl std::fmt::Display for OwlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OwlError::DatabaseError(msg) => write!(f, "Database error: {}", msg),
            OwlError::ValidationError(msg) => write!(f, "Validation error: {}", msg),
            OwlError::NotFound(msg) => write!(f, "Not found: {}", msg),
            OwlError::InvalidOperation(msg) => write!(f, "Invalid operation: {}", msg),
            OwlError::CardinalityViolation(msg) => write!(f, "Cardinality violation: {}", msg),
        }
    }
}

impl std::error::Error for OwlError {}

impl From<crate::eavto::connection::DbError> for OwlError {
    fn from(err: crate::eavto::connection::DbError) -> Self {
        OwlError::DatabaseError(err.to_string())
    }
}

impl From<Box<dyn std::error::Error>> for OwlError {
    fn from(err: Box<dyn std::error::Error>) -> Self {
        OwlError::DatabaseError(err.to_string())
    }
}

pub type Result<T> = std::result::Result<T, OwlError>;

#[cfg(test)]
#[path = "owl_tests.rs"]
mod tests;
