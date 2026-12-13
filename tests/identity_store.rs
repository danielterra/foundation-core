#![cfg(feature = "local-identity")]

use foundation_core::eavto::identity::{initialize_identity_at, SignedFact};
use foundation_core::eavto::store::{append_triples, assert_triples, retract_triples};
use foundation_core::eavto::{initialize_db, Object, Triple};

fn signed_fact(
    conn: &rusqlite::Connection,
    subject: &str,
    predicate: &str,
    object_value: &str,
) -> SignedFact {
    let (author_fingerprint, signature, canonicalization_version, retracted) = conn
        .query_row(
            "SELECT author_fingerprint, signature, canonicalization_version, retracted
         FROM triples WHERE subject=?1 AND predicate=?2 AND object_value=?3
         ORDER BY tx DESC LIMIT 1",
            rusqlite::params![subject, predicate, object_value],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, u32>(2)?,
                    row.get::<_, bool>(3)?,
                ))
            },
        )
        .unwrap();
    SignedFact {
        author_fingerprint,
        signature,
        canonicalization_version,
        retracted,
    }
}

#[test]
fn fixture_writes_are_signed_retractions_verify_and_copy_forward_preserves_signatures() {
    let temp = tempfile::tempdir().unwrap();
    let identity = initialize_identity_at(temp.path()).unwrap();
    let db_path = temp.path().join("identity-fixture.sqlite");
    let mut conn = initialize_db(&db_path).unwrap();
    let subject = "foundation:IdentityFixtureSubject";
    let predicate = "foundation:identityFixtureValue";
    let first = Triple::new(
        subject,
        predicate,
        Object::Literal {
            value: "first".into(),
            datatype: Some("xsd:string".into()),
            language: None,
        },
    );
    let second = Triple::new(
        subject,
        predicate,
        Object::Literal {
            value: "second".into(),
            datatype: Some("xsd:string".into()),
            language: None,
        },
    );
    let physical_subject = identity.localize_iri(subject);
    let physical_predicate = identity.localize_iri(predicate);
    let physical_first = Triple::new(
        &physical_subject,
        &physical_predicate,
        Object::Literal {
            value: "first".into(),
            datatype: Some("xsd:string".into()),
            language: None,
        },
    );
    let external_vocabulary_fact =
        Triple::new(subject, "rdf:type", Object::Iri("owl:Thing".into()));

    assert_triples(
        &mut conn,
        &[first.clone(), external_vocabulary_fact],
        "fixture:assert",
    )
    .unwrap();
    let external_terms: (String, String, String) = conn
        .query_row(
            "SELECT subject,predicate,object FROM triples
             WHERE subject=?1 AND predicate='rdf:type' AND object='owl:Thing' LIMIT 1",
            [&physical_subject],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(external_terms.0, physical_subject);
    assert_eq!(external_terms.1, "rdf:type");
    assert_eq!(external_terms.2, "owl:Thing");
    let original_signature = signed_fact(&conn, &physical_subject, &physical_predicate, "first");
    identity
        .verify_fact(&physical_first, &original_signature)
        .unwrap();

    append_triples(&mut conn, &[second.clone()], "fixture:append").unwrap();
    let copied_signature = signed_fact(&conn, &physical_subject, &physical_predicate, "first");
    assert_eq!(copied_signature.signature, original_signature.signature);
    identity
        .verify_fact(&physical_first, &copied_signature)
        .unwrap();

    retract_triples(&mut conn, &[first.clone(), second], "fixture:retract").unwrap();
    let tombstone = signed_fact(&conn, &physical_subject, &physical_predicate, "first");
    assert!(tombstone.retracted);
    identity.verify_fact(&physical_first, &tombstone).unwrap();
}
