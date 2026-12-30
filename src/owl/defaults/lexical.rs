//! Validate the lexical form before EAVTO creates its numeric projections.
//! Error messages deliberately omit the input.

use chrono::{DateTime, NaiveDate, Utc};
use std::result::Result;

type Validator = fn(&str) -> bool;

fn validator(datatype: &str) -> Option<Validator> {
    Some(match datatype {
        "xsd:string" => |_| true,
        "xsd:normalizedString" => |s| !s.contains(['\r', '\n', '\t']),
        "xsd:token" => |s| !s.contains(['\r', '\n', '\t']) && s.trim() == s && !s.contains("  "),
        "xsd:integer" | "xsd:long" => |s| s.parse::<i64>().is_ok(),
        "xsd:int" => |s| s.parse::<i32>().is_ok(),
        "xsd:short" => |s| s.parse::<i16>().is_ok(),
        "xsd:byte" => |s| s.parse::<i8>().is_ok(),
        "xsd:nonNegativeInteger" | "xsd:unsignedLong" => |s| s.parse::<u64>().is_ok(),
        "xsd:unsignedInt" => |s| s.parse::<u32>().is_ok(),
        "xsd:unsignedShort" => |s| s.parse::<u16>().is_ok(),
        "xsd:unsignedByte" => |s| s.parse::<u8>().is_ok(),
        "xsd:positiveInteger" => |s| s.parse::<u64>().is_ok_and(|n| n > 0),
        "xsd:nonPositiveInteger" => |s| s.parse::<i64>().is_ok_and(|n| n <= 0),
        "xsd:negativeInteger" => |s| s.parse::<i64>().is_ok_and(|n| n < 0),
        "xsd:decimal" => |s| !s.contains(['e', 'E']) && s.parse::<f64>().is_ok_and(f64::is_finite),
        "xsd:float" => |s| s.parse::<f32>().is_ok_and(f32::is_finite),
        "xsd:double" => |s| s.parse::<f64>().is_ok_and(f64::is_finite),
        "xsd:boolean" => |s| matches!(s, "true" | "false"),
        "xsd:date" => |s| s.len() == 10 && NaiveDate::parse_from_str(s, "%Y-%m-%d").is_ok(),
        "xsd:dateTime" => |s| DateTime::parse_from_rfc3339(s).is_ok(),
        "xsd:anyURI" => uri_reference,
        _ => return None,
    })
}

// anyURI permits relative references. Do not interpret a default as a request
// to open a URL. Reject malformed escapes and missing network authorities.
fn uri_reference(value: &str) -> bool {
    if value.is_empty()
        || value.chars().any(|c| c.is_whitespace() || c.is_control())
        || value.contains(['<', '>', '"', '{', '}', '|', '\\', '^', '\x60'])
    {
        return false;
    }
    for (i, _) in value.match_indices('%') {
        if !value
            .as_bytes()
            .get(i + 1..i + 3)
            .is_some_and(|s| s.iter().all(u8::is_ascii_hexdigit))
        {
            return false;
        }
    }
    let head = value.split(['/', '?', '#']).next().unwrap_or_default();
    if let Some((scheme, _)) = head.split_once(':') {
        if !scheme.starts_with(|c: char| c.is_ascii_alphabetic())
            || !scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
        {
            return false;
        }
        if scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https") {
            let Some(tail) = value[scheme.len() + 1..].strip_prefix("//") else {
                return false;
            };
            return !tail
                .split(['/', '?', '#'])
                .next()
                .unwrap_or_default()
                .is_empty();
        }
    }
    true
}

pub(super) fn supported(datatype: &str) -> bool {
    validator(datatype).is_some()
}

pub(super) fn validate(datatype: &str, value: &str) -> Result<(), String> {
    if validator(datatype).is_some_and(|valid| valid(value)) {
        Ok(())
    } else {
        Err(format!("Invalid default for {datatype}"))
    }
}

/// Match the store's UTC normalization so an equivalent setting is a no-op.
pub(super) fn stored_form(datatype: &str, value: &str) -> Result<String, String> {
    if datatype == "xsd:dateTime" {
        return DateTime::parse_from_rfc3339(value)
            .map(|t| t.with_timezone(&Utc).to_rfc3339())
            .map_err(|_| "Invalid default for xsd:dateTime".to_string());
    }
    Ok(value.to_string())
}
