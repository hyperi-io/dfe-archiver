// Project:   dfe-archiver
// File:      crates/core/src/routing/mod.rs
// Purpose:   Message routing by topic or expression
// Language:  Rust
//
// License:      BUSL-1.1
// Copyright:    (c) 2026 HYPERI PTY LIMITED

use crate::config::RoutingConfig;
use crate::types::KafkaMessage;
use crate::{Error, Result};
use compact_str::CompactString;
use scalo::grippo::json::{Kind, Path, Paths, Slot, depth_within};
use scalo::parse_guard::MAX_PARSE_DEPTH;
use std::borrow::Cow;
use tracing::trace;

/// The escape byte [`path_segment`] writes before two hex digits.
const SEGMENT_ESCAPE: u8 = b'=';

/// The longest segment a record-carried value may name, encoded: the longest
/// name a filesystem holds. A value past it routes as a missing one does, so
/// no record is lost to the name it asked for.
pub const MAX_SEGMENT_BYTES: usize = 255;

/// The field naming the org a record belongs to, stamped ahead of the archiver.
const ORG_FIELD: &str = "_org_id";

/// Upper-case hex digits, indexed by nibble.
const HEX_DIGITS: &[u8; 16] = b"0123456789ABCDEF";

/// Whether [`path_segment`] passes `byte` through: the characters a Kafka topic
/// name may hold, which neither a filesystem nor an object store treats as
/// syntax or re-encodes.
fn plain_segment_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')
}

/// A record-carried value as one path segment, named the same under a local
/// destination and in every object store.
///
/// Letters, digits, `-`, `_` and `.` pass through, so a topic or a source
/// identifier keeps its name. Every other byte is written `=XX`, its value in
/// upper-case hex, `=` itself included, so two values never share a name and no
/// value carries a separator, a NUL or a byte an object store would re-encode.
/// The empty value is written `=`, and the dots of `.` and `..` are encoded, so
/// no segment names the directory it sits in or the one above.
///
/// Borrowed exactly when the value is its own segment, so a caller holding
/// the value owned can keep it.
#[must_use]
pub fn path_segment(value: &str) -> Cow<'_, str> {
    match value {
        "" => return Cow::Owned(String::from("=")),
        "." => return Cow::Owned(String::from("=2E")),
        ".." => return Cow::Owned(String::from("=2E=2E")),
        _ => {}
    }
    if value.bytes().all(plain_segment_byte) {
        return Cow::Borrowed(value);
    }
    let mut encoded = String::with_capacity(value.len() * 3);
    for byte in value.bytes() {
        if plain_segment_byte(byte) {
            encoded.push(char::from(byte));
        } else {
            encoded.push(char::from(SEGMENT_ESCAPE));
            encoded.push(char::from(HEX_DIGITS[usize::from(byte >> 4)]));
            encoded.push(char::from(HEX_DIGITS[usize::from(byte & 0x0F)]));
        }
    }
    Cow::Owned(encoded)
}

/// [`path_segment`] of `value`, or `None` when it takes more than `limit` bytes.
fn segment_within(value: &str, limit: usize) -> Option<Cow<'_, str>> {
    // Encoding never shortens a value, so an over-long one is not encoded to find out.
    if value.len() > limit {
        return None;
    }
    let segment = path_segment(value);
    (segment.len() <= limit).then_some(segment)
}

/// The most bytes the operator's `text` takes in a key: an object store writes
/// a byte it will not keep as `%XX`.
#[must_use]
pub fn encoded_len(text: &str) -> usize {
    text.bytes()
        .map(|byte| {
            if plain_segment_byte(byte) || matches!(byte, b'/' | SEGMENT_ESCAPE) {
                1
            } else {
                3
            }
        })
        .sum()
}

/// Where a message is archived, and which configured expression fields the
/// payload did not carry or carried blank.
///
/// This crate owns no metrics, so the router reports each fallback and the
/// archiver crate counts it -- otherwise a misconfigured field name is
/// indistinguishable from a tenant genuinely called `default`.
#[derive(Debug, Clone)]
pub struct Routed {
    /// Destination path segment the writer archives under.
    pub destination: CompactString,

    /// Indices into `RoutingConfig::expression_fields` that fell through to
    /// `default_segment`. Empty on the healthy path, so a correctly configured
    /// deployment allocates nothing here.
    pub fallback_fields: Vec<usize>,

    /// Whether the record has a topic too long to name a folder, so that
    /// `destination` leaves it out.
    pub topic_dropped: bool,
}

/// Router for determining archive destination
pub struct Router {
    config: RoutingConfig,
    /// The expression fields, one path each in config order, read in one pass.
    paths: Paths,
    /// The most bytes a destination may take.
    max_destination: usize,
    /// What a field takes at `default_segment`, with the `/` before it, as an
    /// object store writes it.
    default_bytes: usize,
    /// Where [`ORG_FIELD`] sits, when the values ahead of it could take its room.
    org_index: Option<usize>,
}

impl Router {
    /// Create new router, with no limit on a whole destination.
    #[must_use]
    pub fn new(config: RoutingConfig) -> Self {
        let paths = Paths::new(
            config
                .expression_fields
                .as_deref()
                .unwrap_or_default()
                .iter()
                .map(|field| field_path(field)),
        );
        let default_bytes = encoded_len(&config.default_segment) + 1;
        Self {
            config,
            paths,
            max_destination: usize::MAX,
            default_bytes,
            org_index: None,
        }
    }

    /// Keep every destination within `bytes`: a value there is no room for
    /// routes as a missing one does.
    #[must_use]
    pub fn with_max_destination(mut self, bytes: usize) -> Self {
        self.max_destination = bytes;
        self.org_index = self.org_needing_room();
        self
    }

    /// The longest segment that may follow `used` bytes of a destination and
    /// leave `kept` bytes for the fields after it.
    fn segment_limit(&self, used: usize, kept: usize) -> usize {
        self.max_destination
            .saturating_sub(used)
            .saturating_sub(kept)
            .min(MAX_SEGMENT_BYTES)
    }

    /// Where [`ORG_FIELD`] sits among the fields, or `None` where the topic and
    /// the fields ahead of it can't take its room.
    fn org_needing_room(&self) -> Option<usize> {
        let fields = self.expression_fields();
        let longest = (MAX_SEGMENT_BYTES + 1).max(self.default_bytes);
        if (fields.len() + 1).saturating_mul(longest) <= self.max_destination {
            return None;
        }
        fields.iter().position(|field| field == ORG_FIELD)
    }

    /// The bytes past `default_segment` to keep for the record's own org.
    ///
    /// The other values are the sender's. A long one that took the org's room
    /// would put the record in the default org's folder.
    fn org_bytes(&self, value: Option<&str>) -> usize {
        let others = self.expression_fields().len().saturating_sub(1);
        // An org there is no room for with every other field at the default keeps nothing.
        let limit = self.segment_limit(0, others * self.default_bytes);
        value
            .filter(|value| !value.trim().is_empty())
            .and_then(|value| segment_within(value, limit))
            .map_or(0, |org| (org.len() + 1).saturating_sub(self.default_bytes))
    }

    /// The expression fields this router resolves, in the order
    /// `Routed::fallback_fields` indexes them.
    #[must_use]
    pub fn expression_fields(&self) -> &[String] {
        self.config.expression_fields.as_deref().unwrap_or_default()
    }

    /// Route message to destination path
    ///
    /// # Errors
    ///
    /// In expression mode, [`Error::TooDeep`] for a payload nested past
    /// [`MAX_PARSE_DEPTH`], which is never read, and [`Error::Routing`] for
    /// one that is not a JSON object or is malformed where a field is read.
    pub fn route(&self, message: &KafkaMessage) -> Result<Routed> {
        match self.config.mode.as_str() {
            "expression" => self.route_by_expression(message),
            _ => Ok(self.topic_destination(message)),
        }
    }

    /// The destination named by the record's topic alone, the fallback for a
    /// record expression routing cannot read.
    ///
    /// On the direct transport the topic is the sender's routing key, so it is
    /// encoded as any other record-carried value is, and a record pushed with
    /// none, or one past [`MAX_SEGMENT_BYTES`] encoded, goes under
    /// `default_segment`.
    #[must_use]
    pub fn topic_destination(&self, message: &KafkaMessage) -> Routed {
        let folder = self.topic_folder(message, 0);
        Routed {
            topic_dropped: folder.is_none() && !message.token().topic.is_empty(),
            destination: folder.map_or_else(
                || CompactString::from(self.config.default_segment.as_str()),
                CompactString::from,
            ),
            fallback_fields: Vec::new(),
        }
    }

    /// The folder the record's topic names, leaving `kept` bytes for the fields
    /// after it, or `None` for a record with no topic or one too long to name a
    /// folder.
    fn topic_folder<'a>(&self, message: &'a KafkaMessage, kept: usize) -> Option<Cow<'a, str>> {
        let topic: &'a str = &message.token().topic;
        if topic.is_empty() {
            return None;
        }
        segment_within(topic, self.segment_limit(0, kept))
    }

    /// Route by JSON field expressions
    fn route_by_expression(&self, message: &KafkaMessage) -> Result<Routed> {
        // A record nested past the bound every DFE reader shares is refused unread.
        if !depth_within(&message.payload, MAX_PARSE_DEPTH) {
            return Err(Error::TooDeep {
                max: MAX_PARSE_DEPTH,
            });
        }

        let fields = self.expression_fields();
        // A path of up to 24 bytes takes no allocation.
        let mut destination = CompactString::default();
        let mut fallback_fields = Vec::new();
        let mut topic_dropped = false;

        self.paths.read(&message.payload, |values| {
            let mut org_bytes = 0;
            if let Some(slot) = self.org_index.and_then(|index| values.get(index)) {
                org_bytes = self.org_bytes(segment_text(slot)?.as_deref());
            }
            let mut kept = fields.len() * self.default_bytes + org_bytes;
            // The destination's length as an object store writes it.
            let mut used = 0;
            // A record pushed with no routing key, or an over-long one, has no topic folder.
            if let Some(folder) = self.topic_folder(message, kept) {
                used = folder.len();
                destination.push_str(&folder);
            } else {
                topic_dropped = !message.token().topic.is_empty();
            }
            for ((index, field), slot) in fields.iter().enumerate().zip(values.iter()) {
                if !destination.is_empty() {
                    destination.push('/');
                    used += 1;
                }
                kept -= self.default_bytes;
                if self.org_index == Some(index) {
                    kept -= org_bytes;
                }
                let limit = self.segment_limit(used, kept);
                let value = segment_text(slot)?;
                // Record-carried, so attacker-controlled: one encoded segment.
                let segment = value
                    .as_deref()
                    .filter(|value| !value.trim().is_empty())
                    .and_then(|value| segment_within(value, limit));
                used += segment
                    .as_ref()
                    .map_or(self.default_bytes - 1, |segment| segment.len());
                let resolved = segment.unwrap_or_else(|| {
                    fallback_fields.push(index);
                    Cow::Borrowed(self.config.default_segment.as_str())
                });
                trace!(field = %field, value = %resolved, "Expression routing field");
                destination.push_str(&resolved);
            }
            Ok::<(), Error>(())
        })?;

        Ok(Routed {
            destination,
            fallback_fields,
            topic_dropped,
        })
    }
}

/// A configured field as a path: each `.` steps into an object, and nothing
/// else in the name is read as syntax.
fn field_path(field: &str) -> Path {
    match Path::from_keys(field.split('.')) {
        Ok(path) => path,
        Err(_) => unreachable!("invariant: `split` yields at least one key"),
    }
}

/// The text a found value routes under: a string decoded, a number or boolean
/// as the record writes it. `None` for a value that names no folder.
///
/// # Errors
///
/// [`Error::Routing`] for a record that is not a JSON object, or is malformed
/// where the field was read. The message names neither the record nor its bytes.
fn segment_text(slot: Slot<'_>) -> Result<Option<Cow<'_, str>>> {
    match slot {
        Slot::Found(raw) => Ok(match raw.kind() {
            Kind::Str => raw.to_str(),
            Kind::Number | Kind::Bool => Some(Cow::Borrowed(raw.text())),
            // A null, a list, an object, or a kind grippo adds later.
            _ => None,
        }),
        Slot::WrongParentType(0) => Err(Error::Routing(String::from(
            "the record is not a JSON object",
        ))),
        Slot::Malformed => Err(Error::Routing(String::from(
            "invalid JSON where a routing field is read",
        ))),
        // A missing key or parent, a non-object below the root, or a slot grippo adds later.
        _ => Ok(None),
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use crate::config::Config;

    fn make_message(topic: &str, payload: &str) -> KafkaMessage {
        KafkaMessage::for_test(payload.as_bytes().to_vec(), topic, 0, 0)
    }

    #[test]
    fn test_route_by_topic() {
        let config = RoutingConfig {
            mode: "topic".to_string(),
            ..Default::default()
        };

        let router = Router::new(config);
        let message = make_message("events", r#"{"foo": "bar"}"#);

        let outcome = router.route(&message).expect("route");
        assert_eq!(outcome.destination.as_str(), "events");
        assert_eq!(outcome.fallback_fields, Vec::<usize>::new());
    }

    #[test]
    fn test_route_by_expression() {
        let config = RoutingConfig {
            mode: "expression".to_string(),
            expression_fields: Some(vec!["_org_id".to_string(), "event_type".to_string()]),
            default_segment: "default".to_string(),
        };

        let router = Router::new(config);
        let message = make_message(
            "events",
            r#"{"_org_id": "acme", "event_type": "login", "data": {}}"#,
        );

        let outcome = router.route(&message).expect("route");
        assert_eq!(outcome.destination.as_str(), "events/acme/login");
        assert!(
            outcome.fallback_fields.is_empty(),
            "a payload carrying every field took no fallback"
        );
    }

    #[test]
    fn a_blank_or_null_field_takes_the_default_segment_and_reports_a_fallback() {
        let router = Router::new(RoutingConfig {
            mode: "expression".to_string(),
            expression_fields: Some(vec!["_org_id".to_string()]),
            default_segment: "default".to_string(),
        });
        for payload in [
            r#"{"_org_id": ""}"#,
            r#"{"_org_id": " "}"#,
            r#"{"_org_id": "  "}"#,
            r#"{"_org_id": null}"#,
            r#"{"_org_id": []}"#,
            r#"{"_org_id": {"id": "acme"}}"#,
        ] {
            let outcome = router
                .route(&make_message("events", payload))
                .expect("route");
            assert_eq!(outcome.destination.as_str(), "events/default", "{payload}");
            assert_eq!(outcome.fallback_fields, vec![0], "{payload}");
        }
    }

    #[test]
    fn test_route_by_expression_missing_field() {
        let config = RoutingConfig {
            mode: "expression".to_string(),
            expression_fields: Some(vec!["_org_id".to_string(), "missing".to_string()]),
            default_segment: "default".to_string(),
        };

        let router = Router::new(config);
        let message = make_message("events", r#"{"_org_id": "acme"}"#);

        let outcome = router.route(&message).expect("route");
        assert_eq!(outcome.destination.as_str(), "events/acme/default");
        assert_eq!(
            outcome.fallback_fields,
            vec![1],
            "only the missing field reports a fallback"
        );
    }

    #[test]
    fn test_route_by_nested_expression() {
        let config = RoutingConfig {
            mode: "expression".to_string(),
            expression_fields: Some(vec!["tags.category".to_string()]),
            default_segment: "default".to_string(),
        };

        let router = Router::new(config);
        let message = make_message("events", r#"{"tags": {"category": "security"}}"#);

        let outcome = router.route(&message).expect("route");
        assert_eq!(outcome.destination.as_str(), "events/security");
    }

    #[test]
    fn test_route_empty_payload() {
        let config = RoutingConfig {
            mode: "topic".to_string(),
            ..Default::default()
        };
        let router = Router::new(config);
        let msg = KafkaMessage::for_test(vec![], "events", 0, 0);
        let outcome = router.route(&msg).expect("route empty payload");
        assert_eq!(outcome.destination.as_str(), "events");
    }

    #[test]
    fn test_route_non_json_with_expression_returns_error() {
        let config = RoutingConfig {
            mode: "expression".to_string(),
            expression_fields: Some(vec!["_org_id".to_string()]),
            default_segment: "fallback".to_string(),
        };
        let router = Router::new(config);
        // The routing error is logged, so it names none of the payload.
        for payload in [
            "",
            "this is not json",
            r#"["acme"]"#,
            r#"{"token": "hunter2" oops, "_org_id": "acme"}"#,
            r#"{"_org_id": "acme"#,
        ] {
            let msg = make_message("events", payload);
            let refused = router
                .route(&msg)
                .expect_err("a record routing cannot read should return Err");
            assert!(matches!(refused, Error::Routing(_)), "{payload}: {refused}");
            let error = refused.to_string();
            for fragment in ["not json", "hunter2", "acme", "oops"] {
                assert!(!error.contains(fragment), "{error}");
            }
        }
    }

    /// The read stops at the last routing field, so bytes past it are not checked.
    #[test]
    fn a_record_malformed_only_past_its_routing_fields_routes_by_them() {
        let router = router_in("expression");
        let outcome = router
            .route(&make_message(
                "events",
                r#"{"_org_id": "acme", "token": "hunter2" oops}"#,
            ))
            .expect("route");
        assert_eq!(outcome.destination.as_str(), "events/acme");
    }

    #[test]
    fn a_number_or_boolean_routes_under_its_text_as_the_record_writes_it() {
        let router = router_in("expression");
        for (payload, destination) in [
            (r#"{"_org_id":1.50}"#, "events/1.50"),
            (r#"{"_org_id":42}"#, "events/42"),
            (r#"{"_org_id":-7}"#, "events/-7"),
            (r#"{"_org_id":1e3}"#, "events/1e3"),
            (
                r#"{"_org_id":123456789012345678901234567890}"#,
                "events/123456789012345678901234567890",
            ),
            (r#"{"_org_id":true}"#, "events/true"),
        ] {
            let outcome = router
                .route(&make_message("events", payload))
                .expect("route");
            assert_eq!(outcome.destination.as_str(), destination, "{payload}");
            assert!(outcome.fallback_fields.is_empty(), "{payload}");
        }
    }

    #[test]
    fn the_first_of_two_equal_keys_wins() {
        let router = router_in("expression");
        let outcome = router
            .route(&make_message("events", r#"{"_org_id":"a","_org_id":"b"}"#))
            .expect("route");
        assert_eq!(outcome.destination.as_str(), "events/a");
    }

    #[test]
    fn an_escaped_key_or_value_is_read_decoded() {
        let router = router_in("expression");
        let outcome = router
            .route(&make_message("events", r#"{"\u005forg_id":"ac\u006de"}"#))
            .expect("route");
        assert_eq!(outcome.destination.as_str(), "events/acme");
    }

    /// Each `.` in a field steps into an object, so a literal dotted key is not read.
    #[test]
    fn a_dotted_field_steps_into_objects_only() {
        let router = Router::new(RoutingConfig {
            mode: "expression".to_string(),
            expression_fields: Some(vec!["tags.event_type".to_string()]),
            default_segment: "default".to_string(),
        });
        let nested = router
            .route(&make_message("events", r#"{"tags":{"event_type":"auth"}}"#))
            .expect("route");
        assert_eq!(nested.destination.as_str(), "events/auth");
        let dotted = router
            .route(&make_message("events", r#"{"tags.event_type":"auth"}"#))
            .expect("route");
        assert_eq!(dotted.destination.as_str(), "events/default");
        assert_eq!(dotted.fallback_fields, vec![0]);
        let scalar = router
            .route(&make_message("events", r#"{"tags":"auth"}"#))
            .expect("route");
        assert_eq!(scalar.destination.as_str(), "events/default");
    }

    #[test]
    fn test_route_deeply_nested_field() {
        let config = RoutingConfig {
            mode: "expression".to_string(),
            expression_fields: Some(vec!["a.b.c.d".to_string()]),
            default_segment: "missing".to_string(),
        };
        let router = Router::new(config);
        let msg = make_message("events", r#"{"a":{"b":{"c":{"d":"deep"}}}}"#);
        let outcome = router.route(&msg).expect("route deep");
        assert_eq!(outcome.destination.as_str(), "events/deep");
    }

    #[test]
    fn test_route_deeply_nested_missing() {
        let config = RoutingConfig {
            mode: "expression".to_string(),
            expression_fields: Some(vec!["a.b.c.d.e.f".to_string()]),
            default_segment: "nope".to_string(),
        };
        let router = Router::new(config);
        let msg = make_message("events", r#"{"a":{"b":"leaf"}}"#);
        let outcome = router.route(&msg).expect("route deep missing");
        assert_eq!(outcome.destination.as_str(), "events/nope");
        assert_eq!(outcome.fallback_fields, vec![0]);
    }

    /// Topic routing resolves no fields, so it can never report a fallback --
    /// the counter must stay specific to a misconfigured expression field.
    #[test]
    fn test_topic_routing_reports_no_fallback() {
        let config = RoutingConfig {
            mode: "topic".to_string(),
            expression_fields: Some(vec!["_org_id".to_string()]),
            default_segment: "default".to_string(),
        };
        let router = Router::new(config);
        let msg = make_message("events", r#"{"nothing": "here"}"#);

        let outcome = router.route(&msg).expect("route by topic");
        assert_eq!(outcome.fallback_fields, Vec::<usize>::new());
    }

    /// Every configured field missing is the misconfiguration this reports:
    /// a field name that no source in the deployment carries.
    #[test]
    fn test_every_missing_field_reports_a_fallback() {
        let config = RoutingConfig {
            mode: "expression".to_string(),
            expression_fields: Some(vec!["_org_id".to_string(), "tenant_id".to_string()]),
            default_segment: "default".to_string(),
        };
        let router = Router::new(config);
        let msg = make_message("events", r#"{"customer": "acme"}"#);

        let outcome = router.route(&msg).expect("route");
        assert_eq!(outcome.destination.as_str(), "events/default/default");
        assert_eq!(outcome.fallback_fields, vec![0, 1]);
    }

    // ---- path segments ----

    #[test]
    fn a_plain_value_is_its_own_segment_without_allocating() {
        for value in ["acme", "cisco_ios.log", "tenant-01", "8.0.0", ".hidden"] {
            assert!(
                matches!(path_segment(value), Cow::Borrowed(segment) if segment == value),
                "{value}"
            );
        }
    }

    #[test]
    fn separators_nul_and_the_escape_byte_are_hex_encoded() {
        assert_eq!(path_segment("a/b"), "a=2Fb");
        assert_eq!(path_segment("a\\b"), "a=5Cb");
        assert_eq!(path_segment("nul\u{0}"), "nul=00");
        assert_eq!(path_segment("/etc/passwd"), "=2Fetc=2Fpasswd");
        assert_eq!(path_segment("../../x"), "..=2F..=2Fx");
        assert_eq!(path_segment("a=b"), "a=3Db");
        assert_eq!(path_segment("a b"), "a=20b");
        assert_eq!(path_segment("caf\u{e9}"), "caf=C3=A9");
    }

    #[test]
    fn no_value_encodes_to_an_empty_or_relative_segment() {
        assert_eq!(path_segment(""), "=");
        assert_eq!(path_segment("."), "=2E");
        assert_eq!(path_segment(".."), "=2E=2E");
        assert_eq!(path_segment("..."), "...");
    }

    #[test]
    fn topic_routing_encodes_a_topic_carried_by_the_record() {
        let router = Router::new(RoutingConfig {
            mode: "topic".to_string(),
            ..Default::default()
        });
        let outcome = router
            .route(&make_message("../../etc", "{}"))
            .expect("route by topic");
        assert_eq!(outcome.destination.as_str(), "..=2F..=2Fetc");
        assert_eq!(
            router
                .topic_destination(&make_message("events", "{}"))
                .destination
                .as_str(),
            "events"
        );
    }

    // ---- a record pushed with no routing key ----

    /// The direct transport gives a keyless record an empty topic.
    fn keyless(payload: &str) -> KafkaMessage {
        make_message("", payload)
    }

    #[test]
    fn a_keyless_record_gets_no_topic_folder_under_expression_routing() {
        let router = Router::new(RoutingConfig {
            mode: "expression".to_string(),
            expression_fields: Some(vec!["_source".to_string(), "_org_id".to_string()]),
            default_segment: "default".to_string(),
        });
        let outcome = router
            .route(&keyless(r#"{"_source":"cisco_ios.log","_org_id":"acme"}"#))
            .expect("route");
        assert_eq!(outcome.destination.as_str(), "cisco_ios.log/acme");
        assert_eq!(outcome.fallback_fields, Vec::<usize>::new());

        let keyed = router
            .route(&make_message(
                "traffic",
                r#"{"_source":"cisco_ios.log","_org_id":"acme"}"#,
            ))
            .expect("route");
        assert_eq!(
            keyed.destination.as_str(),
            "traffic/cisco_ios.log/acme",
            "a record with a key keeps its topic folder"
        );
    }

    #[test]
    fn a_keyless_record_under_topic_routing_goes_under_the_default_segment() {
        let router = Router::new(RoutingConfig {
            mode: "topic".to_string(),
            ..Default::default()
        });
        let outcome = router.route(&keyless("{}")).expect("route by topic");
        assert_eq!(outcome.destination.as_str(), "default");
        assert!(
            !outcome.topic_dropped,
            "a record with no topic left one out"
        );
    }

    #[test]
    fn expression_routing_encodes_every_field_value() {
        let router = Router::new(RoutingConfig {
            mode: "expression".to_string(),
            expression_fields: Some(vec!["_org_id".to_string(), "kind".to_string()]),
            default_segment: "default".to_string(),
        });
        let outcome = router
            .route(&make_message("events", r#"{"_org_id":"..","kind":"a/b"}"#))
            .expect("route");
        assert_eq!(outcome.destination.as_str(), "events/=2E=2E/a=2Fb");
    }

    // ---- value length ----

    fn field_router() -> Router {
        Router::new(RoutingConfig {
            mode: "expression".to_string(),
            expression_fields: Some(vec!["_org_id".to_string()]),
            default_segment: "default".to_string(),
        })
    }

    /// A routed value whose segment is at the cap routes under it, one byte past
    /// it routes as a missing value does, and the cap counts encoded bytes.
    #[test]
    fn a_routed_value_past_the_cap_takes_the_default_segment_and_reports_a_fallback() {
        let at_cap = MAX_SEGMENT_BYTES;
        // 85 slashes encode to 255 bytes, and 28 euro signs to 252.
        let cases: [(String, Option<String>); 9] = [
            ("a".repeat(at_cap), Some("a".repeat(at_cap))),
            ("a".repeat(at_cap + 1), None),
            ("/".repeat(85), Some("=2F".repeat(85))),
            ("/".repeat(86), None),
            ("\u{20ac}".repeat(28), Some("=E2=82=AC".repeat(28))),
            ("\u{20ac}".repeat(29), None),
            (
                "a".repeat(at_cap - 3) + "/",
                Some("a".repeat(at_cap - 3) + "=2F"),
            ),
            ("a".repeat(at_cap - 2) + "/", None),
            ("a".repeat(1_000_000), None),
        ];
        let router = field_router();
        for (value, segment) in cases {
            let payload = format!(r#"{{"_org_id":"{value}"}}"#);
            let outcome = router
                .route(&make_message("events", &payload))
                .expect("route");
            let label = format!("{} bytes", value.len());
            if let Some(segment) = segment {
                assert_eq!(outcome.destination, format!("events/{segment}"), "{label}");
                assert!(outcome.fallback_fields.is_empty(), "{label}");
            } else {
                assert_eq!(outcome.destination.as_str(), "events/default", "{label}");
                assert_eq!(outcome.fallback_fields, vec![0], "{label}");
            }
        }
    }

    /// A number is routed under the text the record writes, which is capped too.
    #[test]
    fn a_number_past_the_cap_takes_the_default_segment() {
        let digits = "7".repeat(MAX_SEGMENT_BYTES + 1);
        let outcome = field_router()
            .route(&make_message(
                "events",
                &format!(r#"{{"_org_id":{digits}}}"#),
            ))
            .expect("route");
        assert_eq!(outcome.destination.as_str(), "events/default");
        assert_eq!(outcome.fallback_fields, vec![0]);
    }

    /// A direct sender's topic is capped like a field value: under topic routing
    /// it falls to `default_segment`, under expression routing it has no folder.
    #[test]
    fn a_topic_past_the_cap_is_treated_as_no_topic() {
        let topic_router = Router::new(RoutingConfig {
            mode: "topic".to_string(),
            ..Default::default()
        });
        let at_cap = "t".repeat(MAX_SEGMENT_BYTES);
        let past_cap = "t".repeat(MAX_SEGMENT_BYTES + 1);
        let past_cap_encoded = "/".repeat(86);
        let router = field_router();
        for (topic, by_topic, by_field, dropped) in [
            (&at_cap, at_cap.as_str(), format!("{at_cap}/acme"), false),
            (&past_cap, "default", "acme".to_string(), true),
            (&past_cap_encoded, "default", "acme".to_string(), true),
        ] {
            let message = make_message(topic, r#"{"_org_id":"acme"}"#);
            let bytes = topic.len();
            let outcome = topic_router.route(&message).expect("route");
            assert_eq!(outcome.destination, by_topic, "{bytes} bytes, topic mode");
            assert_eq!(outcome.topic_dropped, dropped, "{bytes} bytes, topic mode");
            let outcome = router.route(&message).expect("route");
            assert_eq!(outcome.destination, by_field, "{bytes} bytes, field mode");
            assert_eq!(outcome.topic_dropped, dropped, "{bytes} bytes, field mode");
        }
    }

    /// A destination stays within its limit: values are taken in order as long
    /// as every field after them still has room for the default segment.
    #[test]
    fn a_destination_never_passes_its_limit() {
        let router = |limit| {
            Router::new(RoutingConfig {
                mode: "expression".to_string(),
                expression_fields: Some(vec!["a".to_string(), "b".to_string()]),
                default_segment: "none".to_string(),
            })
            .with_max_destination(limit)
        };
        let (a, b) = ("a".repeat(20), "b".repeat(20));
        let payload = format!(r#"{{"a":"{a}","b":"{b}"}}"#);
        for (limit, expected, fallbacks) in [
            // `events/` and both values at 20 bytes.
            (48, format!("events/{a}/{b}"), vec![]),
            (47, format!("events/{a}/none"), vec![1]),
            (32, format!("events/{a}/none"), vec![1]),
            (31, "events/none/none".to_string(), vec![0, 1]),
            (16, "events/none/none".to_string(), vec![0, 1]),
            // No room for the topic folder and both defaults.
            (15, "none/none".to_string(), vec![0, 1]),
        ] {
            let outcome = router(limit)
                .route(&make_message("events", &payload))
                .expect("route");
            assert_eq!(outcome.destination.as_str(), expected, "limit {limit}");
            assert_eq!(outcome.fallback_fields, fallbacks, "limit {limit}");
            assert!(outcome.destination.len() <= limit, "limit {limit}");
        }

        let topic = make_message("a-long-topic", "{}");
        let by_topic = Router::new(RoutingConfig {
            mode: "topic".to_string(),
            ..Default::default()
        });
        assert_eq!(
            by_topic
                .with_max_destination(11)
                .topic_destination(&topic)
                .destination,
            "default"
        );
    }

    /// However long the values ahead of it, a record's org keeps its folder and
    /// the last of them to fit gives way.
    #[test]
    fn a_long_value_ahead_of_the_org_never_takes_its_folder() {
        const ORG: &str = "7b1f6c1e-9a53-4a0e-8d53-0c2f4f1f7a10";
        let long = "v".repeat(MAX_SEGMENT_BYTES);
        for (prefix, ahead) in [
            (0, 1),
            (0, 3),
            (0, 4),
            (200, 2),
            (200, 3),
            (450, 1),
            (450, 2),
        ] {
            let mut config = Config::default();
            config.archive.destination = format!("s3://bucket/{}", "p".repeat(prefix));
            let limit = config.max_destination_bytes();
            let names: Vec<String> = (0..ahead).map(|index| format!("f{index}")).collect();
            let router = Router::new(RoutingConfig {
                mode: "expression".to_string(),
                expression_fields: Some([names.clone(), vec![ORG_FIELD.to_string()]].concat()),
                default_segment: "default".to_string(),
            })
            .with_max_destination(limit);
            for (topic, last) in ["events", long.as_str()]
                .into_iter()
                .flat_map(|topic| (1..=MAX_SEGMENT_BYTES).map(move |last| (topic, last)))
            {
                let label = format!("prefix {prefix}, {ahead} ahead, the last {last} bytes");
                let mut record = serde_json::Map::new();
                for (index, name) in names.iter().enumerate() {
                    let bytes = if index + 1 == ahead { last } else { long.len() };
                    record.insert(name.clone(), long[..bytes].into());
                }
                record.insert(ORG_FIELD.to_string(), ORG.into());
                let payload = serde_json::Value::Object(record).to_string();

                let outcome = router.route(&make_message(topic, &payload)).expect("route");
                assert_eq!(outcome.destination.rsplit('/').next(), Some(ORG), "{label}");
                assert!(!outcome.fallback_fields.contains(&ahead), "{label}");
                assert!(outcome.destination.len() <= limit, "{label}");
            }
        }
    }

    /// An org too long for the layout keeps no room from the values ahead of it.
    #[test]
    fn an_org_that_can_never_fit_leaves_the_others_their_folders() {
        let router = Router::new(RoutingConfig {
            mode: "expression".to_string(),
            expression_fields: Some(vec!["a".to_string(), ORG_FIELD.to_string()]),
            default_segment: "none".to_string(),
        })
        .with_max_destination(20);
        for (org, expected, fallbacks) in [
            // One byte short of the topic, the value and the org.
            ("acme-corp", "abcd/acme-corp", vec![]),
            ("acme-corporation-pty-ltd", "events/abcd/none", vec![1]),
            (" ", "events/abcd/none", vec![1]),
        ] {
            let payload = format!(r#"{{"a":"abcd","{ORG_FIELD}":"{org}"}}"#);
            let outcome = router
                .route(&make_message("events", &payload))
                .expect("route");
            assert_eq!(outcome.destination.as_str(), expected, "{org}");
            assert_eq!(outcome.fallback_fields, fallbacks, "{org}");
        }
    }

    /// An object store writes each byte of a non-ASCII `default_segment` as three.
    #[test]
    fn a_default_segment_counts_as_an_object_store_writes_it() {
        let router = |limit| {
            Router::new(RoutingConfig {
                mode: "expression".to_string(),
                expression_fields: Some(vec!["a".to_string(), "b".to_string()]),
                default_segment: "\u{e9}".to_string(),
            })
            .with_max_destination(limit)
        };
        let payload = format!(r#"{{"b":"{}"}}"#, "b".repeat(20));
        for limit in 13..=40 {
            let outcome = router(limit)
                .route(&make_message("events", &payload))
                .expect("route");
            assert!(encoded_len(&outcome.destination) <= limit, "limit {limit}");
            assert_eq!(
                outcome.fallback_fields,
                if limit < 34 { vec![0, 1] } else { vec![0] },
                "limit {limit}"
            );
        }
    }

    /// The estimate covers what the encoder and an object store write.
    #[test]
    fn the_encoded_length_counts_three_bytes_for_each_one_escaped() {
        assert_eq!(encoded_len("events/2026-01_a.log"), 20);
        assert_eq!(encoded_len("a b"), 5);
        assert_eq!(encoded_len("\u{20ac}"), 9);
    }

    // ---- nesting depth ----

    /// The stack a Tokio or rayon worker thread gets by default.
    const WORKER_STACK: usize = 2 * 1024 * 1024;

    /// Run `test` on a thread with `stack` bytes of stack, and fail unless it returns.
    fn on_stack(stack: usize, test: impl FnOnce() + Send + 'static) {
        std::thread::Builder::new()
            .stack_size(stack)
            .spawn(test)
            .expect("spawn the routing thread")
            .join()
            .expect("the routing thread must return");
    }

    fn nested_array(depth: usize) -> String {
        format!("{}1{}", "[".repeat(depth), "]".repeat(depth))
    }

    fn nested_object(depth: usize) -> String {
        format!("{}1{}", "{\"a\":".repeat(depth), "}".repeat(depth))
    }

    fn router_in(mode: &str) -> Router {
        Router::new(RoutingConfig {
            mode: mode.to_string(),
            expression_fields: Some(vec!["_org_id".to_string()]),
            default_segment: "default".to_string(),
        })
    }

    #[test]
    fn a_deeply_nested_record_is_refused_without_parsing_it() {
        on_stack(WORKER_STACK, || {
            let expression = router_in("expression");
            let topic = router_in("topic");
            for depth in [20_000, 100_000] {
                let deep = [
                    nested_array(depth),
                    nested_object(depth),
                    // A deep sibling ahead of the routing field.
                    format!(r#"{{"sibling":{},"_org_id":"acme"}}"#, nested_array(depth)),
                ];
                for payload in deep {
                    let message = make_message("events", &payload);
                    let refused = expression
                        .route(&message)
                        .expect_err("a record past the bound must be refused");
                    assert!(
                        matches!(refused, Error::TooDeep { max: 64 }),
                        "depth {depth}: {refused}"
                    );
                    assert_eq!(
                        refused.to_string(),
                        "payload nesting exceeds the maximum parse depth of 64"
                    );
                    // Topic routing never parses, so it has nothing to refuse.
                    let routed = topic.route(&message).expect("route by topic");
                    assert_eq!(routed.destination.as_str(), "events");
                }
            }
        });
    }

    #[test]
    fn the_bound_is_64_levels() {
        on_stack(WORKER_STACK, || {
            let router = router_in("expression");
            // The object around the routing field is the first level.
            let at = format!(r#"{{"_org_id":"acme","n":{}}}"#, nested_array(63));
            let over = format!(r#"{{"_org_id":"acme","n":{}}}"#, nested_array(64));

            let outcome = router
                .route(&make_message("events", &at))
                .expect("64 levels are parsed and routed");
            assert_eq!(outcome.destination.as_str(), "events/acme");
            let refused = router
                .route(&make_message("events", &over))
                .expect_err("65 levels are refused");
            assert!(matches!(refused, Error::TooDeep { max: 64 }), "{refused}");
        });
    }
}
