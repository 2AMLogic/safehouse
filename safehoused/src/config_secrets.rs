//! Config secrets (issue #215): `*_file` credential references and the
//! redaction behind `safehoused --print-config`.
//!
//! Two halves, both about keeping the four config secrets (`password`,
//! `store_passphrase`, `recovery_passphrase`, and the ingest secret that in
//! practice rides inside `[egress].sink_url`) out of places they should not be:
//!
//! - **Credential references.** Each secret may be given as a literal *or* as
//!   `<name>_file = "/path"`, read once at boot. That is the form that composes
//!   with an age/SOPS-decrypting wrapper or a secret manager without the daemon
//!   knowing about either, and it lets `config.toml` itself be shared/reviewed.
//!   Errors name the field and the file, never the value.
//! - **Redaction.** `--print-config` redacts by key name (including
//!   `passphrase` — the case a `grep -vE "password|token|secret|key"` filter
//!   silently misses), by *value* (a secret echoed under an unexpected key), and
//!   inside URLs (userinfo and sensitive query parameters, the rest of the URL
//!   left readable).
//!
//! This is deliberately **not** `egress::redact`: that one applies an
//! operator's literal deny-pattern list to completion payloads. This one
//! redacts the daemon's own configuration and has nothing configurable.
//!
//! Which fields are secret is declared once, next to `Config`
//! (`crate::SECRET_FIELDS`); a unit test fails if a new field whose name looks
//! sensitive is added without being listed there.

use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    range::Range,
};

use toml::Value;

/// What a redacted value is replaced with.
pub const REDACTED: &str = "REDACTED";

/// A secret shorter than this is only redacted where a value *equals* it, not
/// where it appears as a substring — otherwise a two-character test secret
/// would shred every string that happens to contain those two characters.
/// Equality is always checked regardless of length.
const MIN_SUBSTRING_SECRET_LEN: usize = 6;

/// How a secret field's value is redacted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SecretKind {
    /// The whole value is the secret (a password, a passphrase).
    Whole,
    /// The value is a URL whose userinfo and sensitive query parameters are
    /// secret; scheme, host and path stay readable (`[egress].sink_url`).
    Url,
}

/// One secret-bearing config field. Every entry also accepts a
/// `<name>_file` sibling holding a path to the secret instead of the literal.
#[derive(Clone, Copy, Debug)]
pub struct SecretField {
    /// Dotted path from the config root, e.g. `"password"` or
    /// `"egress.sink_url"`.
    pub path: &'static str,
    pub kind: SecretKind,
}

/// The key-name rule: a config key (or URL query parameter) whose name contains
/// any of these, case-insensitively, is treated as secret-bearing. `pass`
/// rather than `password` on purpose — it is what makes `store_passphrase` and
/// `recovery_passphrase` match.
const SENSITIVE_NAME_PARTS: &[&str] = &["pass", "secret", "token", "key"];

/// Whether a config key name looks secret-bearing.
pub fn is_sensitive_name(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    SENSITIVE_NAME_PARTS.iter().any(|part| lower.contains(part))
}

/// Whether a URL query/fragment parameter name looks secret-bearing: the
/// key-name rule plus the usual URL-auth spellings (`sig`, `auth`, ...).
fn is_sensitive_param(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    is_sensitive_name(&lower)
        || lower.contains("auth")
        || lower.contains("credential")
        || lower == "sig"
        || lower == "signature"
}

/// `<name>_file` keys hold a *path*, which is shown (that is the point of a
/// credential reference: the config becomes reviewable). Their names still
/// match the key-name rule (`password_file` contains `pass`), so they are
/// exempted from it explicitly.
fn is_file_reference(name: &str) -> bool {
    name.ends_with("_file")
}

// ---- credential references ---------------------------------------------------

/// Resolve one secret given as a literal and/or a `<name>_file` reference.
///
/// - both set → error (ambiguous; the operator must pick one);
/// - literal only → the literal;
/// - file only → the file's contents (see [`read_secret_file`]); a relative
///   path is resolved against `base_dir` (the config file's directory);
/// - neither → `Ok(None)` — the caller decides whether the secret is optional.
///
/// Every error names the field (and the file), never the value.
pub fn resolve_secret(
    name: &str,
    literal: Option<&str>,
    file: Option<&Path>,
    base_dir: &Path,
) -> Result<Option<String>, String> {
    match (literal, file) {
        (Some(_), Some(_)) => Err(format!(
            "both `{name}` and `{name}_file` are set — set exactly one of them"
        )),
        (Some(value), None) => Ok(Some(value.to_owned())),
        (None, Some(path)) => read_secret_file(name, &base_dir.join(path)).map(Some),
        (None, None) => Ok(None),
    }
}

/// [`resolve_secret`] for a mandatory secret: neither form set is an error.
pub fn require_secret(
    name: &str,
    literal: Option<&str>,
    file: Option<&Path>,
    base_dir: &Path,
) -> Result<String, String> {
    resolve_secret(name, literal, file, base_dir)?.ok_or_else(|| {
        format!("`{name}` is not set — set either `{name}` or `{name}_file` (a path to a file holding it)")
    })
}

/// Read a `<name>_file` secret: the whole file, with **one** trailing newline
/// (`\n` or `\r\n`) stripped, so `echo secret > file` works. Refuses a file
/// that is group- or world-accessible (the same 0600 stance the README takes
/// for `config.toml` itself), that is not a regular file, that is not UTF-8,
/// or whose secret is empty after stripping.
pub fn read_secret_file(name: &str, path: &Path) -> Result<String, String> {
    let shown = path.display();
    let meta =
        fs::metadata(path).map_err(|err| format!("`{name}_file` {shown}: cannot read: {err}"))?;
    if !meta.is_file() {
        return Err(format!("`{name}_file` {shown} is not a regular file"));
    }
    let mode = meta.permissions().mode() & 0o777;
    if mode & 0o077 != 0 {
        return Err(format!(
            "`{name}_file` {shown} is accessible by group/other (mode {mode:03o}) — \
             refusing to use it; `chmod 600` it"
        ));
    }
    let bytes =
        fs::read(path).map_err(|err| format!("`{name}_file` {shown}: cannot read: {err}"))?;
    let mut secret = String::from_utf8(bytes)
        .map_err(|_| format!("`{name}_file` {shown} is not valid UTF-8"))?;
    if secret.ends_with("\r\n") {
        secret.truncate(secret.len() - 2);
    } else if secret.ends_with('\n') {
        secret.truncate(secret.len() - 1);
    }
    if secret.is_empty() {
        return Err(format!("`{name}_file` {shown} is empty"));
    }
    Ok(secret)
}

/// The directory a config file's relative `*_file` paths resolve against.
pub fn config_dir(config_path: &Path) -> PathBuf {
    match config_path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
        _ => PathBuf::from("."),
    }
}

// ---- URL redaction -----------------------------------------------------------

/// Redact a URL's userinfo and any sensitive query/fragment parameter values,
/// leaving everything else byte-for-byte as written:
/// `https://u:pw@h/ingest?key=abc&x=1` → `https://REDACTED@h/ingest?key=REDACTED&x=1`.
/// A string without `://` is returned unchanged.
///
/// Hand-rolled rather than via a URL parser on purpose: a parser normalizes
/// (case, percent-encoding, trailing slashes), and the operator should see the
/// URL they wrote, minus the secrets.
pub fn redact_url(url: &str) -> String {
    redact_string(url, &[])
}

/// Borrow the userinfo and sensitive parameter values in source order. Both
/// secret collection and masking use these exact slices of the original URL.
fn url_secret_parts(url: &str) -> (Option<&str>, impl Iterator<Item = &str>) {
    let rest = url.split_once("://").map_or("", |(_, rest)| rest);
    let authority_len = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(authority_len);
    let userinfo = authority.rsplit_once('@').map(|(info, _)| info);

    let (before_fragment, fragment) = tail.split_once('#').unwrap_or((tail, ""));
    let query = before_fragment.split_once('?').map_or("", |(_, q)| q);
    // OAuth-style `#access_token=...` fragments get the same treatment.
    let params = query
        .split('&')
        .chain(fragment.split('&'))
        .filter_map(|pair| {
            let (name, value) = pair.split_once('=')?;
            is_sensitive_param(name).then_some(value)
        });
    (userinfo, params)
}

// ---- document redaction ------------------------------------------------------

/// The literal secret values in `doc`, for value-based redaction: each
/// [`SecretKind::Whole`] field's value, and the secret parts of each
/// [`SecretKind::Url`] field. `*_file` references contribute nothing — their
/// contents are never read by `--print-config`.
pub fn collect_secret_values(doc: &Value, fields: &[SecretField]) -> Vec<String> {
    let mut secrets = Vec::new();
    for field in fields {
        let mut node = Some(doc);
        for segment in field.path.split('.') {
            node = node.and_then(|n| n.get(segment));
        }
        let Some(Value::String(value)) = node else {
            continue;
        };
        match field.kind {
            SecretKind::Whole => secrets.push(value.clone()),
            SecretKind::Url => {
                let (userinfo, params) = url_secret_parts(value);
                if let Some(info) = userinfo {
                    secrets.push(info.to_owned());
                    if let Some((_, password)) = info.split_once(':') {
                        secrets.push(password.to_owned());
                    }
                }
                secrets.extend(params.map(str::to_owned));
            }
        }
    }
    secrets.retain(|s| !s.is_empty());
    secrets.sort();
    secrets.dedup();
    secrets
}

/// Redact `doc` in place by key name, by value, and inside URLs.
pub fn redact_document(doc: &mut Value, secrets: &[String]) {
    redact_node(doc, false, secrets);
}

fn redact_node(node: &mut Value, under_sensitive_key: bool, secrets: &[String]) {
    match node {
        Value::Table(table) => {
            for (key, value) in table.iter_mut() {
                let sensitive = !is_file_reference(key) && is_sensitive_name(key);
                redact_node(value, under_sensitive_key || sensitive, secrets);
            }
        }
        Value::Array(items) => {
            for item in items.iter_mut() {
                redact_node(item, under_sensitive_key, secrets);
            }
        }
        Value::String(s) => {
            if under_sensitive_key {
                *s = REDACTED.to_owned();
            } else {
                *s = redact_string(s, secrets);
            }
        }
        Value::Integer(_) | Value::Float(_) | Value::Datetime(_) if under_sensitive_key => {
            *node = Value::String(REDACTED.to_owned());
        }
        _ => {}
    }
}

/// Match against the original string (#689). Masking a URL first can split
/// a passphrase at a delimiter such as `#`, leaving its suffix visible. Keep
/// the URL readable only if every match fits entirely inside a masked field.
fn redact_string(s: &str, secrets: &[String]) -> String {
    let (userinfo, params) = url_secret_parts(s);
    let masks: Vec<_> = userinfo
        .into_iter()
        .chain(params)
        .map(|part| {
            s.substr_range(part)
                .expect("URL part is a slice of the input")
        })
        .collect();
    if secrets.iter().any(|secret| {
        secret == s
            || (secret.len() >= MIN_SUBSTRING_SECRET_LEN && has_unmasked_match(s, secret, &masks))
    }) {
        return REDACTED.to_owned();
    }

    let mut out = String::with_capacity(s.len());
    let mut cursor = 0;
    for mask in masks {
        out.push_str(&s[cursor..mask.start]);
        out.push_str(REDACTED);
        cursor = mask.end;
    }
    out.push_str(&s[cursor..]);
    out
}

/// Check all occurrences, including ones that overlap another occurrence
/// of the same secret. The masks are disjoint and in source order.
fn has_unmasked_match(s: &str, secret: &str, masks: &[Range<usize>]) -> bool {
    let mut masks = masks.iter();
    let mut from = 0;
    while let Some(i) = s[from..].find(secret) {
        let start = from + i;
        let Some(mask) = masks.find(|m| m.contains(&start)) else {
            return true;
        };
        if start + secret.len() > mask.end {
            return true;
        }
        // Skip all starts that would fit, but check for a match crossing the end.
        from = s.ceil_char_boundary(mask.end - secret.len() + 1);
    }
    false
}

/// Render a parsed document as TOML, redacted unless `redact` is false.
///
/// With redaction on, a final check refuses to return output that still
/// contains any (long-enough-to-check) secret value — defense in depth against
/// a future change to the walk above.
pub fn render_document(
    mut doc: Value,
    fields: &[SecretField],
    redact: bool,
) -> Result<String, String> {
    let secrets = collect_secret_values(&doc, fields);
    if redact {
        redact_document(&mut doc, &secrets);
    }
    let rendered = toml::to_string(&doc).map_err(|err| format!("rendering config: {err}"))?;
    if redact
        && secrets
            .iter()
            .any(|s| s.len() >= MIN_SUBSTRING_SECRET_LEN && rendered.contains(s.as_str()))
    {
        return Err("refusing to print: a secret value survived redaction".to_owned());
    }
    Ok(rendered)
}

// ---- parse errors that do not echo values -------------------------------------

/// serde's error kinds whose message carries the offending value: `invalid
/// type: string "hunter2", expected u32`, `unknown variant `hunter2`, expected
/// `sealed` or `federated``.
const VALUE_BEARING_KINDS: [&str; 3] = ["invalid type", "invalid value", "unknown variant"];

/// What serde writes after the value in each of [`VALUE_BEARING_KINDS`].
/// Everything past it is fixed text from the code: a type name, or the
/// variants an enum accepts.
const EXPECTED: &str = ", expected ";

/// How serde ends an `unknown variant` for an enum that has no variants. That
/// message has no [`EXPECTED`] of its own, so one found in it is the value's.
const NO_VARIANTS: &str = ", there are no variants";

/// What a message of unknown shape that quotes something is replaced with.
const OPAQUE: &str = "invalid value";

/// A config parse error that never echoes a value from the file.
///
/// `toml::de::Error`'s `Display` quotes the offending source line, and serde's
/// own messages quote values (`invalid type: string "hunter2"`, `unknown
/// variant `hunter2``) — either can put a secret pasted into the wrong field
/// into a terminal, a journal, or an agent transcript. This keeps the line and
/// column and removes the value from the message:
///
/// - A message of one of [`VALUE_BEARING_KINDS`] is rebuilt from its kind and
///   the text after its *last* [`EXPECTED`]. The value sits between those two,
///   so it is cut whole; nothing inside it (a quote, a backtick, `, expected `
///   itself) can end the cut early, which is how a scrubber that looked for
///   the closing quote leaked the rest of such a value (#638). The cost is
///   that a type error no longer says what type the value had.
/// - `missing field` and `unknown field` are kept: they name only keys, and
///   keys are names, not secrets. So is the TOML parser's own message for a
///   file that is not valid TOML, which describes syntax and names at most a
///   key.
/// - Any other message is kept only if it quotes nothing; otherwise it
///   becomes [`OPAQUE`], since a quoted segment of unknown origin may be a
///   value.
pub fn sanitized_parse_error(raw: &str, err: &toml::de::Error) -> String {
    let message = value_free_message(raw, err);
    match err.span() {
        Some(span) => {
            let (line, column) = line_column(raw, span.start);
            format!("line {line}, column {column}: {message}")
        }
        None => message,
    }
}

fn value_free_message(raw: &str, err: &toml::de::Error) -> String {
    let message = err.message();
    // Checked before anything is asked of the file: these are the messages
    // that carry a value, so none may reach a branch that keeps its message.
    if let Some(kind) = VALUE_BEARING_KINDS
        .into_iter()
        .find(|kind| message.starts_with(kind))
    {
        let expected = message
            .rsplit_once(EXPECTED)
            .filter(|_| !message.ends_with(NO_VARIANTS));
        return match expected {
            Some((_, expected)) => format!("{kind}{EXPECTED}{expected}"),
            None => kind.to_owned(),
        };
    }
    let names_only_keys =
        message.starts_with("missing field `") || message.starts_with("unknown field `");
    if names_only_keys || !message.contains(['`', '"', '\'']) || is_syntax_error(raw, err) {
        message.to_owned()
    } else {
        OPAQUE.to_owned()
    }
}

/// Whether `err` is the TOML parser's own: reading `raw` with no target type
/// fails in the same place with the same message. Comparing the two errors,
/// rather than only asking whether the second read fails, keeps a
/// deserializer's message from passing as a syntax error should
/// `toml::Value` ever refuse a file the parser accepted.
fn is_syntax_error(raw: &str, err: &toml::de::Error) -> bool {
    toml::from_str::<Value>(raw)
        .is_err_and(|syntax| syntax.message() == err.message() && syntax.span() == err.span())
}

fn line_column(raw: &str, offset: usize) -> (usize, usize) {
    let offset = offset.min(raw.len());
    let before = raw.get(..offset).unwrap_or(raw);
    let line = before.matches('\n').count() + 1;
    let column = before.rsplit('\n').next().map_or(0, |l| l.chars().count()) + 1;
    (line, column)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::Scratch;

    #[test]
    fn key_name_rule_matches_passphrase_not_just_password() {
        // The exact gap that leaked two passphrases into a transcript: a
        // `grep -vE "password|token|secret|key"` filter misses `passphrase`.
        for name in [
            "password",
            "store_passphrase",
            "recovery_passphrase",
            "api_key",
            "Access_Token",
            "client_secret",
            "KEY",
        ] {
            assert!(is_sensitive_name(name), "{name} should be sensitive");
        }
        for name in [
            "homeserver",
            "username",
            "state_dir",
            "personas",
            "sink_url",
            "deny_patterns",
        ] {
            assert!(!is_sensitive_name(name), "{name} should not be sensitive");
        }
    }

    #[test]
    fn url_query_secrets_are_redacted_and_the_rest_stays_readable() {
        assert_eq!(
            redact_url("https://h/ingest?key=abc&x=1"),
            "https://h/ingest?key=REDACTED&x=1"
        );
        assert_eq!(
            redact_url(
                "https://h/i?token=t&secret=s&access_token=a&password=p&sig=g&auth=z&page=2"
            ),
            "https://h/i?token=REDACTED&secret=REDACTED&access_token=REDACTED\
             &password=REDACTED&sig=REDACTED&auth=REDACTED&page=2"
        );
    }

    #[test]
    fn url_userinfo_is_redacted() {
        assert_eq!(
            redact_url("https://user:pw@h.example/path?x=1"),
            "https://REDACTED@h.example/path?x=1"
        );
        assert_eq!(redact_url("https://tokenonly@h/"), "https://REDACTED@h/");
    }

    #[test]
    fn url_edge_cases() {
        // No query, no secrets: unchanged.
        assert_eq!(redact_url("https://h/ingest"), "https://h/ingest");
        // Repeated key= — every occurrence redacted.
        assert_eq!(
            redact_url("https://h/?key=a&key=b"),
            "https://h/?key=REDACTED&key=REDACTED"
        );
        // Fragment parameters too.
        assert_eq!(
            redact_url("https://h/cb#access_token=abc&state=1"),
            "https://h/cb#access_token=REDACTED&state=1"
        );
        // Not a URL: unchanged.
        assert_eq!(redact_url("/var/lib/x?key=1"), "/var/lib/x?key=1");
    }

    fn fields() -> Vec<SecretField> {
        vec![
            SecretField {
                path: "password",
                kind: SecretKind::Whole,
            },
            SecretField {
                path: "egress.sink_url",
                kind: SecretKind::Url,
            },
        ]
    }

    #[test]
    fn a_secret_echoed_under_an_unexpected_key_is_redacted_by_value() {
        let doc: Value = toml::from_str(
            "password = \"hunter2-long\"\n\
             motd = \"hunter2-long\"\n\
             note = \"prefix hunter2-long suffix\"\n\
             [egress]\n\
             sink_url = \"https://h/ingest?key=ingest-secret-1&x=1\"\n\
             comment = \"ingest-secret-1\"\n",
        )
        .unwrap();
        let out = render_document(doc, &fields(), true).unwrap();
        assert!(!out.contains("hunter2-long"), "{out}");
        assert!(!out.contains("ingest-secret-1"), "{out}");
        assert!(out.contains("motd = \"REDACTED\""), "{out}");
        assert!(out.contains("note = \"REDACTED\""), "{out}");
        assert!(out.contains("https://h/ingest?key=REDACTED&x=1"), "{out}");
    }

    #[test]
    fn a_secret_that_starts_with_another_secret_leaves_no_remainder() {
        // #689: the secrets are sorted, so `fleet-demo` was replaced first and
        // `--unlock=REDACTED-recovery-7742` was printed.
        let doc: Value = toml::from_str(
            "password = \"fleet-demo\"\n\
             recovery_passphrase = \"fleet-demo-recovery-7742\"\n\
             arg = \"--unlock=fleet-demo-recovery-7742\"\n\
             echo = \"fleet-demo\"\n",
        )
        .unwrap();
        let fields = vec![
            SecretField {
                path: "password",
                kind: SecretKind::Whole,
            },
            SecretField {
                path: "recovery_passphrase",
                kind: SecretKind::Whole,
            },
        ];
        let out = render_document(doc, &fields, true).unwrap();
        assert!(!out.contains("fleet-demo"), "{out}");
        assert!(!out.contains("recovery-7742"), "{out}");
        assert!(out.contains("arg = \"REDACTED\""), "{out}");
        assert!(out.contains("echo = \"REDACTED\""), "{out}");
    }

    #[test]
    fn overlapping_secrets_that_do_not_contain_each_other_are_each_hidden() {
        // In `both` the matches share the same bytes. Replacing either
        // secret first would leave part of the other visible (#689).
        let doc: Value = toml::from_str(
            "store_passphrase = \"alpha-bravo-charlie\"\n\
             recovery_passphrase = \"bravo-charlie-delta\"\n\
             a = \"x alpha-bravo-charlie y\"\n\
             b = \"x bravo-charlie-delta y\"\n\
             both = \"x alpha-bravo-charlie-delta y\"\n\
             shared = \"x bravo-charlie y\"\n",
        )
        .unwrap();
        let fields = vec![
            SecretField {
                path: "store_passphrase",
                kind: SecretKind::Whole,
            },
            SecretField {
                path: "recovery_passphrase",
                kind: SecretKind::Whole,
            },
        ];
        let out = render_document(doc, &fields, true).unwrap();
        assert!(!out.contains("alpha-bravo"), "{out}");
        assert!(!out.contains("charlie-delta"), "{out}");
        assert!(out.contains("a = \"REDACTED\""), "{out}");
        assert!(out.contains("b = \"REDACTED\""), "{out}");
        assert!(out.contains("both = \"REDACTED\""), "{out}");
        // The shared fragment is not itself a configured secret and stays.
        assert!(out.contains("shared = \"x bravo-charlie y\""), "{out}");
    }

    #[test]
    fn url_stays_readable_only_when_every_match_is_fully_masked() {
        // Repeated matches fully inside userinfo, query and fragment values.
        let secrets = ["éclair".to_owned()];
        assert_eq!(
            redact_string("https://user:éclair@h/?key=éclair&x=1#sig=éclair", &secrets),
            "https://REDACTED@h/?key=REDACTED&x=1#sig=REDACTED"
        );
        // This match starts before the masked value.
        assert_eq!(
            redact_string("https://h/?key=éclair", &["key=éclair".to_owned()]),
            REDACTED
        );
        // The second occurrence overlaps the first and extends into the host.
        assert_eq!(
            redact_string("https://demo@demo@demo/", &["demo@demo".to_owned()]),
            REDACTED
        );
    }

    #[test]
    fn short_secrets_are_redacted_by_equality_only() {
        let doc: Value = toml::from_str(
            "password = \"pw\"\n\
             other = \"pw\"\n\
             state_dir = \"/tmp/pwd\"\n",
        )
        .unwrap();
        let out = render_document(doc, &fields(), true).unwrap();
        assert!(out.contains("other = \"REDACTED\""), "{out}");
        assert!(out.contains("/tmp/pwd"), "{out}");
    }

    #[test]
    fn file_references_show_the_path_not_redacted() {
        let doc: Value = toml::from_str("password_file = \"/run/secrets/pw\"\n").unwrap();
        let out = render_document(doc, &fields(), true).unwrap();
        assert!(out.contains("password_file = \"/run/secrets/pw\""), "{out}");
    }

    #[test]
    fn no_redact_prints_values_verbatim() {
        let doc: Value = toml::from_str("password = \"hunter2-long\"\n").unwrap();
        let out = render_document(doc, &fields(), false).unwrap();
        assert!(out.contains("hunter2-long"), "{out}");
    }

    #[test]
    fn non_string_values_under_sensitive_keys_are_redacted() {
        let doc: Value =
            toml::from_str("api_key = 123456789\napi_keys = [\"a\", \"b\"]\n").unwrap();
        let out = render_document(doc, &fields(), true).unwrap();
        assert!(!out.contains("123456789"), "{out}");
        assert!(
            out.contains("api_keys = [\"REDACTED\", \"REDACTED\"]"),
            "{out}"
        );
    }

    // ---- parse errors ------------------------------------------------------

    /// A stand-in for `Config` with a field of each shape whose errors carry
    /// the offending value. Only ever deserialized, never read.
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    #[allow(dead_code)]
    struct Probe {
        list: Vec<String>,
        #[serde(default)]
        count: u32,
        #[serde(default)]
        mode: Option<ProbeMode>,
        #[serde(default)]
        letter: Option<char>,
    }

    #[derive(serde::Deserialize)]
    #[serde(rename_all = "lowercase")]
    enum ProbeMode {
        Sealed,
        Federated,
    }

    /// The sanitized error for `raw` read as a [`Probe`].
    fn probe_error(raw: &str) -> String {
        let Err(err) = toml::from_str::<Probe>(raw) else {
            panic!("parsed:\n{raw}");
        };
        sanitized_parse_error(raw, &err)
    }

    /// A `toml` error carrying exactly `message`, the way a deserializer
    /// reports one of its own.
    fn custom(message: &str) -> toml::de::Error {
        serde::de::Error::custom(message)
    }

    #[test]
    fn the_whole_value_is_cut_whatever_characters_it_holds() {
        // #638: a scrubber that looked for the closing quote stopped at a quote
        // inside the value and printed the rest of it. These are serde's real
        // messages for each value, so a change in their format fails here.
        for value in [
            "hunter2",
            "hun\"ter2",
            "hun`ter2",
            "hun'ter2",
            "\"hunter2\"",
            "`hunter2`",
            "hun\", expected ter2",
            "hun`, expected `ter2",
            "hun, there are no variants",
            "hun\nter2",
        ] {
            let toml_value = toml::Value::from(value);
            for (key, message) in [
                ("list", "invalid type, expected a sequence"),
                ("count", "invalid type, expected u32"),
                ("mode", "unknown variant, expected `sealed` or `federated`"),
                ("letter", "invalid value, expected a character"),
            ] {
                // `list` is the one mandatory field, so every other case
                // supplies it and fails on its own line.
                let (raw, line) = match key {
                    "list" => (format!("{key} = {toml_value}\n"), 1),
                    _ => (format!("list = []\n{key} = {toml_value}\n"), 2),
                };
                assert_eq!(
                    probe_error(&raw),
                    format!("line {line}, column {}: {message}", key.len() + 4),
                    "{raw}"
                );
            }
        }
        // A number is a value too.
        assert_eq!(
            probe_error("list = []\ncount = -20260101\n"),
            "line 2, column 9: invalid value, expected u32"
        );
    }

    #[test]
    fn a_value_bearing_message_with_nothing_after_the_value_keeps_only_its_kind() {
        for (message, kind) in [
            (
                "unknown variant `hunter2`, there are no variants",
                "unknown variant",
            ),
            // No `, expected ` of serde's own here, so this one is the value's.
            (
                "unknown variant `hun, expected ter2`, there are no variants",
                "unknown variant",
            ),
            ("invalid value: `hunter2`", "invalid value"),
        ] {
            assert_eq!(sanitized_parse_error("", &custom(message)), kind);
        }
    }

    #[test]
    fn errors_that_name_only_keys_are_kept() {
        assert_eq!(
            probe_error("lst = []\n"),
            "line 1, column 1: unknown field `lst`, expected one of \
             `list`, `count`, `mode`, `letter`"
        );
        let missing = probe_error("count = 1\n");
        assert!(missing.ends_with("missing field `list`"), "{missing}");
    }

    #[test]
    fn the_parsers_own_error_is_kept_and_carries_no_value() {
        for raw in [
            // An unterminated string, an unquoted one, an unclosed list.
            "list = \"hunter2\n",
            "list = hunter2\n",
            "list = [\"hunter2\"\n",
            "list = 'hunter2' 'hunter2'\n",
            "list = [\"hunter2\" \"hunter2\"]\n",
            // A key defined twice names the key.
            "count = 1\ncount = 'hunter2'\n",
        ] {
            let parser_error = toml::from_str::<Value>(raw).unwrap_err();
            let sanitized = probe_error(raw);
            assert!(sanitized.starts_with("line "), "{sanitized}");
            assert!(sanitized.ends_with(parser_error.message()), "{sanitized}");
            assert!(!sanitized.contains("hunter2"), "{sanitized}");
        }
    }

    #[test]
    fn a_message_of_unknown_shape_is_kept_only_if_it_quotes_nothing() {
        assert_eq!(
            sanitized_parse_error("", &custom("wanted string or table")),
            "wanted string or table"
        );
        for message in [
            "no good: `hunter2`",
            "no good: \"hunter2\"",
            "no good: 'hunter2'",
        ] {
            assert_eq!(sanitized_parse_error("", &custom(message)), OPAQUE);
            // Nor does it pass as the parser's own error just because the file
            // is not valid TOML: the parser said something else.
            assert!(toml::from_str::<Value>("list = hunter2\n").is_err());
            assert_eq!(
                sanitized_parse_error("list = hunter2\n", &custom(message)),
                OPAQUE
            );
        }
    }

    #[test]
    fn line_column_is_one_based() {
        assert_eq!(line_column("a = 1\nbb = 2\n", 0), (1, 1));
        assert_eq!(line_column("a = 1\nbb = 2\n", 9), (2, 4));
    }

    // ---- *_file ------------------------------------------------------------

    /// `contents` at `secret` in a scratch directory of its own, which is
    /// removed when the returned guard drops.
    fn secret_file(contents: &[u8], mode: u32) -> (Scratch, PathBuf) {
        let dir = Scratch::new("safehoused-secrets-test");
        let path = dir.write("secret", contents, mode);
        (dir, path)
    }

    #[test]
    fn secret_file_is_read_with_one_trailing_newline_stripped() {
        let (_d, path) = secret_file(b"s3cret\n", 0o600);
        assert_eq!(read_secret_file("password", &path).unwrap(), "s3cret");
        let (_d, path) = secret_file(b"s3cret\r\n", 0o600);
        assert_eq!(read_secret_file("password", &path).unwrap(), "s3cret");
        // Only ONE newline is stripped; no newline at all is fine too.
        let (_d, path) = secret_file(b"s3cret\n\n", 0o600);
        assert_eq!(read_secret_file("password", &path).unwrap(), "s3cret\n");
        let (_d, path) = secret_file(b"s3cret", 0o400);
        assert_eq!(read_secret_file("password", &path).unwrap(), "s3cret");
    }

    #[test]
    fn an_empty_secret_file_is_an_error() {
        let (_d, path) = secret_file(b"\n", 0o600);
        let err = read_secret_file("password", &path).unwrap_err();
        assert!(
            err.contains("password_file") && err.contains("empty"),
            "{err}"
        );
    }

    #[test]
    fn a_missing_secret_file_names_the_field_and_the_file() {
        let err = read_secret_file("store_passphrase", Path::new("/nonexistent/sp")).unwrap_err();
        assert!(err.contains("store_passphrase_file"), "{err}");
        assert!(err.contains("/nonexistent/sp"), "{err}");
    }

    #[test]
    fn a_group_or_world_readable_secret_file_is_refused_without_echoing_it() {
        for mode in [0o640, 0o604, 0o644] {
            let (_d, path) = secret_file(b"do-not-print-me\n", mode);
            let err = read_secret_file("recovery_passphrase", &path).unwrap_err();
            assert!(err.contains("chmod 600"), "{err}");
            assert!(!err.contains("do-not-print-me"), "{err}");
        }
    }

    #[test]
    fn resolve_secret_pairs() {
        let base = Path::new("/");
        let (_d, path) = secret_file(b"from-file\n", 0o600);
        // literal only
        assert_eq!(
            resolve_secret("password", Some("lit"), None, base).unwrap(),
            Some("lit".to_owned())
        );
        // file only
        assert_eq!(
            resolve_secret("password", None, Some(&path), base).unwrap(),
            Some("from-file".to_owned())
        );
        // both: error naming the field, never the value
        let err = resolve_secret("password", Some("lit-value"), Some(&path), base).unwrap_err();
        assert!(
            err.contains("`password`") && err.contains("`password_file`"),
            "{err}"
        );
        assert!(
            !err.contains("lit-value") && !err.contains("from-file"),
            "{err}"
        );
        // neither: optional resolves to None, mandatory is an error
        assert_eq!(resolve_secret("password", None, None, base).unwrap(), None);
        let err = require_secret("password", None, None, base).unwrap_err();
        assert!(err.contains("password_file"), "{err}");
    }

    #[test]
    fn a_relative_secret_file_resolves_against_the_config_dir() {
        let (dir, _path) = secret_file(b"rel\n", 0o600);
        assert_eq!(
            resolve_secret("password", None, Some(Path::new("secret")), dir.path()).unwrap(),
            Some("rel".to_owned())
        );
        assert_eq!(config_dir(Path::new("config.toml")), PathBuf::from("."));
        assert_eq!(
            config_dir(Path::new("/etc/s/config.toml")),
            PathBuf::from("/etc/s")
        );
    }
}
