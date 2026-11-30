//! A default report does not quote a lock file back (bd-4iv). A lock may record an unkeyed
//! hash of the very file being checked, in a form `verify` refuses, and a refusal that quotes
//! it publishes that hash.
//!
//! Without `--explicit`, an unsupported recorded digest is omitted, or shown as
//! `redacted:hmac-sha256:<32 hex>` when `VERIFY_REDACTION_KEY` is set, and a parse error
//! keeps its line and column but no text from the lock. `--explicit` prints what it did
//! before. Expected markers are computed here from SHA-256 alone, not by the code under test.

use std::{fs, path::Path, process::Command};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::TempDir;

const KEY: &str = "0123456789abcdef";
const BODY: &str = "id,amount\nr0,48213\n";
/// Stands for any digest of `BODY`; no output may hold it unless `--explicit` is given.
const SECRET: &str = "597cdafd5c4301194ea07d987a613704";
const WITHHELD: &str = "details withheld, as they may quote the lock; --explicit shows them";

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// HMAC-SHA256 (RFC 2104) from SHA-256 alone, over the canonical JSON text, cut to 32 digits.
fn marker(text: &str) -> String {
    let mut block = [0_u8; 64];
    block[..KEY.len()].copy_from_slice(KEY.as_bytes());
    let pad = |with: u8| block.iter().map(|byte| byte ^ with).collect::<Vec<u8>>();
    let canonical = serde_json::to_string(text).expect("a string serializes");
    let inner = Sha256::digest([pad(0x36), canonical.into_bytes()].concat());
    let mac = hex(&Sha256::digest([pad(0x5c), inner.to_vec()].concat()));
    format!("redacted:hmac-sha256:{}", &mac[..32])
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Surface {
    Run,
    OneStep,
    Ground,
}

struct Ran {
    exit: Option<i32>,
    output: String,
}

impl Ran {
    fn refusal(&self) -> Value {
        let report: Value = serde_json::from_str(&self.output)
            .unwrap_or_else(|error| panic!("{error}: {}", self.output));
        report["refusal"].clone()
    }

    fn detail(&self) -> String {
        self.refusal()["detail"]["detail"]
            .as_str()
            .unwrap_or_else(|| panic!("no detail text: {}", self.output))
            .to_owned()
    }
}

/// Check the file `input` (holding `BODY`) against `lock`, given as the lock file's text.
fn check(surface: Surface, input: &str, lock: &str, key: Option<&str>, flags: &[&str]) -> Ran {
    let work = TempDir::new().expect("temporary directory");
    let work = work.path();
    let write = |name: &str, text: &str| fs::write(work.join(name), text).expect("test file");
    write(input, BODY);
    write("x.lock", lock);
    write(
        "rules.yaml",
        "constraint_set_id: tests.lock_errors\nbindings:\n  input: {key_fields: [id]}\nrules:\n  - {id: PRESENT, severity: error, binding: input, op: not_null, columns: [amount]}\n",
    );
    write(
        "claims.jsonl",
        "{\"claim_id\":\"c1\",\"source\":\"input\",\"quote\":\"amount\"}\n",
    );
    let compiled = command(work)
        .args(["compile", "rules.yaml", "--out", "c.json"])
        .output()
        .expect("compile runs");
    assert!(compiled.status.success(), "{compiled:?}");

    let bind = format!("input={input}");
    let mut arguments = match surface {
        Surface::Run => vec!["run", "c.json", "--bind", &bind],
        Surface::OneStep => vec![input, "--rules", "rules.yaml"],
        Surface::Ground => vec!["ground", "claims.jsonl", "--bind", &bind],
    };
    arguments.extend(["--lock", "x.lock", "--no-witness"]);
    arguments.extend_from_slice(flags);
    let mut command = command(work);
    command.args(arguments);
    if let Some(key) = key {
        command.env("VERIFY_REDACTION_KEY", key);
    }
    let output = command.output().expect("verify runs");
    Ran {
        exit: output.status.code(),
        output: format!(
            "{}{}",
            String::from_utf8(output.stdout).expect("UTF-8"),
            String::from_utf8(output.stderr).expect("UTF-8")
        ),
    }
}

fn command(work: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_verify"));
    command
        .current_dir(work)
        .env("HOME", work)
        .env_remove("VERIFY_REDACTION_KEY");
    command
}

fn lock_with(member: &str, hash: &str) -> String {
    json!({"version": "lock.v0", "members": [{"path": member, "bytes_hash": hash}]}).to_string()
}

fn unsupported(quoted: &str, member: &str) -> String {
    format!("unsupported hash algorithm{quoted} for member {member}; expected sha256: or blake3:")
}

#[test]
fn an_unsupported_recorded_digest_is_omitted_keyed_or_explicit() {
    for value in [
        format!("md5:{SECRET}"),
        format!("sha1:{SECRET}"),
        format!("SHA256:{SECRET}"),
        SECRET.to_owned(),
    ] {
        let lock = lock_with("loans.csv", &value);
        for surface in [Surface::Run, Surface::OneStep] {
            for (key, flags, quoted) in [
                (None, vec![], String::new()),
                (Some(KEY), vec![], format!(" in '{}'", marker(&value))),
                (None, vec!["--explicit"], format!(" in '{value}'")),
                (Some(KEY), vec!["--explicit"], format!(" in '{value}'")),
            ] {
                let explicit = flags.contains(&"--explicit");
                let expected = unsupported(&quoted, "loans.csv");

                let human = check(surface, "loans.csv", &lock, key, &flags);
                assert_eq!(human.exit, Some(2), "{}", human.output);
                assert!(human.output.contains(&expected), "{}", human.output);
                assert_eq!(human.output.contains(SECRET), explicit, "{}", human.output);

                let mut flags = flags;
                flags.push("--json");
                let ran = check(surface, "loans.csv", &lock, key, &flags);
                assert_eq!(ran.exit, Some(2), "{}", ran.output);
                assert_eq!(ran.refusal()["code"], "E_IO");
                assert_eq!(ran.detail(), expected, "{surface:?}");
                assert_eq!(
                    ran.refusal()["message"],
                    format!("invalid lock file x.lock: {expected}")
                );
                assert_eq!(ran.output.contains(SECRET), explicit, "{}", ran.output);
            }
        }
        let short = check(Surface::Run, "loans.csv", &lock, Some("short"), &["--json"]);
        assert_eq!(short.refusal()["code"], "E_REDACTION_KEY");
        assert!(!short.output.contains(SECRET), "{}", short.output);
    }
}

/// The refusal is read by its wording. When that is ambiguous, none of it is printed.
#[test]
fn the_delimiter_in_a_member_path_or_a_value_withholds_the_whole_detail() {
    let odd_name = "a' for member b.csv";
    for (input, value) in [
        (odd_name, format!("md5:{SECRET}")),
        ("loans.csv", format!("md5:' for member {SECRET}")),
        (odd_name, format!("' for member {SECRET}")),
    ] {
        for key in [None, Some(KEY)] {
            let lock = lock_with(input, &value);
            let ran = check(Surface::Run, input, &lock, key, &["--json"]);
            assert_eq!(ran.exit, Some(2), "{}", ran.output);
            assert_eq!(ran.detail(), WITHHELD);
            assert!(!ran.output.contains(SECRET), "{}", ran.output);
            let human = check(Surface::Run, input, &lock, key, &[]);
            assert!(!human.output.contains(SECRET), "{}", human.output);
        }
    }
}

#[test]
fn a_parse_error_keeps_its_position_and_no_text_from_the_lock() {
    let text = format!("md5:{SECRET}");
    // Each holds `SECRET`, or a number, where the parser expects something else.
    let locks = [
        json!({"version": "lock.v0", "members": text}).to_string(),
        json!({"version": "lock.v0", "members": [text]}).to_string(),
        json!({"version": "lock.v0", "members": format!("{text} at line 7 column 7")}).to_string(),
        json!({"version": "lock.v0", "members": [{"path": "loans.csv", "bytes_hash": 48213}]})
            .to_string(),
    ];
    for lock in &locks {
        for surface in [Surface::Run, Surface::OneStep, Surface::Ground] {
            let explicit = check(surface, "loans.csv", lock, None, &["--json", "--explicit"]);
            let full = explicit.detail();
            assert!(full.contains(SECRET) || full.contains("48213"), "{full}");
            let position = &full[full.rfind(" at line ").expect("a position")..];
            let prefix = if surface == Surface::Ground {
                "invalid JSON: "
            } else {
                ""
            };
            let expected = format!("{prefix}invalid type{position} ({WITHHELD})");
            for key in [None, Some(KEY)] {
                let ran = check(surface, "loans.csv", lock, key, &["--json"]);
                assert_eq!(ran.exit, Some(2), "{}", ran.output);
                assert_eq!(ran.detail(), expected, "{surface:?} {lock}");
                let human = check(surface, "loans.csv", lock, key, &[]);
                for output in [&ran.output, &human.output] {
                    assert!(!output.contains(SECRET), "{output}");
                    assert!(!output.contains("48213"), "{output}");
                }
            }
        }
    }
}

/// Messages made of fixed words and a position are printed as before.
#[test]
fn a_parse_error_that_quotes_nothing_is_unchanged() {
    for (lock, detail) in [
        ("{", "EOF while parsing an object at line 1 column 1"),
        (
            "{\"version\": \"lock.v0\"}",
            "missing field `members` at line 1 column 22",
        ),
        ("nope", "expected ident at line 1 column 2"),
    ] {
        let ran = check(Surface::Run, "loans.csv", lock, None, &["--json"]);
        assert_eq!(ran.detail(), detail);
        let ran = check(Surface::Ground, "loans.csv", lock, None, &["--json"]);
        assert_eq!(ran.detail(), format!("invalid JSON: {detail}"));
    }
}

#[test]
fn a_lock_version_is_quoted_only_when_it_is_a_version_name() {
    let released = "unsupported lock version: expected lock.v0 (or deprecated lock.input.v1)";
    for (version, shown) in [
        ("lock.v9", true),
        ("lock.input.v99", true),
        (&format!("md5:{SECRET}"), false),
        (&format!("lock.v{SECRET}"), false),
    ] {
        let lock = json!({"version": version, "members": []}).to_string();
        let run = check(Surface::Run, "loans.csv", &lock, None, &["--json"]);
        let ground = check(Surface::Ground, "loans.csv", &lock, None, &["--json"]);
        if shown {
            assert_eq!(run.detail(), format!("{released}, got {version}"));
            assert_eq!(
                ground.detail(),
                format!("unsupported version {version}; expected lock.v0")
            );
        } else {
            assert_eq!(run.detail(), format!("{released} ({WITHHELD})"));
            assert_eq!(
                ground.detail(),
                format!("unsupported version; expected lock.v0 ({WITHHELD})")
            );
            assert!(!run.output.contains(SECRET), "{}", run.output);
            assert!(!ground.output.contains(SECRET), "{}", ground.output);
        }
        let explicit = check(
            Surface::Run,
            "loans.csv",
            &lock,
            None,
            &["--json", "--explicit"],
        );
        assert_eq!(explicit.detail(), format!("{released}, got {version}"));
    }
}

/// These name only a member's path, and are printed as before.
#[test]
fn member_messages_are_unchanged() {
    let no_hash = json!({"version": "lock.v0", "members": [{"path": "loans.csv"}]}).to_string();
    let run = check(Surface::Run, "loans.csv", &no_hash, None, &["--json"]);
    assert_eq!(run.detail(), "member loans.csv has no bytes_hash");
    let ground = check(Surface::Ground, "loans.csv", &no_hash, None, &["--json"]);
    assert_eq!(ground.detail(), "member loans.csv has no bytes_hash");
    let md5 = lock_with("loans.csv", &format!("md5:{SECRET}"));
    let ground = check(Surface::Ground, "loans.csv", &md5, None, &["--json"]);
    assert_eq!(
        ground.detail(),
        "member loans.csv has unsupported bytes_hash prefix"
    );
}
