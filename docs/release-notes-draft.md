# verify 0.9.0

This release fixes false `PASS` results and two ways a report could give away hidden data. It is stricter than 0.8.0.

## Before you upgrade from 0.8.0

### Content hashes leave default output

- **`content_hash` is gone from default output** of `run`, the one-step command and `ground`, and so are the `constraint_hash` of a `ground` report and the hashes in an `E_INPUT_DRIFT` refusal. With `VERIFY_REDACTION_KEY` set (at least 16 bytes) each is shown as `redacted:hmac-sha256:<32 hex>`. `--explicit` prints the plain hashes.
- **Anything that reads these fields must change.** It can pass `--explicit`, which also prints the raw values of failing rows, or set a key and compare markers.
- **Upgrade `pack` to 0.8.0 or later first.** `pack` 0.7.2 finds a pack of a default `ground` report `INVALID`.
- **Library users:** `VerifyReport.constraint_hash` and `BindingReport.content_hash` are now `Option<String>`.

### A refused lock is no longer quoted

Default output no longer repeats an unsupported recorded digest (`md5:`, `sha1:`, no prefix) or document text from a lock that does not parse. `--explicit` shows what 0.8.0 showed.

### Some runs that 0.8.0 passed are now refused

Mostly `E_UNRELIABLE_COLUMN`, given only where a run would pass and a rule depends on the column. The message says what to change. A `FAIL` stays a `FAIL`.

- **CSV and workbook values guessed wrongly:** ambiguous or unreadable dates, numbers with more digits than can be kept, `NaN` and `Infinity`, times finer than a microsecond.
- **CSV text columns:** one that looks like dates, or any text column a predicate, `min` or `max` orders. A column in one fixed-width year-first shape such as `YYYY-MM-DD` is exempt when compared with that same shape. **One empty cell is enough to make a column text.** Some correct rules are refused.
- **Long numbers in JSON, JSON Lines and Parquet `DECIMAL`** that loading would round, such as `0.1000000000000000000001`.
- **`sum` and `avg`** over a fraction-form number of magnitude 2^53 or more.
- **An integer compared with a fraction-form number** of magnitude 2^53 or more that it rounds to (`E_BAD_EXPR`; `E_BAD_CONSTRAINTS` for an aggregate threshold in `run`).
- **One-step `--key`** naming a missing column (`E_FIELD_NOT_FOUND`), or empty (`E_BAD_CONSTRAINTS`), where the rules declare no `key_fields`.

### Verdicts that change

- **Numbers compare exactly.** On 0.8.0, `9007199254740993` equalled `9007199254740992`.
- **`sum` and `avg` are exact** and no longer depend on row order. `0.1 + 0.2` equals `0.3`.
- **`unique` and `foreign_key` match equal numbers:** `1.0` resolves against `1`, and `0.0` and `-0.0` are one value. Below 2^53 only; above it an integer and a fraction stay distinct.
- **JSON and JSON Lines text is compared as written,** so `Infinity` and `infinity` differ. Query rules over such columns must now pass on both readings.

[README](https://github.com/cmdrvl/verify/blob/v0.9.0/README.md) has the full behaviour changes, with examples.

## Also fixed

- JSON and JSON Lines integers up to 18446744073709551615 now load. 0.8.0 refused them above 9223372036854775807.

## Known issues

These are still open. **Wrong results come first.**

Can still pass although the rule is false:

- **A long number written in the rules** is rounded when the rules are read: `eq 0.1000000000000000000001` passes over `0.1`.
- **`key_fields` in the rules naming a column the data lacks** can pass when no rule needs a key.
- **Rule files drop fields silently:** a `not_null` rule that also declares `compare` compiles without it.
- **`ground`:** a claim in thousands passes against `5 thousand millones`; a second scale word is recognised in English only.
- **Dates:** query rules that compare text dates written two ways, date layouts `verify` does not recognise, and some day/month orders. See "Still passes" and "Known limits" in the README.
- **JSON strings:** a few rule shapes keep the typed reading, so two spellings can still compare equal. See "Still passes, although the text differs".
- **Not checked for rounding:** `DECIMAL` values nested in Parquet lists or structs, and numbers an embedding caller has already read.
- **A file that changes while it is read** might make the report and a SHA-256 lock name data that was not checked. This has not been reproduced.

Refused or reported late, though valid or detectable:

- A numeric CSV column with one empty cell loads as text.
- A binding-qualified rule refuses `is_null` over a date column, and decides by column type where a single-binding rule decides by value.
- An all-null JSON or JSON Lines column is refused.
- Key columns holding values on both sides of 9223372036854775807 are refused.
- A binding name with a dot, such as `public.loans`, fails with `E_SQL_ERROR`.
- A query using `IS DISTINCT FROM 'text'` is refused as if it read a file.
- `verify validate` answers valid for some comparisons that can only refuse at run.
- `ground` is slow on large documents with many claims.

## How this was checked

Each fix has tests, and the release tag is pushed only after CI passes on its commit. Local runs were on macOS x86_64 with made-up data, mostly debug builds. The first three known issues were rerun on a debug build of `fe80fb6`; the others come from the issue tracker and were not rerun. Performance was not measured again. The fixes had no independent second reviewer in this final round.
