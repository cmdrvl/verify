# Release notes: draft

Draft for the release after `verify` 0.7.6. No version has been chosen. This file describes `main`; delete it once the text is in the release.

**Held for review, not yet described below:** `compile` now refuses some authoring with a repeated key (bd-9nu).

## Summary

This release stops `verify` passing a number of things it should not: unsupported `ground` claims, files exchanged between two locks, keys joined to a neighbouring key, and rules that `.nan`, `.inf` or a conflicting `--key` had silently changed. **Some runs that passed with 0.7.6 will now fail or refuse.** It also adds billion and trillion claims to `ground`.

## Billions and trillions in `ground`

Claims can be made in billions and trillions, and matched across scales: `$1.3 billion` passes as 1.3 `billions` or 1300 `millions`.

**Scale words assume the English short scale:** a billion is a thousand million and a trillion a million millions, in any letter case, including title case such as `$1.3 Billion`. A document that also uses `milliard`, `Milliarde`, `Milliarden`, `Billionen`, `billones` or `billón` cannot pass a billion claim.

**Known gap:** `verify` does not detect a document's language. German `1 Billion` means a million millions. In a document with none of the words above it is read as a thousand million, so a claim of 1 `billions` **passes**, a thousand times less than the text says. Check scales yourself in documents that are not English.

A lone `B` is not accepted, and `tn` counts as trillions only next to a currency.

## Scale words that no longer slip through

- A number before `Milliarde`, `millón`, `milhão`, `milhao` or `thousandth` could pass as a plain number: `1 Milliarde` passed a claim of 1 `units`. It no longer does.
- The same was true of accented scale words in capitals: `5 MILLÓN`, `5 MILHÃO`, `5 BILLÓN` and `5 MILHÕES` passed as 5 `units`. They no longer do.

## What may now fail or refuse

`ground` claims that 0.7.6 passed and that no longer pass include: a quote that cuts a number, a word or a currency marker; a unit the document does not state, including a bare `$` claimed as `USD`; a lone `M`; a quote holding two numbers; a figure in parentheses claimed as positive; a number without its own scale word in a document that declares a scale; and `5 thousand millions` claimed as 5 thousands.

**Locks (`run` and `ground`).** Every candidate lock member must agree with its input. With 0.7.6, two locks that each listed `loans.csv` let December and November files be exchanged and still pass. Two per-period locks like that, passed together, now refuse **even correct files**. To lock two periods, make one lock over the folder that holds both and bind the paths as the lock writes them. Member paths with a backslash, surrounding spaces or a trailing `/` no longer match the plain name.

**Keys in rules that compare two bindings** are matched exactly. 0.7.6 joined key 9007199254740993 to 9007199254740992. A floating-point key of 2^53 (9007199254740992) or more now matches only another floating-point key, never an integer or decimal one, because it may already be rounded. Such runs are now `E_KEY_UNMATCHED`.

**Authoring.** `.nan` and `.inf` are refused. 0.7.6 turned them into `null`, so a rule could pass rows it should have failed. Recompile artifacts that 0.7.6 compiled from such sources.

**One-step `--key`** that disagrees with the authored `key_fields` is now `E_KEY_CONFLICT`.

## Other fixes

- Very large or very fine `DECIMAL` values no longer make `verify` abort without a report.
- `ground --schema` and `compile --input-schema` describe the files you write. `compile --schema` now prints the compiled artifact's schema instead of the report schema. `--schema` and `--describe` work before or after `ground` and `compile`.

## Known limit

A second magnitude word is recognised in English only. `5 thousand millones` passes a claim of 5 `thousands`.

## Known issues

Each of these was reproduced on this release's code with made-up data. **Wrong results come first.**

Wrong PASS or wrong verdict:

- **JSON Lines text read as a date or special value.** Two different strings, `Infinity` and `infinity`, in two files compare equal.
- **CSV values guessed as numbers or dates.** Two different 20-digit integers in two files compare equal, and so do `Infinity` and `infinity`. Month/day/year dates can be read day first: `10/01/2024` and `11/01/2024` pass a check for dates after 31 March 2024, and adding `10/15/2024` makes the same check fail.
- **`sum` depends on row order and rounds.** The rows 1e16, 1, -1e16 give a different verdict from 1e16, -1e16, 1. A sum of 0.1 and 0.2 counts as greater than 0.3, and 100.10 + 200.20 + 300.30 does not equal 600.6.
- **Large numbers and decimals are rounded.** 9007199254740993 equals 9007199254740992, and so does the sum of 9007199254740992 and 1. A `foreign_key` on the decimal 12345678901234567.88 resolves to 12345678901234567.89. The other way round, `unique` reports those two decimals as duplicates.
- **`foreign_key` compares numbers by how they are written.** 1.0 does not resolve to 1, 2 does not resolve to 2.0, and -0.0 does not resolve to 0.0.
- **`--key` is not checked** when the authoring declares no `key_fields`: a one-step run with `--key` naming a missing column, or with an empty `--key=`, passes.
- **Authoring drops fields silently.** A `not_null` rule that also declares `compare`, `query` or `expr` compiles without them and without an error.

Privacy:

- **A default report can give away hidden values.** It prints plain hashes of bound files and, for `ground`, of the claims file; lock refusals also print the hash the lock expects. When the unknown part has few possible values, someone holding the report can try them all until a hash matches. In a test with one hidden amount out of 100,000 possibilities, this recovered the amount, and the locked version's amount. Do not share reports about small inputs with anyone who should not see the data.

Refused or reported late, though valid or detectable:

- A JSON Lines string such as `Infinity` compared with its own text is refused (`E_SQL_ERROR`).
- A binding-qualified `is_null` over a date column is refused (`E_BAD_EXPR`), where the single-binding rule passes.
- Comparing a null text value with a number fails in a single-binding rule but is refused (`E_BAD_EXPR`) in a binding-qualified one. With no rows, the first passes and the second is still refused.
- An all-null JSON Lines column is refused (`E_FORMAT_DETECT`).
- JSON and JSON Lines integers above 9223372036854775807 are refused (`E_IO`).
- Key columns holding values on both sides of 9223372036854775807 are refused (JSON Lines `E_IO`, CSV `E_KEY_AMBIGUOUS`).
- A binding name with a dot, such as `public.loans`, fails with `E_SQL_ERROR`.
- A query using `IS DISTINCT FROM 'text'` is refused as if it read a file. Putting the text in parentheses is the known way round it.
- `verify validate` answers valid for aggregate comparisons such as `{"ne": "x"}`, `{"ne": null}`, a negative tolerance, a tolerance on `gt`, or an empty comparison.
- `verify run` reports a `sum` over a text column as `E_BAD_CONSTRAINTS`.
