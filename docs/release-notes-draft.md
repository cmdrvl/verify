# Release notes: draft

## Before you upgrade from 0.7.6

**Some runs and files that 0.7.6 accepted will now fail or be refused.** Check these:

### Rule files with a repeated key

**A rule file that compiled before can now be refused.** 0.7.6 accepted a dataset name declared twice (in YAML or JSON), an operator written twice in one test, or `column` written twice in one reference, and **silently kept the last value**. For example, `gt 0` followed by `gt 100` in one test compiled as only `gt 100`, so part of what the author wrote was never checked.

`compile` and the one-step command now refuse these files with `E_BAD_AUTHORING`, naming the repeated key with its line and column.

**To fix a file, remove the repeated key** and keep the value you meant. Keeping the last one gives what 0.7.6 compiled; if you meant both conditions in one test, combine them with `and`. (0.7.6 already refused a repeated key in `compare` and a repeated rule field.)

### Locks (`run` and `ground`)

**Every candidate lock member must now agree with its input.** With 0.7.6, two locks that each listed `loans.csv` let December and November files be exchanged and still pass.

- Two per-period locks like that, passed together, now refuse **even correct files**. To lock two periods, make one lock over the folder that holds both, and bind the paths as the lock writes them.
- Member paths with a backslash, surrounding spaces or a trailing `/` no longer match the plain name.

### `ground` claims

Claims that 0.7.6 passed and that no longer pass include:

- a quote that cuts a number, a word or a currency marker;
- a unit the document does not state, including a bare `$` claimed as `USD`;
- a lone `M`;
- a quote holding two numbers;
- a figure in parentheses claimed as positive;
- a number without its own scale word in a document that declares a scale;
- `5 thousand millions` claimed as 5 thousands;
- a number before `Milliarde`, `millón`, `milhão`, `milhao` or `thousandth` claimed without that magnitude: `1 Milliarde` passed as 1 `units`;
- accented scale words in capitals: `5 MILLÓN`, `5 MILHÃO`, `5 BILLÓN` and `5 MILHÕES` passed as 5 `units`.

### Keys in rules that compare two bindings

Keys are matched exactly. 0.7.6 joined key 9007199254740993 to 9007199254740992. **A floating-point key of 2^53 (9007199254740992) or more now matches only another floating-point key**, never an integer or decimal one, because it may already be rounded. Such runs are now `E_KEY_UNMATCHED`.

### `.nan`, `.inf` and `--key`

- `.nan` and `.inf` in a rule file are refused. 0.7.6 turned them into `null`, so a rule could pass rows it should have failed. Recompile any artifact that 0.7.6 compiled from such a file.
- A one-step `--key` that disagrees with the authored `key_fields` is now `E_KEY_CONFLICT`.

### `compile --schema`

It now prints the compiled artifact's schema. 0.7.6 printed the report schema there.

## New: billions and trillions in `ground`

Claims can be made in billions and trillions, and matched across scales: `$1.3 billion` passes as 1.3 `billions` or 1300 `millions`.

**Scale words assume the English short scale:** a billion is a thousand million and a trillion a million millions, in any letter case, including title case such as `$1.3 Billion`. A document that also uses `milliard`, `Milliarde`, `Milliarden`, `Billionen`, `billones` or `billón` cannot pass a billion claim.

**Known gap:** `verify` does not detect a document's language. German `1 Billion` means a million millions. In a document with none of the words above it is read as a thousand million, so a claim of 1 `billions` **passes**, a thousand times less than the text says. Check scales yourself in documents that are not English.

A lone `B` is not accepted, and `tn` counts as trillions only next to a currency.

## Other fixes

- Very large or very fine `DECIMAL` values no longer make `verify` abort without a report.
- `ground --schema` and `compile --input-schema` describe the files you write. `--schema` and `--describe` work before or after `ground` and `compile`.

## Performance

An optimized x86_64 macOS build of `main` at `a7f4d72` was measured against 0.7.6, taking the median of alternating runs. The inputs were synthetic and there was one machine.

**`ground` was about 14-15% slower, and used less memory,** in three cases (3 runs each):

| Document | Claims | 0.7.6 | New build |
|---|---|---|---|
| 1 MB | 20 | 6.7 s | 7.7 s |
| 1 MB | 200 | 58 s | 66 s |
| 4 MB | 200 | 221 s | 255 s |

`ground` already takes this long on large documents in 0.7.6; that is tracked as a separate open issue.

**`run`** with 3 rules on a 1,000,000-row CSV file and a 300,000-row JSON Lines file, with and without a lock (5 runs each), showed overlapping timing ranges and about the same peak memory.

## Known limit

**A second magnitude word is recognised in English only.** `5 thousand millones` passes a claim of 5 `thousands`, as do the same words with `MILLONES`, `milliards` or `Millionen`; 0.7.6 passes these too. The English `5 thousand millions` **now fails** that claim, where 0.7.6 passed it. `5 mil millones` fails in both, now with a different error code (`E_NUMBER_UNBOUND` instead of `E_SCALE_MISMATCH`).

## Known issues

These are still open. **Wrong results come first.**

Wrong PASS or wrong verdict:

- **JSON Lines text read as a date or special value.** Two different strings, `Infinity` and `infinity`, in two files compare equal.
- **CSV values guessed as numbers or dates.** Two different 20-digit integers in two files compare equal, and so do `Infinity` and `infinity`. Month/day/year dates can be read day first. Take a rule saying that **no** date is after 31 March 2024: it lists the dates after that day and must find none. Over `10/01/2024` and `11/01/2024` it **passes**, although read month first, as October and November, both are after that day. Adding `10/15/2024` to the file makes the same rule fail.
- **A CSV date column that loads as text is compared as text.** A column with one impossible date (`01/15/2025` and `02/30/2024`) loads as text, and so does a column of timestamps without seconds (`01/15/2025 10:00` and `03/01/2024 11:00`). A `query_zero_rows` rule listing the rows after `'12/31/2024'` (for the timestamps, `'12/31/2024 23:59'`) then finds none and **passes**, although one row is in 2025: as text, `01/15/2025` comes before `12/31/2024`. Only `query_zero_rows` rules were run for this.
- **`sum` depends on row order and rounds.** The rows 1e16, 1, -1e16 give a different verdict from 1e16, -1e16, 1. A sum of 0.1 and 0.2 counts as greater than 0.3, and 100.10 + 200.20 + 300.30 does not equal 600.6.
- **Large numbers and decimals are rounded.** 9007199254740993 equals 9007199254740992, and so does the sum of 9007199254740992 and 1. A `foreign_key` on the decimal 12345678901234567.88 resolves to 12345678901234567.89. The other way round, `unique` reports those two decimals as duplicates.
- **`foreign_key` compares numbers by how they are written.** 1.0 does not resolve to 1, 2 does not resolve to 2.0, and -0.0 does not resolve to 0.0.
- **`--key` is not checked** when the rule file declares no `key_fields`: a one-step run with `--key` naming a missing column, or with an empty `--key=`, passes.
- **Rule files drop fields silently.** A `not_null` rule that also declares `compare`, `query` or `expr` compiles without them and without an error.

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

## How this was checked

Behaviour changes and known issues were run with made-up data on release 0.7.6 and on a debug build of this code, on macOS x86_64. A second, independent rerun of 61 behaviour and known-issue cases used an optimized x86_64 macOS build of `a7f4d72`: 58 gave output identical to 0.7.6, and the 3 that differ are the repeated-key refusal and the two scale-word controls. Apart from that rerun and the performance measurements, the checks were not repeated on an optimized build. Other platforms were not checked, and the known issues use the smallest example of each, not every variant.

---

*Draft note, remove before publishing: no version has been chosen. Delete this file once the text is in the release.*
