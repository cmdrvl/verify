# verify 0.9.2

`verify ground` now reads multiples such as `0.82x`, takes its claims from standard input, and can fail one unusable claim without refusing the whole batch. Nothing changes unless you use the new option or a claim quotes a multiple.

## Before you upgrade from 0.9.1

### `ground` can pass claims that 0.9.1 refused

A number with a lower-case `x` run into it (`0.82x`, `5.0x`, `2.4x`) is now a plain number. Claim it with `scale` `units` and no `unit`, and keep the `x` in the quote. 0.9.1 failed these with `E_NUMBER_NOT_IN_SPAN`.

The `x` is not read for meaning. `10x Genomics` passes a claim of 10 `units`, and so does either number of `4x 4` written with a space. These stay refused: `0xFF`, `4x4`, `5X`, `5xl`, `$5x`, a dashed range such as `4x-5x`, and an `x` followed by a scale word, percent sign or currency. A stated scale (`in thousands`) still reaches a multiple. `unit` values `x` and `times` cannot be established.

## New

- **Claims on standard input.** `verify ground - --bind NAME=DOCUMENT --lock LOCKFILE` reads the claims from standard input. The report is the one the same bytes in a file give. Unless `--no-witness` is set, the witness record names the input `-` and keeps the SHA-256 of what was read.
- **`--isolate-claims`.** By default, a quote that occurs more than once without a `byte_span`, or a `byte_span` outside the document, refuses the whole batch (exit 2). With the option, only that claim fails (`grounding.<claim_id>.E_QUOTE_AMBIGUOUS` with `match_count`, or `E_INVALID_SPAN`), the others are judged, and the outcome is `FAIL` (exit 1) if any fails. A missing or drifted lock, an unbound `source`, a repeated `claim_id` and empty or malformed input still refuse the batch.
- **Library: `PreparedDocument`.** `verify-engine` now exports `PreparedDocument`, which reads a document once and keeps its own copy of it, `evaluate_prepared`, `evaluate_with` and `EvaluateOptions`. `evaluate` is unchanged.

Without the new option, reports are byte-for-byte what 0.9.1 gives: 1,800 random claims over 60 tag-heavy documents with no declared scale matched.

## Known issues

The [0.9.1](https://github.com/cmdrvl/verify/releases/tag/v0.9.1) and [0.9.0](https://github.com/cmdrvl/verify/releases/tag/v0.9.0) known issues still apply, including the limits on how far a stated scale reaches in a document with tables.

## How this was checked

Each change has tests, and the multiple tests failed before the fix. Local runs were on macOS x86-64. The multiple fix was not run on a real filing that contains multiples. The changes had no independent second reviewer.
