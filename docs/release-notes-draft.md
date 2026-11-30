# verify 0.9.1

Three fixes: the Linux x86-64 download starts on Ubuntu 22.04 again, `ground` is much faster, and a scale stated by a table no longer blocks every number in the document.

## Before you upgrade from 0.9.0

### `ground` can pass claims that 0.9.0 refused

In 0.9.0, one "(in thousands)" anywhere in a document left every number without its own scale word unbound. Now, **in a document with `table` elements**:

- every table is still reached by the stated scale, whether or not it states one itself;
- a scale stated outside a table reaches from the element that states it through the end of the next table, or to the end of the document if no table follows;
- **other text is not reached.** So `310` in "our portfolio included 310 data centers" can pass in a 10-K whose statements are in thousands.

A document without a `table` element, such as plain text, behaves as before. A number with its own scale word, percent sign or basis points is not affected.

**New false passes this allows. Read these if you rely on `ground` to refuse:**

- A scale stated in text no longer reaches past the next table. After "All amounts below are in thousands.", a table, and then "Cash 412", a claim of 412 `units` passes.
- A note under a table does not reach the text above that table.
- Text outside tables is taken at face value: prose that gives an amount in thousands without saying so passes as `units`.
- Only `table` elements count. Figures laid out as a table with other elements are treated as text.

## Fixed

- **`ground` speed.** Each document was read again for every claim, and reading it took time that grew with the square of its size. With optimized macOS x86-64 builds on made-up documents: 1 MB with 200 claims took 0.64 s, where 0.9.0 took 224 s; 4 MB with 200 claims took 2.5 s, where 0.7.6 took 206 s (0.9.0 was not run at that size). On the real filing below, 10 claims took 0.59 s, where 0.9.0 took 6.0 s. These two fixes were meant to change no result: reports matched 0.9.0 byte for byte on the 1 MB inputs and on 1,800 random claims over documents with no declared scale.
- **Linux x86-64 on Ubuntu 22.04.** The 0.9.0 binary needed glibc 2.38 and did not start. The release now builds on Ubuntu 22.04, and publishing requires the packaged binary to start in an `ubuntu:22.04` container.

## Known issues

The [0.9.0 known issues](https://github.com/cmdrvl/verify/releases/tag/v0.9.0) other than `ground` speed still apply.

## How this was checked

Each fix has tests. On one real 8.45 MB 10-K, "our portfolio included 310 data centers" passes (0.9.0 refused it); none of 174 sampled bare table figures passed as `units`; and the 14 unscaled dollar amounts found outside tables were whole-dollar figures. That is one filing, not proof for filings in general. Local runs were on macOS x86-64. The changes had no independent second reviewer.
