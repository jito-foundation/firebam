# BAM Pipeline Stateful Fuzz Harness

This doc covers the stateful BAM pipeline fuzzer in
[`src/disco/bam/`](../src/disco/bam/).

## Files

- `fuzz_bam_pipeline_stateful.c`: stateful fuzz target that drives scheduler protobuf ingress through production callbacks connected by synthetic `verify -> dedup -> resolv -> pack -> execle` links, feeds pack results and the results execle's microblocks carry back to BAM, and checks outbound result/leader protobuf encoding.
- `fuzz_bam_pipeline_stage_*.c`: per-stage adapters used by the stateful target; these are not standalone fuzz targets.
- `fuzz_bam_pipeline_stage.h`: the adapter API, shared transaction fixtures, and synthetic mcache/dcache link and stem helpers.

Contract references: [bam_spec.md](../bam_spec.md), [AGENTS.md](../AGENTS.md),
and the live [harness](../src/disco/bam/fuzz_bam_pipeline_stateful.c) and stage
adapters. Live code is authoritative.

## Coverage boundary

The adapters call real verify, dedup, resolver, pack, and native Firedancer
execle/runtime code with signature-valid fixtures (except members a
`POISON_MEMBER` event corrupts), seeded account/blockhash state, and miniature
banks. Links and tile clocks are synthetic; pack's BAM
ownership is fixed active and output credits are effectively unlimited. Three
verify adapters take `bam_verif` round robin, and dedup polls their outputs
last tile first after a per-input lag of 1-6 frags, so it must hold BAM frags
and restore `bam_verif` order. With the tip crank on, pack signs its
initializer bundles with a harness identity, execle runs them against a stand-in
program deployed at the tip program ids, and the harness models what a landed
initializer leaves on chain. This target does not exercise concurrent stem
operation, real link backpressure, ownership handoffs, or transport
authentication/TLS.

There is no motor adapter. The execle adapter publishes the result each
`execle_poh` microblock carries on its `motor_bam` link, as Motor does for one
execle tile; Motor's slot checks, including its `POH_TIMEOUT` answer for a
microblock it drops, are not modeled. Synthetic successful result entries
still exercise committed-result wire encoding.
The shadow FIFO checks queue/encoding consistency, not an independent model
of scheduling, execution correctness, or CU accounting.

## Grammar

Each event is four bytes: `kind, a, b, c`. The harness processes at most
`BAM_FUZZ_MAX_EVENTS` (currently 128) records. Incomplete trailing bytes and
records beyond that limit are ignored. Invalid kinds (`kind >= 15`) are ignored
but still consume a record within the limit.

| Kind | Event | Main coverage |
| --- | --- | --- |
| `0` | `SEND_BATCH` | Signature-valid fixture batches through production scheduler protobuf decode. |
| `1` | `REPLAY` | Replay the remembered batches with the same `seq_id`; create remembered batches first if absent. |
| `2` | `DUP_SEQ` | Replay with changed fixture selectors (which may still select identical bytes). With `c & 0x80`, submit a 2–5-transaction atomic batch, perform one BAM publication callback, then submit a new-`seq_id` fixture selection; publication remains whole-batch. |
| `3` | `NEW_SEQ_SAME_PAYLOAD` | Replay remembered payloads under new sequence IDs. |
| `4` | `ADVANCE_SLOT` | Slot rollover and stale-slot behavior. `c` picks the slot's CU limit, from `FD_PACK_MAX_COST_PER_BLOCK_LOWER_BOUND` to the upper bound in 255 steps; with `b & 0x80` the new slot is not a leader slot. |
| `5`, `6` | `LEADER_OFF`, `LEADER_ON` | Non-leader/null execution-bank state and resumed-leader state with a valid bank. |
| `7`, `8` | `DISCONNECT`, `RECONNECT` | Queued result retention across synthetic scheduler stream resets. |
| `9`, `10` | `RESULT_BURST`, `DRAIN_QUEUE` | Result queue fill, intentional drops, and wire/shadow-FIFO comparison. |
| `11` | `PACK_CONFIG` | Pack options for the whole input, wherever the event appears (the last one wins): `a` bit 0 selects perf over balanced, bit 1 turns off `use_consumed_cus`, bit 2 turns on the tip crank, bit 3 leaves the tip programs out. Without one, pack runs perf with `use_consumed_cus`, which BAM requires, and without the crank. Bit 1 runs a configuration that config validation rejects with BAM, kept as robustness coverage. |
| `12` | `POISON_MEMBER` | Sets member `b` of the last batch's batch `c` to poison `a` (bad signature, duplicate, simple vote, unparsable, missing lookup tables) and resends the batch under new `seq_id`s. A batch only ever delivered poisoned must not commit. |
| `13` | `OPTIMISTIC_SLOT` | `ADVANCE_SLOT` to a leader slot whose parent is unconfirmed (fast leader handover). Pack must send execle nothing, neither BAM work nor the tip crank, until the parent is resolved. Leaving the slot abandons it. |
| `14` | `RESOLVE_PARENT` | Resolves that parent: `a & 3` confirms it, switches the slot to a new bank, abandons the slot, or abandons it mid-switch. With `b & 1` pack first reaches the slot's end time and holds it. Does nothing in any other slot. |

High-signal extensions:

- `LEADER_OFF`/`LEADER_ON` plus targeted `SEND_BATCH` events exercise non-leader pending/scheduling behavior and stale-slot handling. `LEADER_ON` prepares a valid execution bank; the target does not independently model a leader with an unavailable bank.
- `RESULT_BURST` uses bounded production-ingress batches unless `a & 0x80`; high-bit `RESULT_BURST` fills the durable result FIFO with synthetic production FIFO entries and asserts one intentional drop counter increment.
- `DRAIN_QUEUE` pumps pending work and attempts outbound result flushing. With `c & 0x80`, the low bits are self-contained coverage checkpoints: `0x01` forces and asserts outside-slot feedback, `0x02` forces a native execle transaction-error fixture, `0x04` forces result FIFO drop coverage, and `0x08` forces the alternate pack fixture transaction-error path.
- Transaction-error checkpoints start a fresh leader slot beyond the preceding input's possible pending targets and require a transaction-error result for one of their own sequence IDs.
- Harness shutdown drains BAM's pending publication queue, performs a final pack pump of up to eight iterations, and attempts outbound FIFO flushing. Seeds do not need an explicit `DRAIN_QUEUE` to invoke wire checks, but shutdown does not assert that every pack transaction completed or the result FIFO became empty; flushing can stop while the TX path is busy.
- Final wire/FIFO comparison includes only results accepted into the durable BAM result queue. Intentionally dropped result attempts are tracked by drop counters.
- Committed wire results are compared with synthetic successful shadow-FIFO entries per transaction, including consumed CUs and committed transaction status. This does not verify Motor acceptance of native execle output.
- Generated scheduler `seq_id` values use wrapping `uint` arithmetic; every `uint` value, including `UINT_MAX`, is valid under the BAM type contract.

The checked-in corpus should stay compact: one broad mixed trace plus targeted production-ingress rejection, valid-ingress, multi-batch, leader/bank-state, forced-drop, pack-config, poison, tip-crank and unconfirmed-parent seeds.

## Commands

```bash
# GCC: corpus replay stub only, no fuzz exploration
make -j fuzz_bam_pipeline_stateful
"$(make --silent objdir)/fuzz-test/fuzz_bam_pipeline_stateful" corpus/fuzz_bam_pipeline_stateful

# libFuzzer
make -j CC=clang EXTRAS="fuzz asan" fuzz_bam_pipeline_stateful
"$(make --silent CC=clang EXTRAS="fuzz asan" objdir)/fuzz-test/fuzz_bam_pipeline_stateful" -max_len=512 corpus/fuzz_bam_pipeline_stateful

# AFL++ (AFL_LIB holds afl-compiler-rt.o and libAFLDriver.a)
make -j CC=clang EXTRAS=afl++ AFL_LIB=/usr/lib/afl fuzz_bam_pipeline_stateful
AFL_I_DONT_CARE_ABOUT_MISSING_CRASHES=1 AFL_SKIP_CPUFREQ=1 afl-fuzz -i corpus/fuzz_bam_pipeline_stateful -o findings -- "$(make --silent CC=clang EXTRAS=afl++ AFL_LIB=/usr/lib/afl objdir)/fuzz-test/fuzz_bam_pipeline_stateful"
```

Only the first 128 events of an input count, hence `-max_len=512`. The harness
reserves an 8 GiB demand-paged anonymous workspace; it does not require
preallocated huge pages. Every input peaks at 5.35 GB of it, almost all
svm-mini's account cache. `EXTRAS="fuzz deepasan"` also flags unallocated
workspace memory, at about 0.2 s an input instead of 30 ms. Reproduce a failure
by passing the artifact to the matching binary.
