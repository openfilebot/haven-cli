# FBL Resumable Upload — Implementation Plan and Agent Handover

## Mandate

Build the complete fix in one implementation. There is no staged rollout, no
minimum viable version, and no alternative design to weigh during the work.
Every decision below is already made. Implement all of it, test all of it, and
ship it as one change.

The fix has five inseparable parts, and the work is not done until all five
exist:

1. Every committed FBL leaf is persisted immediately in a dedicated progress
   store.
2. Every retry, step retry, daemon restart, and later scheduled run resumes
   at the first missing leaf. Nothing ever restarts at leaf 0.
3. Leaves are retried, probed, and provider-rotated at leaf level using the
   error-classification and reputation rules the single-piece path already
   proved in production.
4. A leaf costs one provider copy and one shared upload preflight, not the
   full seven-copy, full-payment-ceremony price the current code pays 199
   times per file.
5. Incomplete FBL work parks in a resumable state and drains automatically.
   It never terminally fails and never loses committed work.

Do not deliver a subset and call it progress. A checkpoint without leaf retry
still dies on the first bad provider. Leaf retry without a checkpoint still
loses hours on a daemon restart. Both without the copy and preflight fix
still take seven times longer than they should. This is one mechanism, and it
ships whole.

---

## Context the implementing agent needs

### What the system does

Haven CLI downloads videos, encrypts them, uploads them to Filecoin through a
Node.js Synapse wrapper (`js-services/synapse-wrapper.ts`), and syncs metadata
to Arkiv. The Python upload step is
`haven_cli/pipeline/steps/upload_step.py`. Files whose projected encrypted +
CAR size exceeds the Synapse per-piece cap (1,065,353,216 bytes, defined in
`haven_cli/pipeline/upload_limits.py`) cannot fit in one piece. Since commit
`0beca9c` they are stored as a Flexible Byte Layout tree: the encrypted file
is sliced into 8,323,072-byte leaves, each leaf is uploaded as its own piece
through the ordinary `synapse.upload` path, and the FBL blocks plus the
ordered leaf index are packed into a manifest CAR uploaded as one final piece
under a single root CID. The implementation is `_upload_fbl` in the upload
step plus `haven_cli/services/fbl.py`.

### What production showed

Thirteen videos have completed the full pipeline. The largest is 958 MB. No
video at or above 1 GB has ever completed, and no completed video used FBL.

Five videos over 1 GB (1.15–1.65 GB) downloaded completely and then failed or
stalled at upload. The daemon journal proves FBL dispatch itself works:

```text
FBL layout for oversize file ... slicing into leaf pieces
FBL leaf 1/199 uploaded: bafkrei... -> bafkzcib...
```

On 2026-12-24 alone, 242 leaves uploaded successfully across attempts. No
file reached its manifest. The furthest attempt reached leaf 88 of 145; the
others died at leaves 81/152, 25/138, 13/199, and 11/165. Thirteen file-level
FBL failures occurred that day, with these leaf-level causes:

- 4× RPC request failed
- 3× `depositWithPermitAndApproveOperator` reverted, `EIP2612: invalid signature`
- 1× SP 72 failed to store, 1× SP 58 failed to store
- 1× SP 24 stored but did not commit on-chain
- 1× Filecoin Pay account-summary timeout
- 1× `synapse.upload` failed after 1 attempt
- 1× local "No space left on device" while slicing

### Why leaves are slow, and why that is not a bug

Each leaf takes roughly two minutes. That time is not network transfer of
8 MB; it is the storage provider's piece processing and commitment, the PDP
`addPieces` on-chain confirmation, and the wrapper's payment runway and
readiness work. The codebase has always treated this slowness as the normal
operating condition: the wrapper allows 5 hours per upload attempt and
retries timeout-class errors 3 times, readiness and runway checks get 10
minutes each, and the Python bridge allows 6000 seconds for `synapse.upload`.
A 199-leaf file therefore needs six to seven hours of sequential provider
work under perfect conditions. Over a window that long, transient failure is
not a risk; it is a certainty. The current code holds all progress in a local
Python list inside a temp directory that its own `finally` block deletes, so
one RPC blip at leaf 88 converts six hours of paid provider work into waste,
and the step-level retry then pays for all of it again from leaf 0.

These uploads are flaky and slow because of cryptography and proving work
happening on the provider side. Nothing about that is fixable from here, and
this plan does not try. The plan makes Haven's side of the process worthy of
that reality: progress is never lost, ambiguity is always resolved by probing
before re-paying, and no leaf costs more provider work than it must.

### The reputation reality the design must survive

The reputation database tracks 13 providers. Only SP 2 and SP 9 are healthy
(score ~0.72); the other eleven are quarantined at 0.00. Config asks for
`synapse_copies = 7` with `synapse_min_copies = 1`, and recent completed
pieces sit at 2 copies against that target of 7, accepted degraded through
the minimum of 1. Any FBL design that requires seven healthy providers, or
seven copies before first completion, is dead on arrival in this
environment. The design below requires exactly one verified copy of every
leaf to complete a file and treats everything above that as top-up work that
happens after the file is safe.

---

## The rules this codebase already proved, which this implementation follows

These are not suggestions. They are the operating rules extracted from the
single-piece path's production history (commits `bfe7303`, `ae8fc2d`,
`fa2f4a6`, `f32f4fe`, `87ae8e3`, `471e531`, `ef59439`, `05417f1`), and the FBL
implementation is built by extending them, not by inventing new ones.

1. **Slow is normal.** Timeouts stay at their current generous values
   everywhere. No timeout in this work gets shortened, and no leaf is
   declared failed for being slow.
2. **Ambiguity is resolved by probing, never by assuming.**
   `_record_failed_providers` re-probes every non-committing provider by
   PieceCID before recording anything, because secondaries may still be
   pulling. FBL does the same after every ambiguous leaf failure.
3. **One miss is timing; two strikes is evidence.** The top-up loop in
   `haven_cli/services/replication.py` gives a provider two consecutive
   attempts, re-probes between them, and only then excludes it. FBL leaf
   provider rotation uses exactly this rule.
4. **Transport unknown consumes nothing.** The retrievability sink
   (`haven_cli/services/retrievability_sink.py`) never counts an RPC failure
   or probe timeout against a dish's failure budget. FBL leaf attempts work
   the same way: transport errors retry without touching reputation or the
   leaf's strike count.
5. **Degraded beats absent.** At least one committed, retrievable copy is
   success; below target is a warning carried in step data, never a failure.
   Only zero copies is a hard failure (`MinCopiesNotMet`).
6. **Committed work is parked, never discarded.** The sink persists pending
   dishes in actor-local SQLite, recovers them across daemon restarts, and
   re-probes them on later kickoffs. FBL progress lives in the same kind of
   store and drains the same way.
7. **Persistence fails open.** Sink and reputation store construction never
   raises for a corrupt or unwritable database; the feature degrades to
   in-memory behaviour with a logged warning. The FBL store does the same.
8. **Payment work is shared, never repeated per unit.** Data-set reuse exists
   so uploads share one Filecoin Pay lockup instead of paying per video, and
   reuse is gated on the data set carrying the same gate tag (`05417f1`). A
   199-leaf file is one upload, and it pays this ceremony once.
9. **Success requires proof, and only proof triggers dedup.** Tier-1 dedup
   requires a CID plus a completed upload job (`tests/pipeline/test_b2_failed_upload_no_wedge.py`);
   a failed or partial row must fall through to retry, never wedge. An FBL
   checkpoint is explicitly not proof of upload; only a committed manifest
   over verified leaves is.

---

## The implementation

### 1. The FBL progress store

Create `haven_cli/services/fbl_progress.py`: an actor-local SQLite store at
`{data_dir}/fbl_progress.db`, resolved exactly the way
`UploadStep._reputation_store` and `_retrievability_sink_store_path` resolve
their paths, with an explicit `fbl_progress_db_path` config key taking
precedence. Construction creates the parent directory, creates tables with
`CREATE TABLE IF NOT EXISTS`, loads any existing state, and on any store
error logs a warning and disables persistence for that instance instead of
raising. With persistence disabled the upload behaves exactly as today's
in-memory code does, only without resume; it never behaves worse.

The store is keyed by the identity of the stored bytes, never by path or
video ID. The identity is the SHA-256 of the final bytes to be uploaded —
the ciphertext when encryption is on — computed in the same sequential pass
that slices the first leaf, together with the file size, the leaf size, and
the leaf count from `plan_leaves`. A checkpoint whose recorded size, hash,
leaf count, or per-leaf CID does not match the file presented on resume is
not resumed; the mismatching leaf, or the whole checkpoint if the file
identity changed, is discarded and uploaded fresh, with the discard logged.

Schema:

```sql
CREATE TABLE IF NOT EXISTS fbl_uploads (
    file_sha256 TEXT PRIMARY KEY,
    file_size INTEGER NOT NULL,
    leaf_size INTEGER NOT NULL,
    leaf_count INTEGER NOT NULL,
    source_path TEXT NULL,
    video_id INTEGER NULL,
    job_id INTEGER NULL,
    state TEXT NOT NULL DEFAULT 'in_progress',
    root_cid TEXT NULL,
    manifest_piece_cid TEXT NULL,
    manifest_provider_id INTEGER NULL,
    manifest_data_set_id TEXT NULL,
    last_error TEXT NULL,
    last_error_class TEXT NULL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    completed_at REAL NULL,
    schema_version INTEGER NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS fbl_leaves (
    file_sha256 TEXT NOT NULL,
    leaf_index INTEGER NOT NULL,
    leaf_offset INTEGER NOT NULL,
    leaf_length INTEGER NOT NULL,
    leaf_cid TEXT NOT NULL,
    piece_cid TEXT NULL,
    provider_id INTEGER NULL,
    data_set_id TEXT NULL,
    state TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    strikes INTEGER NOT NULL DEFAULT 0,
    last_error TEXT NULL,
    last_error_class TEXT NULL,
    committed_at REAL NULL,
    verified_at REAL NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY (file_sha256, leaf_index)
);

CREATE TABLE IF NOT EXISTS fbl_leaf_copies (
    file_sha256 TEXT NOT NULL,
    leaf_index INTEGER NOT NULL,
    piece_cid TEXT NOT NULL,
    provider_id INTEGER NOT NULL,
    data_set_id TEXT NULL,
    range_capable INTEGER NULL,
    state TEXT NOT NULL,
    committed_at REAL NULL,
    verified_at REAL NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY (file_sha256, leaf_index, provider_id)
);
```

Upload states are `in_progress`, `leaves_complete`, `manifest_uploaded`,
`completed`, and `parked`. Leaf states are `pending`, `committed`,
`verified`, `pending_verification`, and `parked`. There is no
`permanently_failed` leaf state: a leaf whose provider rejects it moves to
another provider, and a file whose wallet cannot pay parks until it can. The
only permanent outcomes in the whole design are the ones that were already
permanent before this work — insufficient balance and invalid configuration —
and even those preserve the checkpoint so funding the wallet resumes the file
where it stopped.

The store API is:

```python
class FblProgressStore:
    def __init__(self, path): ...
    def get_or_create_upload(self, *, file_sha256, file_size, leaf_size,
                             leaf_count, source_path=None, video_id=None,
                             job_id=None): ...
    def record_leaf_committed(self, file_sha256, leaf_index, *, leaf_cid,
                              piece_cid, provider_id, data_set_id): ...
    def record_leaf_verified(self, file_sha256, leaf_index): ...
    def record_leaf_copy(self, file_sha256, leaf_index, *, piece_cid,
                         provider_id, data_set_id, range_capable): ...
    def record_leaf_failure(self, file_sha256, leaf_index, *, error,
                            error_class, strike): ...
    def leaves(self, file_sha256): ...
    def missing_leaf_indexes(self, file_sha256): ...
    def unverified_leaf_indexes(self, file_sha256): ...
    def record_manifest(self, file_sha256, *, root_cid, manifest_piece_cid,
                        provider_id, data_set_id): ...
    def set_state(self, file_sha256, state, *, error=None, error_class=None): ...
    def resumable_uploads(self): ...
    def close(self): ...
```

Every method is best-effort against a disabled store. A committed leaf is
written to this store before the next leaf is sliced. That ordering is the
entire point of the design and is not negotiable.

### 2. `_upload_fbl` rewritten as a resumable engine

`_upload_fbl` in `haven_cli/pipeline/steps/upload_step.py` is rewritten
around the store. Its signature and its return value —
`(manifest_js_result, leaf_pieces, fbl_root_cid)` — do not change, so the
caller, the upload-result construction, and the database update path keep
working untouched.

The rewritten flow:

1. Open the source file once. Compute the stored-byte SHA-256, plan the
   leaves with `plan_leaves`, and load or create the checkpoint. The hash is
   computed during the first slicing pass; the file is never loaded into
   memory and never read twice.
2. Build the work list from `missing_leaf_indexes`. For every leaf the
   checkpoint already holds as committed or verified, recompute that span's
   SHA-256 while streaming past it and confirm it still produces the recorded
   leaf CID. A mismatch discards that leaf record and returns the leaf to
   the work list. Nothing else about a matching leaf is touched: no slice is
   written, no upload is issued, no provider is charged again.
3. Upload the missing leaves through the leaf worker pool described below.
   Each leaf is sliced to its own temp file, uploaded, validated, persisted,
   verified, and its temp file deleted before the worker moves on. At no
   point does more than one temp file per worker exist on disk, which also
   removes the disk-pressure failure mode that killed an attempt on
   2026-12-24; the pre-existing check for available space before slicing is
   kept, and a disk-full error parks the upload instead of failing it.
4. When every leaf is verified, build the FBL root with `encode_root` over
   the ordered leaf records taken from the store, build the manifest CAR
   with `build_manifest_car`, and upload it through the same leaf machinery
   (one copy, persisted immediately). If the checkpoint already holds a
   committed manifest, it is re-probed and reused; a manifest-stage failure
   retries the manifest alone, forever, without ever re-entering the leaf
   loop.
5. Mark the upload `completed`, close the store, and return the manifest
   result, the ordered `leaf_pieces` list built from store records, and the
   root CID.

Validation per leaf stays exactly as strict as today: the leaf CID is
computed locally as the raw CID over the span's SHA-256 (`raw_leaf_cid_bytes`
in `haven_cli/services/fbl.py`), the wrapper's returned root CID must equal
it or the piece is refused, and the piece CID must pass `require_piece_cid`.
Verification uses the existing `synapse.verifyPieceRetrieval` call, now made
per leaf immediately after commit and persisted, instead of once at the end
over an in-memory list. A leaf that commits but does not yet verify enters
`pending_verification`; it is re-probed by the drain described below and is
never re-uploaded while a probe can still find it.

### 3. The leaf worker pool and provider assignment

Missing leaves are uploaded by a pool of three concurrent workers, set by a
new `fbl_leaf_concurrency` config key defaulting to 3. Three is the number:
with two healthy providers in the current pool it parallelises provider-side
proving without queueing useless work against providers that do not exist,
and the pool persists each leaf independently as it commits, so completion
order never affects the ordered leaf list the root is built from.

Each leaf is uploaded as exactly one copy to exactly one provider:
`copies=1` and a single pinned `providerIds` entry. This replaces the current
behaviour where every leaf inherited the file-level parameters and requested
the full target copy count, multiplying provider proving work by the copy
target for every one of 199 leaves. Providers are chosen per leaf by the
reputation store's existing `pick_providers` over the candidate list, best
score first, excluding providers quarantined, non-public, or struck out for
this file. When a leaf commits, its provider and data set are recorded in
`fbl_leaf_copies`, and the next leaf prefers a provider that has not yet
taken a leaf for this file only when scores are otherwise equal — the goal is
spreading PDP load, and reputation order always wins over spreading.

After the file completes, replication toward `synapse_copies` is topped up
per leaf from the `fbl_leaf_copies` records: for each leaf below target, the
same leaf bytes are re-sliced and uploaded to additional picked providers,
each new copy persisted as it commits, never re-uploading to a provider
already recorded as holding that leaf's piece. Top-up runs after completion
has been returned and persisted, driven by the drain below, and the file
reports `replication_degraded` in step data until every leaf reaches target,
using the same honest accounting the single-piece path already surfaces. The
file is done and downloadable at one verified copy per leaf; top-up is
durability work, not a gate.

### 4. Leaf-level retry, probing, and error classification

Every leaf upload runs inside a retry loop of 5 attempts per pipeline run,
with backoff of 10, 30, 90, and 240 seconds between attempts. Attempts are
counted in the store, so the budget survives restarts. Each attempt classifies
its failure before deciding anything, using the same vocabulary as
`UploadStep._categorize_error` extended with the classes FBL actually
produces:

| Error class | Produced by | Leaf behaviour | Reputation effect |
|---|---|---|---|
| `transport_unknown` | RPC failure, bridge failure, account-summary timeout, any timeout | Probe the leaf piece; if found, record committed and stop. Otherwise retry. Strikes never increment. | None, ever |
| `payment_wallet` | `depositWithPermitAndApproveOperator` revert, EIP-2612 invalid signature, allowance failures | Invalidate the wrapper preflight cache (below), re-prepare, retry the leaf. After 5 attempts, park the file. | None, ever |
| `provider_store` | SP failed to store, SP did not commit on-chain | Probe by piece CID; if the provider serves it, record a copy and a success. Otherwise one strike; second strike excludes the provider for this file and the leaf moves. | Unverified failure on first strike, per `_record_failed_providers` |
| `local_disk` | No space left on device while slicing | Park the file immediately with the error recorded. | None, ever |
| `permanent` | Insufficient balance, invalid configuration | Abort the run through the existing step-level permanent handling. Checkpoint preserved. | None |

Probing after an ambiguous failure uses the piece CID the wrapper returned
when one exists. When a timeout leaves no piece CID, the retry simply
re-uploads the same leaf to the same provider and data set: re-adding an
identical piece to a data set is idempotent in the PDP flow and returns the
same piece CID, so the retry costs time, never correctness, and the returned
piece CID is then persisted exactly once. The code never invents a piece CID
and never skips a leaf it cannot prove exists.

The file-level handler in `_upload_to_filecoin` changes accordingly: on an
FBL exception it no longer calls `_record_failed_providers` against the
initial provider list. Provider outcomes are recorded inside the leaf loop,
per provider, per leaf, after probing, and nowhere else. Wallet, transport,
and disk failures therefore stop polluting the reputation pool — which
matters acutely while that pool has two healthy members.

`UploadStep.process` keeps its existing step retry, but because
`_upload_fbl` now resumes, a step retry is a resume, and its 5-second delay
is harmless. Insufficient balance still short-circuits as permanent through
`_categorize_error`, exactly as today.

### 5. One preflight per file in the wrapper

In `js-services/synapse-wrapper.ts`, the storage runway and readiness work —
`ensureStorageRunway` and `checkUploadReadiness` — moves behind a per-bridge
preflight cache used by `synapse.upload`. The cache key is the wallet
address, network, gate tag, and chosen data set/provider context. The first
upload in a sequence prepares and pays once; every subsequent leaf upload in
that sequence reuses the preparation and goes straight to data-set lookup
(which already reuses live, gate-eligible data sets) and `executeUpload`.
Any payment-class error from an upload invalidates the cache entry, so the
next attempt re-prepares with a freshly signed permit — a permit is never
reused after a failure, which removes the stale-nonce and expired-deadline
conditions behind the observed `EIP2612: invalid signature` reverts.
Single-piece uploads are unaffected: a one-file upload prepares once and
uploads once, bit-for-bit the behaviour it has today, and the data-set
gate-eligibility rules from `05417f1` are untouched. The wrapper continues to
return structured failure information (`serializeFailedAttempts` and its
`cause` chain) so the Python classifier reads the payment class from the
cause rather than guessing.

### 6. Parking and automatic drain

An FBL upload whose leaf attempts or verification probes are exhausted for
the run is marked `parked` in the store with its last error and class, and
the pipeline step fails for that run exactly as it does today — the difference
is entirely in what the next run does. On daemon startup and on the existing
provider-health tick, the same drain mechanism that services the
retrievability sink also services FBL: `resumable_uploads` returns every
`parked` and `in_progress` upload, `pending_verification` leaves are
re-probed (transport probe errors consume nothing, definitive misses count
toward re-upload to a different provider), missing leaves are re-queued
through the ordinary pipeline path for that video, and below-target leaf
copies are topped up round by round. Checkpoints older than 30 days are
dropped at drain start with a log line and no permanent failure marking,
mirroring the sink's expiry rule. A human never has to restart anything by
hand; the daemon heals FBL work the way it already heals unretrievable
pieces.

### 7. Completion and persistence semantics

The caller-side completion path does not change shape. `_upload_fbl` returns
only when every leaf is verified and the manifest has committed and passed
the existing FOC checks, at which point `_upload_to_filecoin` builds the
upload result with `layout` and the ordered `leaf_pieces` exactly as it does
today, and `_do_upload` persists the root CID and upload job through the
existing code. Until that moment, no video row gains a CID, no upload job is
marked completed, and Tier-1 dedup cannot skip the file — it resumes it
instead. The checkpoint is retained after completion until top-up reaches
target for every leaf, and is then marked `completed` permanently; it stays
as the audit record of which providers hold which leaves.

---

## File-by-file change list

**`haven_cli/services/fbl_progress.py` (new).** The store: schema above,
fail-open construction, recovery at load, the API above, `close()` safe to
call repeatedly. No other module imports it except the upload step.

**`haven_cli/pipeline/steps/upload_step.py`.** Add `_fbl_progress_store`
following the `_reputation_store` pattern. Rewrite `_upload_fbl` as the
resumable engine: identity, work list from the store, worker pool, per-leaf
retry/classify/probe, per-leaf verify, manifest resume, completion marking.
Add the per-leaf provider picker using the existing reputation store. Remove
the blanket `_record_failed_providers` call from the FBL exception branch.
Small-file path, top-up call, and result construction are not modified except
that the FBL top-up skip comment is replaced by the per-leaf top-up trigger.

**`haven_cli/services/fbl.py`.** No format changes. The leaf size, leaf CID
derivation, `encode_root`, and `build_manifest_car` are already correct and
are used as-is.

**`js-services/synapse-wrapper.ts`.** Add the preflight cache around
`ensureStorageRunway` and `checkUploadReadiness`, keyed as specified,
invalidated on any payment-class failure. Nothing else in the upload path
changes.

**`haven_cli/services/retrievability_sink.py`.** Not modified. The FBL drain
hooks into the same tick that drains the sink; it does not reuse the sink's
tables, because sink dishes are single pieces and FBL progress is a tree.

**Configuration.** Add `fbl_progress_db_path` and `fbl_leaf_concurrency` to
`config.sample.toml` with the defaults above. No existing key changes meaning.

**Tests.**

- `tests/services/test_fbl_progress.py` (new): create and reopen recovers
  committed leaves; missing-leaf calculation; manifest record; CID-mismatch
  leaf is returned to the work list; changed file hash starts a new identity;
  corrupt database file constructs without raising and disables persistence.
- `tests/services/test_fbl.py`: extend the existing fake-bridge oversize
  test — fail leaf *k* with a transport error, retry, and assert the second
  run issues uploads only for leaves *k* onward plus the manifest; fail after
  the last leaf and assert the retry uploads only the manifest; assert a
  resumed run produces the identical root CID and ordered leaf list as an
  uninterrupted run; assert a payment-class error records no provider outcome;
  assert a provider-store error probes before recording; assert the second
  strike moves the leaf to another provider; assert `copies=1` and a single
  pinned provider reach `synapse.upload` for every leaf; assert three workers
  persist out-of-order completions into index order.
- `tests/pipeline/test_upload_step.py`: a failed FBL run creates no completed
  upload job and sets no video CID; a partial checkpoint does not trigger the
  Tier-1 dedup skip; insufficient balance still returns permanent without
  consuming leaf attempts.
- Wrapper tests: a second upload in a sequence does not re-run the runway or
  readiness preparation; a payment failure invalidates the cache and the next
  attempt re-prepares; a data set tagged for a different gate is never reused.

---

## Verification before this is called done

Run the full FBL, upload-step, replication, reputation, and sink test files
and the wrapper tests. Then prove it against the real thing on testnet, in
this order, recording file size, leaf count, per-leaf timing, retry count,
and the final root CID for the report:

1. A file just over the FBL threshold completes end to end.
2. The same class of file is killed mid-upload by restarting the daemon; the
   next run resumes at the first missing leaf, verified against the
   `fbl_progress.db` contents and the journal.
3. A leaf provider is made to fail; the leaf strikes, moves, and completes on
   another provider while the file completes.
4. A real file over 1.5 GB completes the pipeline, and the existing FBL
   downloader retrieves it and verifies every leaf against its declared
   length.
5. The completed file shows one verified copy per leaf at completion with
   `replication_degraded` set, and a later drain raises leaf copies toward
   target without touching the video's completed state.

---

## Definition of done

All of these are true, or the work is not finished:

- A failure at any leaf, a step retry, and a daemon restart each resume at
  the first missing leaf; leaf 0 is uploaded exactly once per file, ever,
  unless its own record is proven wrong.
- The manifest is uploaded at most once per file unless its own upload is
  proven not to have committed.
- One transient failure of any class cannot abort an FBL file; five attempts,
  probing, and provider rotation absorb it, and exhaustion parks the file
  instead of failing it.
- Payment, transport, and disk errors record zero provider outcomes, in tests
  and in the journal.
- Every leaf costs one copy at completion; a 199-leaf file reaches its first
  complete, downloadable state after 199 leaf uploads and one manifest
  upload, not 1,393.
- The Filecoin Pay runway and readiness ceremony runs once per file sequence
  in the journal, and never reuses a permit after a payment failure.
- No partial FBL state ever appears as a completed upload, a persisted root
  CID, or a Tier-1 dedup skip.
- At least one real file over 1 GB — the class that has never once completed
  — finishes the pipeline and downloads back verified.

## First actions for the implementing agent

Read `_upload_fbl`, the FBL branch of `_upload_to_filecoin`,
`haven_cli/services/fbl.py`, `haven_cli/services/retrievability_sink.py`, and
`top_up_replication` in `haven_cli/services/replication.py`. Run the existing
FBL and upload tests to establish the baseline. Then write
`haven_cli/services/fbl_progress.py` and its tests, rewrite `_upload_fbl`
around it, add the wrapper preflight cache, and wire the drain. There is one
design and it is the one in this document; build it whole.
