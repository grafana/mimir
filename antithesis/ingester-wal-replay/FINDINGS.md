# Findings: ingester WAL replay and unknown series references

Each finding names the bug, how it was found, its mechanism, and its fix. Fixes to the TSDB are on
the `davidgrant/unknown-series-refs` branch of `~/dev/mimir-prometheus`, based on the
mimir-prometheus commit that Mimir vendors (`6a42cfadc`), one commit per finding with its tests;
the worktree branch `davidgrant/antithesis-wal-replay` vendors them. The Mimir fix (finding 2) is
on the worktree branch.

| # | Bug | Where | Loses data | Fix |
| --- | --- | --- | --- | --- |
| 1 | Series record logged after another appender's samples | TSDB appender, WAL replay | Yes: acknowledged samples | `17b97f2d5` |
| 2 | Crash during idle TSDB deletion leaves a partial TSDB | Mimir ingester | Yes, or the ingester can't start | Mimir commit `ef1c6514ef` |
| 3 | Chunk snapshot loses the WAL's duplicate-record mapping | TSDB snapshot | Yes: out-of-order samples | `0219b6a21` |
| 4 | Series references reused after a snapshot restart | TSDB snapshot, head GC | Yes: samples; a TSDB can fail to open | `4ad0375c4` |
| 5 | WBL records of series deleted after out-of-order compaction | TSDB GC, checkpoint, snapshot | No | `d4942218b` |
| 6 | Checkpoint keeps samples of a deleted series without its record | TSDB GC expiries | No (data in blocks) | `052105ab8` |
| 7 | Restart loads a snapshot that the WAL was checkpointed past | TSDB snapshot | Yes: records under unknown references | `223b1384f` |
| 8 | Restart from a snapshot forgets WAL expiries | TSDB snapshot | Yes: samples | `93c88d7dc` |
| 9 | WAL expiry ignores out-of-order samples compacted before the series is deleted | TSDB GC expiries | No (data in blocks) | `468fb39e1` |

Findings 3, 4, 7 and 8 only affect ingesters with `-blocks-storage.tsdb.memory-snapshot-on-shutdown`.

## 1. Samples of a series created by a concurrent appender are lost on replay (fixed)

- **Found by:** code reading while designing the workload, then reproduced with a unit test.
- **Mechanism:** an appender that creates a series writes the series record to the WAL only when it
  commits (`headAppenderBase.log`). Until then, the series is already in the head, so a second
  appender can append to it and commit first. Its samples then precede the series record in the
  WAL. On replay, the samples' series isn't known yet: they're dropped and reported as unknown
  series references. When a replay worker happens to process them after the main loop has created
  the series, they're appended, but the series record then resets the series' head chunk
  (`resetSeriesWithMMappedChunks`), so they're dropped silently. The acknowledged samples are lost
  either way, and the creator's samples that were rejected at commit as out of order can come
  back instead.
- **Reachable in Mimir:** with the classic write path, by concurrent pushes of the same new series.
  With ingest storage, the Kafka consumer appends the writes of each tenant and request source
  (API, OTLP, rule) with separate parallel shards, so the same new series written through two
  sources at once, such as remote write and OTLP, or a recording rule, is appended by two
  appenders concurrently.
- **Antithesis evidence (run `0c0cd18d8b39e9fbbb2b82aedf163dfb-67-37`, unfixed build):** "WAL replay
  found samples of series without a series record" at vtime 72.04 on ingester-zone-a-2, tenant-0,
  segment 1, refs 35 and 40. The decoded WAL has a sample of ref 35
  (`walrp_requests_total{gen="0",idx="11",race="8"}`, a two-source push) and a stale marker of ref
  40 (`walrp_latency_seconds{gen="1",idx="5"}`, a regular push racing a stale-marker push with
  another source), and no series record for either: the driver killed the ingester while it caught
  up on its partition, after the appenders of one source committed and before the appender of the
  other source that created the series committed. On a branch of the same moment where the
  ingester wasn't killed, the creating appender committed first and the WAL has no anomaly. The
  same run failed "WAL replay found records of series before their series record" 18 times, the
  form where the creating appender commits last: in each of the 12 WAL segments behind them,
  decoded at the failing moments, records of a series come before its series record. 8 involve only
  series of two-source pushes, 3 only ordinary series (two writes with different sources in one
  Kafka fetch, such as a push and stale markers), and 1 both. The warning counts fewer refs than the
  segments hold out of order: when a replay worker finds the series in time, the series record
  resets its head chunk and drops the samples without a warning.
- **Reproduction:** `TestHeadAppender_SamplesOfSeriesCreatedByAnotherAppenderSurviveReplay` in
  `tsdb/head_append_series_record_order_test.go`: two appenders append to one new series, the
  second commits first, and the first commits or rolls back. Without the fix, the committed sample
  is missing after reopening the DB, and the replay reports unknown references in some runs.
- **Fix:** a series created by an appender carries a "record not logged" flag until its record is
  logged. An appender that adds a sample, exemplar or metadata record for a series with the flag,
  that it didn't create, logs the series record too, before its own records
  (`declareIfRecordNotLogged`). Whichever appender logs first declares the series. WAL replay
  skips a second record of a series that the replay itself already declared under the same
  reference, instead of mapping the reference to itself and resetting the series; series loaded
  from a chunk snapshot keep the previous handling. As a side effect, a series whose creator failed
  to log its record (the error case described in `Commit`) gets declared by the next appender that
  appends to it. The `tsdb` test suite passes with the fix, and the head tests pass with `-race`.

## 2. A crash while an idle TSDB is deleted leaves a partial TSDB that the next startup opens (fixed)

- **Found by:** code reading while designing the workload's idle-tenant actions.
- **Mechanism:** `closeAndDeleteUserTSDBIfIdle` closes an idle tenant's TSDB and deletes its
  directory with `os.RemoveAll`, which removes entries in directory order. A crash in the middle
  leaves part of the directory, and `findUserIDsWithTSDBOnFilesystem` opens any non-empty tenant
  directory at the next startup. WAL segments left without the checkpoint before them replay
  samples of series that only the checkpoint declared, which are unknown series references; a gap
  between segments makes the TSDB, and so the ingester, fail to start.
- **Fix (Mimir):** `deleteTSDBDir` renames the directory to `<tenant>~deleting`, syncs the parent
  directory, then deletes it. Tenant IDs can't contain `~`, so the name can't be a tenant's.
  At startup, `findUserIDsWithTSDBOnFilesystem` deletes such directories instead of opening them.
  `TestIngester_DeletedIdleTSDBIsNotReopenedAfterCrash` fails without the fix.

## 3. A restart from a chunk snapshot loses out-of-order data of re-created series (fixed)

- **Found by:** Antithesis run `0c0cd18d8b39e9fbbb2b82aedf163dfb-67-37`, property "WBL replay found
  records of series without a series record" (14 counterexamples), all on ingester-zone-a-1, the
  ingester with `-blocks-storage.tsdb.memory-snapshot-on-shutdown`.
- **Mechanism:** when the head garbage collects a series whose in-order data is in blocks, and an
  out-of-order sample later creates it again, the new series gets a new reference, and its WAL
  series record duplicates the first one. A full WAL replay maps the new reference onto the first
  one (`multiRef`), and the WBL replay resolves the out-of-order records, logged under the new
  reference, through that map. A chunk snapshot stores each series only under the head's
  reference, and a restart from it replays the WAL only from the snapshot onward, so the map is
  empty: the WBL replay drops those records as unknown series references, and the m-mapped chunks
  written under the new reference are dropped too. The loss repeats at every restart from the
  snapshot, and spreads to the next snapshot.
- **Evidence:** on tenant-1, refs 166 and 169 are duplicates of refs 13 and 139, whose series records
  are in WAL segment 6; the snapshot (WAL segment 8) holds 13 and 139; WBL segment 6 holds 4
  samples and 2 m-map markers under 166 and 169, matching the warning exactly. Tenant-2 and
  tenant-0 had the same pattern in the same replay.
- **Reproduction:** `TestChunkSnapshot_KeepsOutOfOrderSamplesOfDuplicateSeriesRecords` in
  `tsdb/head_snapshot_duplicate_series_test.go` (mimir-prometheus).
- **Fix:** the head skips the chunk snapshot, and deletes older ones, while the WBL holds records
  under references that WAL replay mapped (`wblPinnedSeriesRefs`, already tracked for WAL
  checkpoints) or the head chunk files hold chunks that WAL replay attached through such a mapping
  (`aliasedMmapMaxFile`, cleared once those files are truncated). The next start then replays the
  whole WAL. Persisting the mapping in the snapshot would keep snapshots in those cases, but
  changes the snapshot format.

## 4. A restart from a chunk snapshot reuses series references (fixed)

- **Found by:** Antithesis run `0c0cd18d8b39e9fbbb2b82aedf163dfb-67-37`, property "chunk snapshot
  replay found records of series without a series record" (3 counterexamples, ingester-zone-a-1,
  tenant-0). The 3 unknown references were exemplars, but the cause loses samples.
- **Mechanism:** a restart from a chunk snapshot set the last series reference to the highest
  reference among the snapshot's series, and replays the WAL only from the snapshot onward. Series
  that the head garbage collected before the snapshot can have higher references, and their series
  records are still in older WAL segments and checkpoints, so new series got their references. A
  later WAL checkpoint kept both series records of each reused reference
  (`keepSeriesInWALCheckpointFn` keeps a record when any head series has its reference). A WAL
  replay then created both series under one reference: samples went to the second series, and the
  head GC after the replay removed the empty first series, and with it the second series from the
  references index (`stripeSeries.gc` deleted the reference without checking which series it
  resolved to). The second series lost all its samples, and the snapshot written next omitted it.
- **Evidence:** `checkpoint.00000010` of tenant-0 had two different series records for each of 29
  references, such as ref 686 for `walrp_latency_seconds{gen="19",idx="10"}` and then
  `walrp_requests_total{gen="32",idx="4"}` with its samples and exemplars. About 25 series lost
  about 50 samples newer than every block. In the same history, the TSDB of tenant-2 failed to open
  (`out-of-order series added` while writing a block), which failed the ingester's startup.
- **Reproduction:** `TestChunkSnapshot_DoesNotReuseSeriesRefs` (a new series gets the reference of a
  garbage collected one, and a later full WAL replay loses its sample) and
  `TestHead_WALReplayOfReusedSeriesRefKeepsTheNewSeries` (a WAL with two series under one reference)
  in `tsdb/head_snapshot_series_ref_test.go` (mimir-prometheus).
- **Fix:** the chunk snapshot records the head's last series reference in a new record type, which
  a restart loads; a version that doesn't know the record type fails to load the snapshot and
  replays the WAL instead. The head GC removes a series from the references index only if the
  reference resolves to that series, so that WALs written by earlier versions don't lose the
  second series.

## 5. WBL records of series deleted after out-of-order compaction (fixed, no data loss)

- **Found by:** Antithesis run `147f6ded1149bf49973e4b416653008a-67-43` (build with fixes 1–4),
  property "WBL replay found records of series without a series record", on ingester-zone-a-1 in
  two independent histories, at restarts from chunk snapshots.
- **Mechanism:** the out-of-order compaction (`NewOOOCompactionHead`) cuts a new WBL segment
  before it m-maps each series' out-of-order head chunk, so samples appended in between are in the
  compacted block and in the WBL segment that the compaction keeps. The head GC then deletes series
  whose out-of-order data was compacted and that have no in-order data. Until the next compaction
  truncates that segment, a restart can find WBL records of a series it doesn't know: from a chunk
  snapshot, which holds only live series, or after a WAL checkpoint that dropped the series record
  (it runs before the WBL truncation in the same compaction cycle). The skipped samples are in a
  block already, so nothing is lost; the warning is noise that hides real unknown references.
- **Evidence:** WBL segment 3 of tenant-0 begins with records under refs 277, 281 and 288, whose
  series the head deleted after the compaction that cut it; the snapshot holds the series again
  under new refs only. In the other history, refs 61, 74, 86 and 113 have a single series record and
  aren't in the snapshot. Every skipped sample is in an out-of-order block.
- **Reproduction:** `TestWBLReplay_FindsSeriesGarbageCollectedAfterOOOCompaction`, with a WAL
  checkpoint and with a chunk snapshot (mimir-prometheus).
- **Fix:** the head GC remembers the series it deletes that had out-of-order data, with the WBL
  segment that was current, until the WBL truncation removes that segment
  (`wblDeletedSeries`). WAL checkpoints keep their series records, and chunk snapshots declare them
  without data, so a restart recreates them and replays their WBL records (as for any WBL record
  of already compacted data). If a live series has the same labels under another reference, the
  snapshot is skipped, as for finding 3.

## 6. A WAL checkpoint keeps samples of a deleted series without its series record (fixed)

- **Found by:** Antithesis run `147f6ded1149bf49973e4b416653008a-67-43` (build with fixes 1–4),
  property "WAL replay found samples of series without a series record" (5 counterexamples, one
  history): on ingester-zone-a-0, tenant-0, the replay of `checkpoint.00000006` found two histograms
  of ref 236, whose series record no segment held anymore. The previous replay had found no unknown
  reference; the checkpoint written in between, with mint 1796250241704, dropped 114 series records.
- **Mechanism:** when the head GC deletes a series, it keeps the series record in WAL checkpoints
  only while the WAL holds data through `actualInOrderMint`, the lowest in-order time of the series
  that stay in the head (`Head.gc`), and overwrote any expiry set before. That time is undefined
  (`math.MinInt64`) while a series in the head has only out-of-order data (`memSeries.minTime`),
  and the WAL also holds the out-of-order samples of the deleted series, which out-of-order
  compaction wrote to blocks and which can be newer than the next checkpoint's mint. The checkpoint
  then keeps those samples (it keeps every sample at or after mint) and drops the record, and every
  later replay finds them as unknown references. WAL replay can also drop a series' samples when a
  duplicate series record resets it (`resetSeriesWithMMappedChunks`), and the series then has no
  chunks to tell the GC how long the WAL holds its samples. The samples are in blocks, but the
  warning repeats until a checkpoint with a higher mint drops them.
- **Reproduction:** `TestWALCheckpoint_KeepsSeriesRecordOfGarbageCollectedOOOSeries` (a deleted
  out-of-order-only series while another out-of-order-only series stays in the head, then a WAL
  checkpoint below the deleted series' sample) in `tsdb/head_wal_expiry_test.go` (mimir-prometheus).
  With finding 5's fix alone it passes until the next out-of-order compaction releases the series.
- **Fix:** the GC keeps a deleted series' record at least through its newest sample, in-order or
  out-of-order (`memSeries.maxTimeWithOOO`), and never lowers an expiry; WAL replay keeps the record
  of a series that a duplicate record reset through the samples it dropped.

## 7. A restart loads a chunk snapshot that the WAL was checkpointed past (fixed)

- **Found by:** Antithesis run `af389c20d37a71499586863a4c126a98-67-43` (build with fixes 1–6),
  property "WBL replay found records of series without a series record" (7 counterexamples, one
  history on ingester-zone-a-1, tenant-1, refs 322 and 451).
- **Mechanism:** a process that started from a chunk snapshot was killed by an Antithesis fault
  before it wrote a new one, after it had checkpointed the WAL past the snapshot. The checkpoint
  dropped the series records of series that were in the snapshot but not in its head anymore. The
  next starts loaded the stale snapshot together with the newer checkpoint (`Head.Init` loads both
  when the checkpoint is at or after the snapshot), so those series were in the head under the
  snapshot's references, which no series record in the WAL declared; WAL replay mapped records of
  the same labels under new references onto them. Records logged under those references, here in
  the WBL after an early compaction, were unknown to the next start, which replayed the WAL alone
  because the graceful shutdown in between had skipped and deleted the snapshot (finding 3's fix).
- **Reproduction:** `TestChunkSnapshot_StaleSnapshotDoesNotDeclareSeriesMissingFromTheWAL` in
  `tsdb/head_stale_snapshot_test.go` (mimir-prometheus).
- **Fix:** `Head.Init` deletes a chunk snapshot that the last WAL checkpoint covers, and replays the
  WAL instead. Snapshots written at a graceful shutdown are still loaded at the next start, since no
  checkpoint can be taken in between.

## 8. A restart from a chunk snapshot forgets WAL expiries (fixed)

- **Found by:** the long Antithesis run `f3f0dc8e73eda4f08fbf783324eea83f-67-43` (build with fixes
  1–7), property "WAL replay found samples of series without a series record" (3 counterexamples,
  one event) on ingester-zone-a-1, tenant-2, after an hour of fuzzing.
- **Mechanism:** WAL checkpoints keep the series records of duplicate series records, and of deleted
  series, through WAL expiries (`walExpiries`, checked by `keepSeriesInWALCheckpointFn`), which only
  live in memory: a WAL replay rebuilds them, but a restart from a chunk snapshot replays only the WAL
  after the snapshot. The next checkpoint dropped the duplicate records, which were in a segment
  before the snapshot, and kept their samples (at or after its mint).
- **Evidence:** refs 159, 160 and 163 were duplicate records of refs 82, 74 and 90, in WAL segment 2.
  A process replayed the WAL, mapped them, and wrote `chunk_snapshot.000004.0000032768` at a graceful
  stop; the next process started from it and wrote `checkpoint.00000004`, which kept 3 samples of
  the duplicates and none of their records. A later full replay dropped those 3 samples, which are
  newer than every block.
- **Reproduction:** `TestChunkSnapshot_KeepsWALExpiries` in
  `tsdb/head_snapshot_wal_expiries_test.go` (mimir-prometheus).
- **Fix:** chunk snapshots hold the WAL expiries in a new record type, which a restart loads. Like
  finding 4's record type, a version that doesn't know it replays the WAL instead of loading the
  snapshot.

## 9. The WAL expiry of a deleted series ignores its compacted out-of-order samples (fixed, no data loss)

- **Found by:** the long Antithesis run `7cb3bea13ec1b5d25987b8fe099df7d2-67-43` (build with fixes
  1–8), property "WAL replay found samples of series without a series record" (18 counterexamples
  in two histories) on ingester-zone-a-0, which doesn't write snapshots, in WAL segment replays.
- **Mechanism:** a sample ahead of the clock moved the head's max time forward, so later samples of
  some series were out of order while newer than the series' in-order data. Out-of-order compaction
  wrote them to a block and removed the series' out-of-order chunks (`truncateChunksBefore` sets
  `s.ooo` to nil), but the series stayed in the head for its in-order data. A later head truncation
  deleted the series; fix 6's expiry only covered the chunks the series still had, its in-order data,
  and the lowest in-order time of the head was undefined because of series with only out-of-order
  data. The next WAL checkpoint dropped the series record, while a WAL segment after it held the
  out-of-order samples. Finding 5's tracking didn't apply, as the series had no out-of-order chunks
  anymore when it was deleted.
- **Evidence:** refs 21 and 30 (`walrp_requests_total{gen="0",idx="18"}`, `walrp_gauge{gen="0",idx="4"}`)
  of tenant-2: their in-order data ends at …319035 and …307970, their out-of-order samples
  (…353757, …354934, …355075) are in WAL segment 2 and in out-of-order block
  `01M8WV5T49Q2Z18A1JFPAA1EBX`, and the checkpoint with mint 1796264340000 dropped their records. The
  other history (refs 589, 599 and 687, segment 22) is the same. No fault was involved.
- **Reproduction:** `TestWALCheckpoint_KeepsSeriesRecordOfSeriesDeletedAfterItsOOOChunks` in
  `tsdb/head_wal_expiry_test.go` (mimir-prometheus).
- **Fix:** when the head GC removes out-of-order chunks of a series that stays in the head, it
  extends the series' WAL expiry through their newest sample, which the expiry set when the series is
  deleted keeps.

## Run history

| Run | Build | Compute hours | Result |
| --- | --- | --- | --- |
| `0c0cd18d8b39e9fbbb2b82aedf163dfb-67-37` | No fixes | 14.7 | Findings 1, 3, 4 (and harness issues: the supervisor's crash assertion, a second SIGTERM) |
| `147f6ded1149bf49973e4b416653008a-67-43` | Fixes 1, 2, 3, 4 | 24.3 | Findings 5, 6 |
| `af389c20d37a71499586863a4c126a98-67-43` | Fixes 1–6 | 24.0 | Finding 7 (and a supervisor restart race) |
| `932c131a2c3c9140a5b55fe98383dbfb-67-43` | Fixes 1–7 | 24 | Every guarantee passes |
| `f3f0dc8e73eda4f08fbf783324eea83f-67-43` | Fixes 1–7 | 50.5 (cancelled) | Finding 8 after an hour; all 28 counterexamples on the snapshot ingester, in checkpoint replays |
| `7cb3bea13ec1b5d25987b8fe099df7d2-67-43` | Fixes 1–8 | 61.3 (cancelled) | Finding 9; all 19 counterexamples on ingester-zone-a-0, in two histories |
| `9a75259f8ce7034e04d6726814aa3c07-67-43` | Fixes 1–9 | 72 | Every guarantee passes, and every reachability assertion is hit |

Two other runs were cancelled during setup, after changes to the workload.
