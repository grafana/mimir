# Findings: ingester WAL replay and unknown series references

Each finding names the bug, how it was found, its mechanism, and its fix. Fixes to the TSDB are on
the `davidgrant/unknown-series-refs` branch of `~/dev/mimir-prometheus`, based on the
mimir-prometheus commit that Mimir vendors (`6a42cfadc`).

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
