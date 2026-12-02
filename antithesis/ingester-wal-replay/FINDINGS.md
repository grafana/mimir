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
- **Reproduction:** `TestHeadAppender_SamplesOfSeriesCreatedByAnotherAppenderSurviveReplay` in
  `tsdb/head_append_series_record_order_test.go`: two appenders append to one new series, the
  second commits first, and the first commits or rolls back. Without the fix, the committed sample
  is missing after reopening the DB, and the replay reports unknown references in some runs.
- **Fix:** a series created by an appender carries a "record not logged" flag until its record is
  logged. An appender that adds a sample, exemplar or metadata record for a series with the flag,
  that it didn't create, logs the series record too, before its own records
  (`declareIfRecordNotLogged`). Whichever appender logs first declares the series. WAL replay
  skips a second record of a series it already knows under the same reference, instead of mapping
  the reference to itself and resetting the series. As a side effect, a series whose creator failed
  to log its record (the error case described in `Commit`) gets declared by the next appender that
  appends to it.
