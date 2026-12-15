# vessel-geo-pipeline: tasks

You build a mini **geometry-events** (GE) yourself: AIS positions → clean → match zones →
enter/exit events → calls → stops, then make it event-time aware, dynamic and fault tolerant.
Each task introduces one or two Flink concepts, in roughly the order GE needs them.

**Paths:**
- `GE/...` means `~/IdeaProjects/geometry-events/src/main/java/com/kpler/...`.
- `GE-test/...` is the same path under `src/test/java`.
- `CORE/...` means `~/IdeaProjects/geometry-events-flink-core/src/main/java/com/kpler/...`.

**Running a job:** run its `main` from IntelliJ (JDK 17, add VM options
`--add-opens java.base/java.util=ALL-UNNAMED --add-opens java.base/java.lang=ALL-UNNAMED`), or
`mvn -q compile exec:exec -Dexec.mainClass=vessel.jobs.Task01FirstJob`.

**Syntax:** `CHEATSHEET.md` has the API for each task, with examples. Read its part for the task first.

**Test data:** `SampleData` describes three ships and what happens to them. Every "expected" below
comes from it.

**Rules:**
- Domain logic goes in plain static methods or classes that don't depend on Flink, unit-tested without
  Flink. Flink functions stay thin wrappers around them, as in GE's `VesselStopProcessor`.
- Records for data, no mutable POJOs, no `null` in your own types (Flink state returns `null`
  for "empty": handle it at the boundary).
- **TDD: Claude writes the tests when you start a task, and you make them green.** The tests fix the
  exact class and method names, so a new task's tests won't compile until you create those classes:
  that's the "red" step. Don't edit the tests. If you think one is wrong, say so and we discuss
  it. Read them too, since they're part of the lesson: plain JUnit for logic, the operator test
  harness from Task 3, and MiniCluster tests for whole pipelines.
- Run them with `mvn test -Dtest='Task01*'`, or from IntelliJ (it picks up the `--add-opens` from the
  surefire config).

## Day plan (about 8 h)

| # | Task | Concepts | GE uses it? | Time |
|---|------|----------|-------------|------|
| 1 | First job | env, DataStream, lazy graph, `execute`, parallelism, chaining, Web UI | every job | 30 m |
| 2 | Per-vessel stream | `keyBy`, key groups, rolling `reduce`, Flink type system (records as POJOs) | everywhere, keyed by `shipId` | 30 m |
| 3 | Clean AIS | `KeyedProcessFunction`, `ValueState`, `open()`, **operator test harness** | `AisFusionFilter`, `GeospatialAssetsDeduplicator` | 60 m |
| 4 | Match zones | `RichMapFunction`, `open()` lifecycle, serializable functions, Kryo | `BroadcastGeoMatchingProcessor` (static here) | 30 m |
| 5 | Enter / exit events | state as previous-snapshot diff, pure transition function | `GeometryEventsProcessor` | 60 m |
| 6 | Calls | `MapState`, side outputs (`OutputTag`) | `GeometryCallsProcessor`, `SpoofingFilter`, `ZoneCalls` | 45 m |
| 7 | Event time | watermarks, out-of-orderness, late data, event-time **timers** | GE's *different* choice: `noWatermarks` + `TimeBarrier` | 75 m |
| 8 | CHALLENGE: stops | everything above, combined | `VesselStopProcessor` | 45 m |
| 9 | Dynamic zones | **broadcast state**, `connect`, `KeyedBroadcastProcessFunction`, the bootstrap problem | `BroadcastGeoMatchingProcessor`, `SpoofingFilter` | 60 m |
| 10 | Fault tolerance | checkpoints, savepoints, `uid`, max parallelism, restore | `FlinkEnvironmentBuilder`, `FlinkUIDs`, `SavepointTestMiniCluster` | 45 m |
| 11 | Stretch: windows | tumbling event-time windows, aggregate + process window function | template only, not GE | 30 m |
| 12 | Stretch: Kafka | `KafkaSource`/`KafkaSink`, offsets in checkpoints, exactly-once | `GeospatialDataSources`, `ZoneCallsJob` | 60 m+ |

Tasks 1–7 and 9–10 are what you need to read GE comfortably. Do 8, 11 and 12 if time allows.

---

## Task 1: first job (30 m)

**Concept.** `main()` doesn't process data: it **builds a graph** (source → operators → sink), and
`env.execute()` ships the graph to a cluster (here, an embedded MiniCluster) and runs it. That's
different from Kafka Streams, where you also build a topology but the app *is* the runtime. In Flink,
the job is submitted *to* a runtime (JobManager + TaskManagers) that schedules **N parallel
subtasks** per operator.

**Kpler.** `GE/geometry_events/GeometryEventsJob.java`: the whole method chains
`fromSource → keyBy → process → ...` and never touches a record. `CORE/common/flink/FlinkEnvironmentBuilder.java`
is how GE creates and configures its `env`.

**Do.** Create `vessel.jobs.Task01FirstJob`. Tests: `Task01FirstJobTest`.
1. `public static DataStream<String> describeFastPositions(DataStream<AisPosition> positions)`: `filter`
   positions with `speedKnots > 5` (strictly), then `map` each to
   `"<shipId> <timestamp> <speedKnots> kn"`, for example `"1001 2026-12-01T00:00:00Z 12.0 kn"`.
2. `main`: `env = LocalEnvironments.withWebUi(2)`, source `env.fromData(SampleData.positions())`,
   `describeFastPositions(...)`, `print()`, `env.execute("task-01")`.

Why split it this way: the graph-building method takes a stream and returns a stream, so the test can
plug in its own source and collect the output instead of `print()`. GE's job classes are built
the same way (for example `CommodityGeometryCallsJob.getGeometryCallWithMetadataDataStream(ctx, stream)`).

**Then explore. Write the answers down; I'll ask:**
- Output lines are prefixed `1>` / `2>`. What is that number? Why is the order different from
  `SampleData`, and different between runs?
- Put `Thread.sleep(60_000)` *inside* a `map` (a hack, just to keep the job alive) and open
  http://localhost:8081. How many boxes does the job graph have, and why fewer than operators you
  wrote? (Keyword: **operator chaining**.) Try `.disableChaining()` on the filter and compare.
- Set parallelism to 1. What changes?
- Remove `env.execute(...)`. What happens?

---

## Task 2: per-vessel stream (30 m)

**Concept.** `keyBy(AisPosition::shipId)` hash-partitions the stream: every record with the same
key goes to the same subtask. That gives you **keyed state** later. Keys are hashed into
**key groups** (count = *max parallelism*), and key groups are spread over subtasks. That's how state
gets redistributed when you rescale. Kafka Streams analogue: `groupByKey`/repartition topic, but here
the shuffle goes over the network between subtasks, with no topic.

Flink must serialize every record that crosses a network boundary. It inspects your types: records
and POJOs get a fast `PojoSerializer`; anything it can't analyse falls back to **Kryo** (slow, and
it breaks state evolution). GE avoids the question entirely by using Avro types
(`AvroTypeInfo.of(AISMessage.class)`).

**Kpler.** `GE/geometry_events/GeometryEventsJob.java`: `keyBy(AISMessage::getShipId)` (~line 111),
and `DataStreamUtils.reinterpretAsKeyedStream` (~lines 87, 133), a trick to skip a shuffle when data
is *already* partitioned correctly. Also see the Javadoc in
`GE/geometry_calls_commodity_metadata/CommodityGeometryCallsJob.java` (~line 28).

**Do.** `vessel.jobs.Task02PerVesselJob`. Syntax: `CHEATSHEET.md`, part 2. Tests: `Task02PerVesselJobTest`.
1. `public static DataStream<AisPosition> maxSpeedSoFar(DataStream<AisPosition> positions)`: key by
   `shipId` and use `reduce` to keep, per ship, the position with the **max speed seen so far**.
   Return the whole winning `AisPosition`, not just its speed.
2. `main`, as in Task 1 with parallelism 2: source, `maxSpeedSoFar(...)`, `print()`, `execute`. In
   `main` and nowhere else, add `env.getConfig().disableGenericTypes()` first. The tests already
   run your function that way too.

**Questions:**
- `reduce` printed many lines per ship, not one. Why? (Keyword: **rolling aggregation**. An unbounded
  stream has no "end", so Flink emits on every update, like a `KTable` changelog.)
- Which subtask prefix (`1>`/`2>`) does ship 1001 always land on? Can it ever change mid-job?

---

## Task 3: clean AIS with state (60 m)

**Concept.** `KeyedProcessFunction<K, IN, OUT>` is the low-level workhorse. Almost every GE operator
is one. It gives you:
- `open(OpenContext)`: called once per subtask; create state handles here.
- `processElement(value, ctx, out)`: per record; emit with `out.collect(...)`, emit 0..N records.
- Keyed state: `ValueState<T>` scoped **to the current key**. You call `state.value()` and Flink
  transparently returns *this ship's* value. It's `null` when the ship has never been seen.
- State is held by a **state backend** (heap, or RocksDB on disk in prod) and snapshotted by checkpoints
  (Task 10). Kafka Streams analogue: a KeyValueStore + changelog topic, but you never touch the store
  key yourself.

**Kpler.**
- `GE/geometry_events/AisFusionFilter.java`: keeps the latest message per ship in a `ValueState` and
  drops what it shouldn't forward.
- `GE/geometry_events/GeospatialAssetsDeduplicator.java`: the same pattern for reference data.
- Testing: `GE-test/vessel_stops/VesselStopProcessorTest.java` uses
  `KeyedOneInputStreamOperatorTestHarness`. That's how GE tests every stateful operator without
  running a job.

**Do.** Syntax: `CHEATSHEET.md`, part 3. Three classes:
1. `vessel.domain.PositionValidator` with `public static boolean isValid(AisPosition p)`: lat in
   [-90, 90], lon in [-180, 180], speed in [0, 60], bounds inclusive, and **NaN or infinite is invalid**.
   Pure logic, no Flink. Tests: `PositionValidatorTest`.
2. `vessel.functions.AisCleaner extends KeyedProcessFunction<Integer, AisPosition, AisPosition>` with a
   no-arg constructor. Per ship, it forwards a position only if it's valid **and** strictly newer than
   the last **accepted** position of that ship. Duplicates, equal timestamps (even with different
   coordinates) and older positions are dropped. Only an accepted position updates the state. Tests:
   `AisCleanerTest`, run through the operator test harness.
3. `vessel.jobs.Task03CleaningJob` with `public static DataStream<AisPosition> clean(DataStream<AisPosition>)`
   (`keyBy(shipId)`, your function, `.name(...)`, `.uid(...)`) and a `main` like Task 2's
   (parallelism 2, `print()`). Tests: `Task03CleaningJobTest`.

**Expected.** From the 30 sample positions, 26 survive. Ship 1003 loses: the duplicate 00:40, the late
01:10, lat 91 and speed 102. Ships 1001 and 1002 lose nothing.

**Tests.** All written by Claude. Read `AisCleanerTest` carefully: it's how GE tests every stateful
operator without a cluster. The last test snapshots the state and restores it into a new operator,
like a checkpoint after a crash. An implementation that keeps the last timestamps in a plain Java map
would pass every other test and fail that one. Don't read it as a trap: it's the point of this task.

**Questions:**
- Why must state be created in `open()` and not in the constructor? (Hint: where does the
  function object live before the job starts, and how does it get to the TaskManager?)
- Is dropping 01:10 the right business call? (We come back to this in Task 7.)

---

## Task 4: match zones (30 m)

**Concept.** Not every operator needs state. A `RichMapFunction` has the same `open()` lifecycle as the
`KeyedProcessFunction` from Task 3, but no keyed context and no state. What's new here is **where your
code runs**:
- The **constructor** runs once, in `main()`, on the machine that submits the job.
- Flink then **serializes the function object** (plain Java serialization) and ships it to every parallel
  subtask. All non-`transient` fields must be `Serializable`.
- `open()` runs on each subtask, on the TaskManager, before the first record. Heavy or non-serializable
  things (indexes, clients, connections) are built there and marked `transient`.

It's `map`, not `flatMap`, because we emit **exactly one** result per input. `flatMap` is for 0..N.

**Kpler.** `GE/geometry_events/BroadcastGeoMatchingProcessor.java` +
`GE/geometry_events/GeospatialAssetIndex.java`: GE matches each AIS message against an R-tree of
polygons, built from reference data. Ours is a linear scan over 3 boxes, which is fine. Reference data
is validated before use: see `GE/geometry_events/GeospatialAssetValidator.java`.

**Do.** Syntax: `CHEATSHEET.md`, part 4. Four classes:
1. `vessel.domain.ZoneMatch`, a record: `ZoneMatch(AisPosition position, List<String> zoneIds)`.
2. `vessel.functions.ZoneMatcher extends RichMapFunction<AisPosition, ZoneMatch>`, constructor
   `ZoneMatcher(List<Zone> zones)`.
   - For **every** position, emit one `ZoneMatch` with the ids of all zones that contain it, in the
     **order the zones were given**. Outside all zones, `zoneIds` is empty, but you still emit.
     (Task 5 detects an EXIT from an empty match.)
   - In `open()`, throw `IllegalArgumentException` if two zones share an id. The constructor must not
     throw. Reference data is checked where the function starts, not where it's built.
3. `vessel.jobs.Task04ZoneMatchingJob` with
   `public static DataStream<ZoneMatch> matchZones(DataStream<AisPosition> cleaned, List<Zone> zones)`
   (`.name(...)`, `.uid(...)`), and a `main`: sample data → `Task03CleaningJob.clean(...)` →
   `matchZones(...)` → `print()`, parallelism 2.
4. Whatever `Zone` needs so that the job can start. Run the job test and read the error.

**Tests.** Claude's `ZoneMatcherTest` (harness for non-keyed operators) and `Task04ZoneMatchingJobTest`
(whole pipeline on a MiniCluster, parallelism 1, 2 and 4). Read both: the harness never serializes
the function, which is why the test class has explicit serialization tests, and why the job test is
the one that tells you the truth about a real run.

**Expected.** 26 matches. Ship 1001: sea, anchorage ×6, port ×8, sea. Ship 1002: sea, Dover Strait ×3, sea ×2.
Ship 1003 (cleaned): sea, anchorage ×3.

**Questions:**
1. Where does each of these run, and how many times: the `ZoneMatcher` constructor, `open()` and
   `map()`? (Job with parallelism 2 and 26 records.)
2. `TypeInformation.of(ZoneMatch.class)` shows `zoneIds` as `GenericType<java.util.List>`. What does that
   mean for how the field is serialized? Run the pipeline with `env.getConfig().disableGenericTypes()` as in
   Task 2: what happens? Name two ways to avoid the problem and what each costs.
3. After `AisCleaner`, the stream is no longer a `KeyedStream`. Do you need to `keyBy` again before
   Task 5? What does it cost, and how did GE avoid it? (Look again at Task 2's
   `reinterpretAsKeyedStream`.)

*If the job test fails with a `NullPointerException` deep inside Kryo, it isn't your matching logic.
Question 2 is about exactly that: which `List` implementation did you build?*

---

## Task 5: enter / exit events (60 m)

**Concept.** "Event detection = diff of consecutive snapshots per key." Keep the previous set of zones
per ship in `ValueState`. On each position, compare previous vs current: new zones → `ENTER`,
missing zones → `EXIT`. Keep the transition as a **pure function** `(previous, current) →
(nextState, events)` with no Flink types, so the tests can cover it exhaustively with plain JUnit. The Flink
function just loads state, calls it, stores state and emits.

**Kpler.**
- `GE/geometry_events/GeometryEventsProcessor.java`: `ValueState<List<GeospatialAsset>>`
  previous geometries (~line 73), the same diff idea.
- `GE/vessel_stops/VesselStopProcessor.java`: `processMessage(...)` returns a `Transition`
  (~lines 142–160): the pure-function pattern this task asks for.

**Do.** Syntax: `CHEATSHEET.md`, part 5. Six pieces:
1. `vessel.domain.EventType`: an enum with `ENTER` and `EXIT`.
2. `vessel.domain.GeometryEvent`: a record `(int shipId, String zoneId, EventType type, Instant timestamp)`.
3. `vessel.domain.Transition`: a record `(List<String> nextState, List<GeometryEvent> events)`.
4. `vessel.domain.ZoneTransitions` with the **pure** function
   `public static Transition transition(List<String> previous, ZoneMatch current)`. `previous` is never `null`.
   - An `EXIT` for every zone in `previous` that's not in `current`, in the order of `previous`. Then an
     `ENTER` for every zone in `current` that's not in `previous`, in the order of `current`.
   - Each event has the ship id and the timestamp of the **current** position.
   - `nextState` is the current zone ids. A different order of the same zones is not a change.
   - Tests: `ZoneTransitionsTest`, plain JUnit. No Flink in this class.
5. `vessel.functions.GeometryEventsDetector extends KeyedProcessFunction<Integer, ZoneMatch, GeometryEvent>`
   (no-arg constructor): per ship, a `ValueState` with the previous zone ids; first time (`null`) means
   "no zones". Load, call the pure function, store `nextState`, emit the events. Tests:
   `GeometryEventsDetectorTest`.
6. `vessel.jobs.Task05GeometryEventsJob` with `public static DataStream<GeometryEvent> detect(DataStream<ZoneMatch>)`
   (key by the ship id, `.name(...)`, `.uid(...)`) and a `main`: sample data → `clean` → `matchZones` →
   `detect` → `print()`, parallelism 2. Tests: `Task05GeometryEventsJobTest`.

**Hint on the state type.** `ValueState<List<String>>` needs a type for its descriptor. Look at what
Task 4 question 2 asked, and at part 5 of the cheat sheet.

**Expected (7 events):**
| ship | zone | ENTER | EXIT |
|------|------|-------|------|
| 1001 | NLRTM-ANCH | 00:30 | 03:30 |
| 1001 | NLRTM | 03:30 | 09:00 |
| 1002 | DOVER | 00:30 | 02:00 |
| 1003 | NLRTM-ANCH | 00:40 | none (goes dark) |

**Experiments.**
1. Temporarily bypass the cleaner (parallelism 1). How many bogus events does ship 1003 produce, and from
   which messages? This is why GE puts `AisFusionFilter` before geo-matching.
2. After `AisCleaner` and `ZoneMatcher`, the stream is not keyed any more, so `detect` has to `keyBy` again.
   Look at the Web UI: how many boxes, and where is the new exchange? Then replace the second `keyBy` with
   `DataStreamUtils.reinterpretAsKeyedStream(matches, m -> m.position().shipId())` (the trick GE uses in
   `GeometryEventsJob`). What changes in the Web UI, and why is it only safe in this exact position?

**Questions:**
1. Answer to experiment 1, in your words: which two messages create the bogus events, and why would an EXIT
   "at sea" at 02:10 be wrong for a real customer?
2. A ship's events must come out in the order they happened, even after a second `keyBy`. Why does that still
   hold here? (Hint: which subtask did each ship's records already belong to, before the second `keyBy`?)
   What would break it, for example a `rebalance()` between `matchZones` and `detect`?
3. Your state descriptor: which type did you give it, and what would Flink use if you had written
   `TypeInformation.of(new TypeHint<List<String>>() {})` instead?

---

## Task 6: calls + side outputs (45 m)

**Concept.**
- `MapState<UK, UV>` is a per-key map. Use it instead of `ValueState<Map<..>>` when you touch single
  entries: with RocksDB, each entry is a separate key, so you don't (de)serialize the whole map for every
  record.
- **Side outputs**: one operator, several typed output streams. Create an
  `OutputTag<T>("name", typeInfo)`, call `ctx.output(tag, value)`, and read it with
  `operatorResult.getSideOutput(tag)`. Kafka Streams analogue: `split()/branch`, but the side output
  can have a *different type*.

**Kpler.**
- `GE/geometry_calls/GeometryCallsProcessor.java`: `MapState<String, FlinkGeometryCall>`
  (~line 154), open calls per geometry.
- `GE/spoofing_zones/SpoofingFilter.java` (~line 83): an `OutputTag` for spoofed AIS.
- `GE/zone_calls/ZoneCalls.java` (~line 30): one side output per commodity (coal, LNG, LPG...).

**Do.** Record `Call(int shipId, String zoneId, Instant start, Instant end)`.
`CallBuilder extends KeyedProcessFunction<Integer, GeometryEvent, Call>`:
- On `ENTER`, store an open call in `MapState<zoneId, Instant>`.
- On `EXIT`, emit a closed `Call` and remove the entry.
- On an `EXIT` without an open call, or an `ENTER` while one is already open, send the event to a
  side output `anomalies`. Don't throw.
- Bonus: also emit **open** calls when they start. The end may be absent, so compare
  `Optional<Instant>` (what does Flink's type extraction make of it? check with
  `disableGenericTypes`), a sealed interface with two records, and GE's `FlinkGeometryCall` (an Avro
  type with a nullable end). Pick one and justify it.

**Expected:** 3 closed calls (1001 anchorage 3 h, 1001 Rotterdam 5 h 30 m, 1002 Dover 1 h 30 m),
1003's call stays open, and 0 anomalies. The harness tests also feed anomalies on purpose.

---

## Task 7: event time, watermarks, timers (75 m)

**Concept. This is the heart of Flink. Take your time.**
- **Processing time** = the wall clock of the machine. **Event time** = `AisPosition.timestamp`. For
  replays and backfills (GE does many), only event time gives deterministic results.
- A **watermark** `W(t)` is a promise flowing through the stream: "no more events with timestamp ≤ t
  will come". Generated at the source via `WatermarkStrategy`, for example
  `forBoundedOutOfOrderness(Duration.ofMinutes(15))`, meaning W = max timestamp seen − 15 min.
- An operator's watermark = the **min** over its input channels. One idle or slow partition holds
  back everyone (hence `withIdleness`).
- **Event-time timers**: `ctx.timerService().registerEventTimeTimer(ts)` → `onTimer(...)` fires when
  the watermark passes `ts`. Timers are keyed state too: they survive restarts.
- Late events (timestamp ≤ current watermark) are still delivered to a `ProcessFunction`. *You*
  decide what to do with them (`ctx.timestamp()` vs `ctx.timerService().currentWatermark()`).

**Kpler. The interesting part is that GE mostly does NOT use watermarks:**
- `GE/zone_calls/ZoneCallsJob.java` (~line 204): `WatermarkStrategy.noWatermarks()`.
- GE orders AIS per ship *in state* (`AisFusionFilter`), and coordinates sources with its own
  `CORE/common/flink/time_barrier/` (`TimeBarrier`, `TimeBarrierProgress`) plus
  `GE/common/metrics/event_time/EventTimeProgress.java`. Read them *after* this task and write down
  why you think GE chose this. AIS is extremely out-of-order per satellite/terrestrial provider, and
  backfills replay months of data.
- `GE/geometry_calls/GeometryCallsProcessor.java` (~lines 195, 316) uses **processing-time** timers
  for periodic state scans.
- The template (`~/IdeaProjects/template-java-flink-1.x`) has the textbook watermark setup plus a
  `LateReadingFilter`.

**Do.**
1. `assignTimestampsAndWatermarks(WatermarkStrategy.<AisPosition>forBoundedOutOfOrderness(...)
   .withTimestampAssigner(...))` on the source. Use **parallelism 1** until the parallelism
   experiment below, so you can predict every watermark by hand.
2. `DarkVesselDetector extends KeyedProcessFunction<Integer, AisPosition, DarkVesselAlert>`: if a
   ship sends **no message for 2 h of event time**, emit `DarkVesselAlert(shipId, lastSeen,
   lastLat, lastLon)`. Each new message pushes the deadline (delete the old timer, register a new one).
3. Late events: a side output `late-positions`.

**Expected and the experiments that teach the most:**
- Run it first. Most likely **nothing is late**. Why? Hint: `forBoundedOutOfOrderness` is a
  *periodic* generator (`pipeline.auto-watermark-interval`, 200 ms by default), and 30 records go
  through in far less. Fix it with your own `WatermarkGenerator` that emits in `onEvent`
  (`WatermarkStrategy.forGenerator(...)`, a "punctuated" generator). Remember this when a
  test with a tiny bounded source "doesn't fire".
- Then, with 15 min out-of-orderness, 1003's 01:10 message is **late** (max seen 01:40 → W = 01:25). With
  45 min it isn't. Verify both. (Feed the detector the *raw* stream for this, since `AisCleaner`
  already drops 01:10 as stale.)
- 1003 goes dark after 03:10 → alert when the watermark passes 05:10. **Whose messages advance the
  watermark past 05:10?** Ship 1001's! Watermarks are per channel, not per key. What would happen in
  prod if all ships went silent?
- You'll get 3 alerts: 1002 at 04:30, 1003 at 05:10, 1001 at 11:00. Which one fires *only* because a
  bounded source emits a final `Long.MAX_VALUE` watermark at the end? Is it real?
- Rerun with parallelism 2, then with a source parallelism of 2 (hint: `fromData` is always parallelism 1;
  what would an idle Kafka partition do to the watermark?).
- In the harness, `harness.processWatermark(ts)` drives event time by hand. Read the test that
  proves new messages push the timer back.

---

## Task 8: CHALLENGE, vessel stops (45 m)

Build `StopDetector` combining Tasks 3, 5, 6 and 7, modelled on `GE/vessel_stops/VesselStopProcessor.java`
(phases `NONE → CANDIDATE → OPEN`). **Don't read it until you've designed your own state machine.**

- Speed < 1 kn starts a **candidate**; speed ≥ 1 kn before 1 h of low speed cancels it.
- After 1 h of continuous low speed it becomes an **open stop** (emit `StopStarted`).
- Speed ≥ 1 kn closes it (emit `StopEnded` with the duration).
- Optional: an event-time timer closes stops of ships that went dark for 6 h.
- Pure transition function + state record + thin Flink wrapper. Claude's tests cover the transition
  exhaustively, so design your state machine before you open them: they reveal the edge cases.

**Expected:**
- 1001: stop at the anchorage 01:00–03:00 (open at 02:00, closed at 03:00) and in Rotterdam 04:30–08:00.
- 1002: none.
- 1003: candidate from 01:40. When does it become an open stop, and why not at 02:40?

Then compare with GE's implementation: what did they handle that you didn't?

---

## Task 9: dynamic zones with broadcast state (60 m)

**Concept.** Zones change (analysts edit them, and new "… Complex" super ports appear, see your SSoT work).
GE can't redeploy for each change. **Broadcast state**: a low-volume stream is replicated to
**every** subtask and stored in a `MapStateDescriptor`-backed broadcast state. The high-volume keyed
stream reads it.
`keyedStream.connect(zoneStream.broadcast(descriptor)).process(new KeyedBroadcastProcessFunction<..>())`:
- `processBroadcastElement`: read-write broadcast state, **must be deterministic** (every subtask
  must end up with the same state).
- `processElement`: read-only broadcast state + full keyed state.
Kafka Streams analogue: `GlobalKTable` join.

**Kpler.**
- `GE/geometry_events/BroadcastGeoMatchingProcessor.java`: staged changes in `BroadcastState`, plus
  operator `ListState` for its slice (advanced, skim).
- `GE/spoofing_zones/SpoofingFilter.java`.
- **The bootstrap problem:** AIS can arrive before the zones do. GE solves it with
  `GE/common/flink/BootstrapOperators.java`, `BootstrapReadyState.java` and `BootstrapElementsBuffer.java`
  (buffer until reference data is loaded).

**Do.**
- Add `ZoneUpdate(Zone zone, boolean deleted)` and a zone-update stream: initial 3 zones, then
  "Rotterdam" enlarged to include the anchorage, emitted "mid-stream". Since stream ordering between
  two sources is not deterministic, **you'll see it**. That's the point. Use event time or a bootstrap buffer
  to make it deterministic.
- Replace `ZoneMatcher` with `BroadcastZoneMatcher`.
- Question: what happens to calls that are open in a zone that gets deleted?

---

## Task 10: checkpoints, savepoints, uids (45 m)

**Concept.**
- A **checkpoint** = a consistent snapshot of source positions plus all operator state, taken with
  barriers flowing through the graph (Chandy–Lamport style). On failure, Flink restarts from the last
  one. A **savepoint** = a checkpoint you trigger for upgrades, owned by you.
- State is matched to operators by **`uid`** on restore. Change the auto-generated graph → lose state.
  That's why every stateful GE operator has `.uid(FlinkUIDs.uid(ctx, NAME))`.
- **Max parallelism** (= number of key groups) can never change for existing state.

**Kpler.**
- `CORE/common/flink/FlinkEnvironmentBuilder.java` (~lines 86–96): checkpoint interval and
  `setMaxParallelism`.
- `CORE/common/flink/FlinkUIDs.java`.
- `GE-test/common/flink/SavepointTestMiniCluster.java`: how GE tests restore.
- Bootstrap/backfill UID scoping: `GE/common/flink/BootstrapOperators.java`.

**Do.**
- Add `flink-connector-datagen` and use `DataGeneratorSource` to generate an endless, slow AIS stream
  (say 5 ships, 10 msg/s).
- `env.enableCheckpointing(5_000)`, checkpoints to `file:///tmp/...` (configure the checkpoint dir and
  `RETAIN_ON_CANCELLATION`). Watch them in the Web UI → Checkpoints tab.
- Throw from an operator once (for example, when `shipId == 3` and a static flag is set) and observe the
  restart and the replay. Does your output get duplicates? Why? (`print()` is not a transactional sink.)
- Restore a new run from the retained checkpoint (`execution.savepoint.path`). Then remove a `uid`, or
  change one, and try again. Read the error.

---

## Task 11 (stretch): windows (30 m)

Port congestion: count **distinct ships per zone per hour** with
`keyBy(zoneId).window(TumblingEventTimeWindows.of(Duration.ofHours(1)))
.aggregate(new DistinctShips(), new ProcessWindowFunction<..>())`.
- Why `aggregate` + `ProcessWindowFunction` rather than only `process`? (State size.)
- `allowedLateness` + `sideOutputLateData`.
- Compare with the template's `DailyTemperatureStats` window and with Kafka Streams windows/grace.
- Why does GE use `KeyedProcessFunction` + timers instead of windows? (Calls have no fixed size.)

## Task 12 (stretch): Kafka (60 m+)

Add a `docker-compose.yml` with one Kafka broker. Then:
- A producer writes `SampleData` as JSON to `ais-positions`.
- `KafkaSource` (`OffsetsInitializer.earliest()`, watermark strategy with `withIdleness`) → your
  pipeline → `KafkaSink` to `geometry-events` with `DeliveryGuarantee.EXACTLY_ONCE` and
  `read_committed` consumers.
- Observe: offsets are stored in **checkpoints**, not (only) committed to Kafka. What does
  that mean for consumer-group lag dashboards?
- Kpler: `GE/geometry_events/GeospatialDataSources.java`, `GE/zone_calls/ZoneCallsJob.java`. GE's
  sinks are **Iceberg** (`GE/geometry_calls/GeometryCallsSinks.java`, `GE/common/iceberg/IcebergSinks.java`):
  read them and note how an Iceberg commit is tied to the checkpoint.
