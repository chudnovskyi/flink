# vessel-geo-pipeline: learning context (resume file)

Paste or point Claude at this file at the start of a new session to continue where we stopped.

## Goal
Learn Apache Flink (DataStream API, Java) by building a mini geometry-events pipeline, prioritising
what Kpler's GE jobs actually use. The learner knows Java and Kafka (Kafka Streams concepts are a
useful bridge); Flink is new. They went through the geo-events onboarding week (1–4 Dec 2026), which used
`~/IdeaProjects/template-java-flink-1.x/FLINK_LEARNING_GUIDE.md`, so the template's concepts may
ring a bell. This repo is about *writing* Flink code.

## Mentor rules (how Claude should work)
- Act as mentor / pair programmer. Do NOT implement tasks for the learner.
- Flow per task: introduce the concept (with a Kafka Streams analogy and a pointer to real GE code) →
  **Claude writes the task's tests** → learner implements until green → review → explain idiomatic
  Flink vs "Kafka Streams / plain Java habits" → next.
- TDD rule (decided 2026-12-15): the learner does NOT write tests. When the learner starts a task,
  Claude writes its tests (red: they pin the class/method signatures stated in TASKS.md, so they won't
  compile until the learner creates them). Cover the expected results from TASKS.md, edge cases and
  per-key isolation; use plain JUnit for pure logic, `KeyedOneInputStreamOperatorTestHarness` for
  operators, `MiniClusterExtension` + `executeAndCollect` for pipelines. Write tests only for the
  current task, not ahead. Don't leak the implementation in tests. The learner doesn't edit tests;
  disagreements get discussed. Before handing them over, make sure the tests compile against a
  throwaway stub in the scratchpad, never in the repo.
- Before each task, add that task's API/syntax to CHEATSHEET.md (compiled examples, a different problem
  from the task). The learner asked for this on 2026-12-15: concepts alone weren't enough to write code.
- Prefer hints over full solutions; give a full solution only when explicitly asked.
- Ask the "Questions" listed in TASKS.md during review; they target the concepts people commonly
  misunderstand (lazy graph, rolling aggregation, per-key state, periodic watermarks, final MAX watermark,
  uids).
- When introducing a concept, show the matching Kpler code (only Flink repos: geometry-events,
  geometry-events-flink-core, geometry-events-port-calls, geometry-events-backfill-source,
  template-java-flink-1.x). Verify paths/lines before quoting them; they drift.
- Don't run tests unless the learner asks (they run them); compiling is fine. Commit/push only when
  asked. Suggest Conventional Commit messages after each task.
- Kafka/docker come late (Task 12); everything before runs on `fromData` + embedded MiniCluster.

## Stack
- Flink 1.20.3 (same major as GE), Java 17 (`mise.toml` pins temurin-17; GE compiles for 11),
  Maven. Flink deps are compile scope here (local only); GE marks them `provided`.
- Tests: JUnit 5, AssertJ, `flink-test-utils` (MiniClusterExtension), the `flink-streaming-java` and
  `flink-runtime` test-jars (`KeyedOneInputStreamOperatorTestHarness`, `KeyedProcessOperator`).
- JDK 17 needs `--add-opens java.base/java.util=ALL-UNNAMED --add-opens java.base/java.lang=ALL-UNNAMED`
  (already set in surefire/exec; add to IntelliJ run configs by hand).
- Commands: `mvn compile`, `mvn test`, `mvn -Dtest=AisCleanerTest test`,
  `mvn -q compile exec:exec -Dexec.mainClass=vessel.jobs.Task01FirstJob`.
- Web UI on http://localhost:8081 via `LocalEnvironments.withWebUi(parallelism)`.

## Domain (given)
- `AisPosition(int shipId, Instant timestamp, double lat, double lon, double speedKnots)`
- `Zone(id, name, ZoneType{PORT, ANCHORAGE, CHECKPOINT}, minLat, maxLat, minLon, maxLon)` + `contains`
- `SampleData`: zones NLRTM (port), NLRTM-ANCH (anchorage), DOVER (checkpoint); 30 positions in
  arrival order for ships 1001 (anchorage → port), 1002 (Dover transit), 1003 (noisy: dup, late, bad lat,
  bad speed, goes dark at 03:10). Expected results per task are in TASKS.md.

## Layout
```
src/main/java/vessel/
  domain/      AisPosition, Zone, ZoneType (+ records the learner adds)
  data/        SampleData
  jobs/        LocalEnvironments, TaskNN...Job (learner)
  functions/   Flink functions (learner)
src/test/java/vessel/...
TASKS.md       day plan + all task descriptions
```

## Progress
- [x] Task 1: first job (tests green; answers reviewed 2026-12-15)
- [x] Task 2: keyBy, rolling reduce, type system (answers reviewed 2026-12-15)
- [x] Task 3: KeyedProcessFunction + ValueState + harness (AisCleaner) (solution committed 2026-12-15; Claude wrote the first version at the learner's request; questions not yet reviewed)
- [x] Task 4: RichMapFunction zone matching, function serialization, open() lifecycle, Kryo (solution committed 7ce7fa8; Q1 reviewed: learner thought the constructor runs per subtask; Q2/Q3 unanswered)
- [ ] Task 5: enter/exit events (pure transition + KeyedProcessFunction; tests + cheat sheet part 5 written; learner implementing)
- [ ] Task 6: calls, MapState, side outputs
- [ ] Task 7: event time, watermarks, timers (dark vessels)
- [ ] Task 8: CHALLENGE, stops
- [ ] Task 9: broadcast state, dynamic zones
- [ ] Task 10: checkpoints, savepoints, uids
- [ ] Task 11 (stretch): windows
- [ ] Task 12 (stretch): Kafka

## Known traps planted on purpose (SPOILERS: for Claude, learner may skip)
- `Zone` is a record and is NOT `Serializable`: passing `List<Zone>` into a function constructor
  (Task 4) fails at job submission (`NotSerializableException: vessel.domain.Zone`). Fix: `implements Serializable`.
  The harness never serializes functions, so only `ClosureCleaner.ensureSerializable` and the MiniCluster test catch it.
- `ZoneMatch.zoneIds` as `List<String>` is `GenericType<List>` (Kryo). Verified on Flink 1.20.3: an `ArrayList`
  (`Collectors.toList()`) works; an immutable list (`Stream.toList()`, `List.of`) fails after a network hop with a
  bare `NullPointerException` in Kryo; `disableGenericTypes()` throws a clear `UnsupportedOperationException`.
  The harness can't see any of this. `String[]` or a joined `String` avoid Kryo; a custom `TypeInfo` also works.
- Task 5: raw stream without the cleaner (parallelism 1) gives ship 1003 two bogus events: EXIT NLRTM-ANCH 02:10
  (lat 91 → no zone) and ENTER NLRTM-ANCH 02:40 (speed 102, valid location). Verified.
- Task 5: order per ship survives the second `keyBy` only because the first `keyBy` already routed each ship's
  records through one subtask; a `rebalance()` in between (or no first `keyBy`, parallelism > 1) would interleave
  them. Not covered by a test on purpose: it's question 2.
- Task 5: `Types.LIST(Types.STRING)` is the way out of Kryo for state (answers Task 4 q2). A `TypeHint<List<String>>`
  or `TypeInformation.of` still gives `GenericType<List>`. Tests can't see the difference (restore works with Kryo too).
- Periodic watermarks + tiny bounded source = no watermark before the end (Task 7).
- The final `Long.MAX_VALUE` watermark fires every pending event-time timer.
- Without `AisCleaner`, lat 91 produces a bogus EXIT + ENTER for 1003.

## Review notes / learner tendencies
- Task 1–2: solid on the basics. Took the style feedback at once (2 spaces, `5.0`, ternary, `soFar`/`next`).
- Left a `Thread.sleep` inside the function under test (Task 2): exploration hacks belong in `main`.
- Skipped `disableGenericTypes()` in `main` (Task 2 step 2): the tests cover it, check if it was understood.
- Answers describe mechanism well but sometimes miss the *why* (Task 2 Q1: why emit per record).
- Terminology to reinforce: key group, rescale (not "rebalance"), subtask, accumulated state.
- Task 3 (2026-12-15): tests written (`PositionValidatorTest`, `AisCleanerTest`, `Task03CleaningJobTest`),
  cheat sheet part 3 added; learner implementing.
- Task 3 solution: committed `AisCleaner` with `System.out.println` per record ("[ERROR] Old position..."). Fine while
  exploring, but remove before moving on: noisy, mislabelled severity, and drops are expected behaviour. Use a logger
  (GE: slf4j) or a metrics counter when it matters.
- Task 4 (2026-12-15): tests written (`ZoneMatcherTest`, `Task04ZoneMatchingJobTest`), cheat sheet part 4 added.
- Task 5 (2026-12-15): tests written (`ZoneTransitionsTest`, `GeometryEventsDetectorTest`, `Task05GeometryEventsJobTest`), cheat sheet part 5 added.
