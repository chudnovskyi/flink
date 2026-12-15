# Flink DataStream API cheat sheet (Flink 1.20, Java)

Syntax you need for the tasks, growing task by task. The examples use the sample AIS data but solve
*different* problems from the tasks, so the task itself is still yours to write.

---

## Part 1: basics (Task 1)

### The shape of every Flink program

```java
public static void main(String[] args) throws Exception {
  StreamExecutionEnvironment env = LocalEnvironments.withWebUi(2); // 1. environment
  DataStream<AisPosition> positions = env.fromData(SampleData.positions()); // 2. source
  DataStream<String> result = positions.filter(...).map(...); // 3. transformations
  result.print(); // 4. sink
  env.execute("my-job"); // 5. run. Before this line, nothing has happened
}
```

Steps 2–4 only **describe** the job. Each call returns a new `DataStream` describing "the stream after
this step"; no data flows yet. `execute` submits the description to Flink and blocks until the
job ends (a bounded source like `fromData` ends; Kafka never does).

### `DataStream<T>` is like a Java `Stream<T>`, but infinite and distributed

| Java Streams | Flink | Notes |
|---|---|---|
| `list.stream()` | `env.fromData(list)` | Also `env.fromData(a, b, c)`. |
| `.filter(p -> ...)` | `.filter(p -> ...)` | Keep the records where the lambda returns `true`. |
| `.map(p -> ...)` | `.map(p -> ...)` | Exactly one output per input; the output type can change. |
| `.flatMap(p -> stream)` | `.flatMap((p, out) -> out.collect(...))` | 0..N outputs per input, pushed into a `Collector`. |
| `.forEach(System.out::println)` | `.print()` | A sink. Prefixes each line with the subtask number: `2> ...`. |
| `.collect(toList())` | `.executeAndCollect()` | Runs the job and brings the results back to your code. Tests use it. |
| runs immediately, single thread | runs on `execute()`, N parallel copies | |

### Transformations: lambda style (most common)

```java
static DataStream<String> shipsNearRotterdam(DataStream<AisPosition> positions) {
  return positions
      .filter(p -> p.lat() > 51.8 && p.lat() < 52.2) // DataStream<AisPosition>
      .map(p -> "ship " + p.shipId() + " at " + p.lat() + "," + p.lon()); // DataStream<String>
}

DataStream<Integer> ids = positions.map(AisPosition::shipId); // method references work too
```

`AisPosition` is a record, so its fields are read with `p.lat()`, `p.shipId()`, not `getLat()`. In
string concatenation, an `Instant` prints as `2026-12-01T00:00:00Z` and a `double` prints as `12.0`.

### Transformations: class style (needed later, once a function has state or `open()`)

```java
class IsMoving implements FilterFunction<AisPosition> {
  @Override
  public boolean filter(AisPosition p) {
    return p.speedKnots() > 0.5;
  }
}

class ToShipId implements MapFunction<AisPosition, Integer> { // <input, output>
  @Override
  public Integer map(AisPosition p) {
    return p.shipId();
  }
}

positions.filter(new IsMoving()).map(new ToShipId());
```

A lambda and a class are the same thing to Flink. The class form is where `RichMapFunction`,
`KeyedProcessFunction` and the others come in later.

### flatMap and the `.returns(...)` gotcha

```java
DataStream<String> words = lines
    .flatMap((String line, Collector<String> out) -> {
      for (String w : line.split(" ")) {
        out.collect(w); // emit 0..N records
      }
    })
    .returns(Types.STRING); // required here, see below
```

Flink must know each stream's element type to serialize records between workers. Java erases
generics in lambdas, so when the output type is hidden inside a generic (`Collector<String>`,
`Tuple2<..>`, `List<..>`), Flink can't see it, and the job fails with *"could not be determined
automatically ... use returns(...)"*. Add `.returns(Types.STRING)` /
`.returns(TypeInformation.of(MyRecord.class))`. A plain `map` returning a `String` or a record is fine
without it.

### Per-operator settings (chain them right after the operator)

```java
positions
    .filter(new IsMoving())
    .name("is-moving") // label shown in the Web UI
    .setParallelism(1) // this operator only; env.setParallelism(n) sets the default
    .disableChaining(); // don't fuse it with its neighbours (Web UI experiment)
```

### Running

| | |
|---|---|
| `env.execute("name")` | Run the job; blocks until a bounded job finishes. |
| `stream.executeAndCollect()` | Run, and return a `CloseableIterator<T>` of the results (tests). |
| `LocalEnvironments.withWebUi(n)` | Our helper: local cluster + UI on http://localhost:8081, parallelism n. |
| `StreamExecutionEnvironment.getExecutionEnvironment()` | "Whatever cluster I'm in": a local one from `main`, the MiniCluster in tests, the real cluster in prod. GE uses this. |

### Imports you'll need in Task 1

```java
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import vessel.data.SampleData;
import vessel.domain.AisPosition;
```
(IntelliJ adds them with Alt+Enter. Pick the `org.apache.flink.streaming.api...` ones.)

---

## Part 2: keyed streams and reduce (Task 2)

### `keyBy`: from `DataStream` to `KeyedStream`

```java
KeyedStream<AisPosition, Integer> byShip = positions.keyBy(AisPosition::shipId);
//          ^ record type  ^ key type
```

- `keyBy` takes a **key selector**: a function from record to key. A method reference or lambda is
  enough: `keyBy(p -> p.shipId())`.
- Every record with the same key goes to the same parallel subtask. Records are **hash-partitioned**
  over the network, which is why a `keyBy` always splits your chain into a new box in the Web UI.
- The key must have a stable `hashCode`/`equals`: use `Integer`, `Long`, `String` or a record of those. Never
  an array, an enum (its hash differs between JVMs, so a restore breaks), or a POJO without `hashCode`.
- A `KeyedStream` is still a stream: you can `.map`, `.filter` and `.print()` on it, but
  its special methods (`reduce`, `maxBy`, `process`, later) work **per key**.

Class style, when you need one (rare for key selectors):
```java
class ByShip implements KeySelector<AisPosition, Integer> {
  @Override
  public Integer getKey(AisPosition p) {
    return p.shipId();
  }
}
positions.keyBy(new ByShip());
```

### `reduce`: a rolling aggregation per key

```java
DataStream<AisPosition> latest =
    positions.keyBy(AisPosition::shipId).reduce((older, newer) -> newer);
//                                                ^ so far   ^ new record
```

`ReduceFunction<T>` takes two `T` and returns one `T`:
- 1st argument: what was accumulated **for this key** so far (Flink keeps it in state for you).
- 2nd argument: the record that has just arrived.
- The returned value becomes the new accumulated value **and is emitted downstream immediately**.
- The first record of a key is emitted as it is, without calling your function.
- Input and output type must be the same. Need a different output type? That's `aggregate` (Task 11)
  or a `KeyedProcessFunction` (Task 3).

Class style:
```java
class FurthestNorth implements ReduceFunction<AisPosition> {
  @Override
  public AisPosition reduce(AisPosition soFar, AisPosition next) {
    return next.lat() > soFar.lat() ? next : soFar; // returning an existing record is fine
  }
}
positions.keyBy(AisPosition::shipId).reduce(new FurthestNorth());
```

Because an endless stream has no "last record of this key", `reduce` emits **once per input record**.
A bounded stream (like ours) doesn't change that. If you only want the final value per key, take the
last record per key yourself (in a test, group `executeAndCollect()` results).

### Built-in shortcuts on a `KeyedStream`

```java
keyed.maxBy("speedKnots");   // whole record with the max value of the field (POJO field name)
keyed.minBy("speedKnots");
```
After Task 2 passes, swap your `reduce` for `maxBy("speedKnots")` and compare: the same result? The same
on ties? Field names are plain strings, so a typo fails at **job start**, not at compile time. That's
why GE writes functions.

### Types: what Flink does with your records

```java
env.getConfig().disableGenericTypes();                 // fail instead of falling back to Kryo
TypeInformation<AisPosition> t = TypeInformation.of(AisPosition.class);
System.out.println(t);                                 // PojoType<vessel.domain.AisPosition, fields = [...]>
```

| `TypeInformation` | Meaning | Serialized with |
|---|---|---|
| `PojoTypeInfo` | records and POJOs whose fields are all analysable | Flink's `PojoSerializer`: fast, supports state evolution |
| `GenericTypeInfo` | anything Flink can't analyse | **Kryo**: slow, and breaks state evolution |

Lists, maps, `Optional` and your own non-record classes without a public no-arg constructor tend to
end up generic. With `disableGenericTypes()`, that becomes an exception at job start that names the type.

---

## Part 3: `KeyedProcessFunction` and `ValueState` (Task 3)

### The skeleton

`KeyedProcessFunction<K, IN, OUT>` is a class you extend, for a stream that went through `keyBy`.
This example emits a position only if the ship is faster than at its previous position (the first
position of a ship always passes):

```java
public class SpeedingUp extends KeyedProcessFunction<Integer, AisPosition, AisPosition> {
  //                                                  ^ key      ^ in         ^ out

  private transient ValueState<Double> previousSpeed; // a handle, not the value itself

  @Override
  public void open(OpenContext openContext) {          // once per parallel subtask, before any record
    previousSpeed =
        getRuntimeContext().getState(new ValueStateDescriptor<>("previousSpeed", Types.DOUBLE));
  }

  @Override
  public void processElement(AisPosition p, Context ctx, Collector<AisPosition> out)
      throws Exception {
    Double previous = previousSpeed.value();           // null if this ship has no value yet
    if (previous == null || p.speedKnots() > previous) {
      out.collect(p);                                  // emit: 0, 1 or many times per record
    }
    previousSpeed.update(p.speedKnots());              // store for the next record of THIS ship
  }
}
```

Wiring it in:
```java
positions
    .keyBy(AisPosition::shipId)
    .process(new SpeedingUp())
    .name("speeding-up")   // label in the Web UI
    .uid("speeding-up");   // stable identity of the operator's state (Task 10); set it on every stateful operator
```

### What each piece does

| Piece | Notes |
|---|---|
| `ValueState<T>` | **One value per key.** The same field `previousSpeed` gives ship 1001's value while a record of ship 1001 is processed, and ship 1002's value for a record of ship 1002. You never pass the key. |
| `state.value()` | Current value for the current key, or `null` if none yet. Handle `null` explicitly (a `Double`, not a `double`). |
| `state.update(v)` | Set the value for the current key. |
| `state.clear()` | Remove it (the next `value()` returns `null`). |
| `ValueStateDescriptor<>(name, typeInfo)` | The state's **name** and its type. The name identifies the state in checkpoints, so renaming it later loses the data. |
| `Types.INSTANT`, `Types.LONG`, `Types.DOUBLE`, `Types.STRING`, `Types.INT` | From `org.apache.flink.api.common.typeinfo.Types`. For your own records use `TypeInformation.of(MyRecord.class)`. |
| `Collector<OUT> out` | `out.collect(x)`. Call it 0..N times. Not calling it **is how you drop a record**. |
| `ctx.getCurrentKey()` | The key of the record being processed. Timers and side outputs live on `ctx` too (Tasks 6–7). |
| `open(OpenContext)` | Flink 1.20's form. GE still has the older, deprecated `open(Configuration)`. Both work. |
| `transient` | On fields that hold state handles. It's related to the first question of this task. |

### Rules of thumb

- Create state handles in `open()`, never in the constructor and never as a plain `new`.
- `processElement` declares `throws Exception` because `state.value()` and `update()` do.
- Don't keep per-ship data in a normal Java field (a `HashMap`, a counter): it isn't saved by
  checkpoints and is lost on restart. One of the tests catches that.
- Order of operations matters when state is involved. Decide first whether a record is accepted,
  then update state **only for accepted records**, then emit.

### NaN hint for the validator

Every comparison with `NaN` is `false`: `Double.NaN < 0`, `Double.NaN > 90` and `Double.NaN == Double.NaN`
are all `false`. A check written as `lat < -90 || lat > 90` therefore **accepts** NaN as "not out of
range". Think about which way round to write the check so that NaN fails it.

### Reading the harness test

`AisCleanerTest` runs your function without a job:
```java
var harness = new KeyedOneInputStreamOperatorTestHarness<>(
    new KeyedProcessOperator<>(new AisCleaner()), AisPosition::shipId, Types.INT);
harness.open();                                              // calls your open()
harness.processElement(position, position.timestamp().toEpochMilli()); // one record, one key
harness.extractOutputValues();                               // everything emitted so far
OperatorSubtaskState snapshot = harness.snapshot(1L, 1L);    // what a checkpoint would store
```
A second harness with `initializeState(snapshot)` before `open()` simulates a restart. That's how GE tests
recovery (`GE-test/common/flink/OperatorRecoveryTestUtils.java`).

---

## Part 4: rich functions, function serialization, Kryo (Task 4)

### `RichMapFunction`: a `map` with a lifecycle

```java
public class WatchedShipTagger extends RichMapFunction<AisPosition, String> {
  //                                                    ^ in         ^ out

  private final List<Integer> watchedShipIds;   // set in the constructor: must be Serializable
  private transient Set<Integer> watched;       // built in open(): never serialized

  public WatchedShipTagger(List<Integer> watchedShipIds) {
    this.watchedShipIds = watchedShipIds;
  }

  @Override
  public void open(OpenContext openContext) {   // once per parallel subtask, before the first record
    watched = new HashSet<>(watchedShipIds);
  }

  @Override
  public String map(AisPosition p) {            // once per record. Exactly one result.
    return p.shipId() + (watched.contains(p.shipId()) ? " WATCHED" : "");
  }
}
```

Using it: `positions.map(new WatchedShipTagger(List.of(1001, 1003))).name("tagger").uid("tagger")`.

| | `MapFunction` | `RichMapFunction` | `RichFlatMapFunction` |
|---|---|---|---|
| Method | `map(in)` returns 1 out | same | `flatMap(in, Collector out)`: 0..N outputs |
| `open()` / `close()` | no | yes | yes |
| `getRuntimeContext()` | no | yes (metrics, parallelism, subtask index) | yes |
| Keyed state | no | no, only on a keyed stream | no, only on a keyed stream |

A lambda is enough until you need `open()`; then switch to the class.

### Where does what run?

```
main() on your machine            constructor runs here, once
   │  Flink serializes the function object (Java serialization)
   ▼
each parallel subtask (TaskManager)  deserialized copy → open() once → map() per record → close()
```

- Parallelism 2 means **2 copies** of the function, each with its own `open()`.
- Anything reachable through a **non-`transient` field** must be `java.io.Serializable`, **including
  the things inside a collection**. If not, the job fails at submission with `NotSerializableException:
  <the class>`.
- A `record` is **not** `Serializable` automatically. It must declare `implements java.io.Serializable`.
- `transient` fields are skipped by serialization and come back `null`: build them in `open()`.
- `List.of(...)`, `Arrays.asList(...)` and `ArrayList` are serializable lists.

### Checking serializability in a test

```java
ClosureCleaner.ensureSerializable(new ZoneMatcher(zones));        // throws InvalidProgramException
ZoneMatcher copy = InstantiationUtil.clone(new ZoneMatcher(zones)); // serialize + deserialize
```
(`org.apache.flink.api.java.ClosureCleaner`, `org.apache.flink.util.InstantiationUtil`.)

### Failing fast in `open()`

An exception thrown from `open()` fails the job at start, before the first record: use it for
configuration and reference data that must be valid (`throw new IllegalArgumentException(...)`).

### Records on the network: Kryo

Records cross the network between subtasks (after a `keyBy`, a parallelism change, or into a collecting
sink) and are serialized with Flink's own type-specific serializers. When a **field's type** is one Flink
can't analyse, that field falls back to **Kryo**, shown as `GenericType<...>`:

```java
System.out.println(TypeInformation.of(MyRecord.class));
// PojoType<..., fields = [position: PojoType<...>, zoneIds: GenericType<java.util.List>]>
```

- Kryo needs to *recreate* the object. It can't rebuild every class: immutable collections are a classic
  failure (on Flink 1.20 it shows up as a confusing `NullPointerException` on the receiving side).
- `env.getConfig().disableGenericTypes()` turns the silent fallback into a clear error at job start.
- The test harness **does not serialize anything**, so it never shows these problems. A job on a
  MiniCluster does.
- Ways out: choose a field type Flink analyses (arrays like `String[]` and primitives/boxed types are
  fine), or supply your own type information. In record `equals`, an array compares by identity, which is
  a cost to know about.

### Harness for non-keyed operators

```java
try (var harness = new OneInputStreamOperatorTestHarness<AisPosition, ZoneMatch>(
    new StreamMap<>(new ZoneMatcher(zones)))) {      // StreamMap wraps a MapFunction
  harness.open();                                    // calls your open()
  harness.processElement(position, position.timestamp().toEpochMilli());
  List<ZoneMatch> out = harness.extractOutputValues();
}
```

---

## Part 5: pure transition function + keyed state (Task 5)

### The pattern: logic without Flink, a thin wrapper with Flink

Put the decision in a plain static method that takes the previous state and the new input and returns
what to do. The Flink function only loads state, calls it, stores the result and emits. This example
reports when a ship crosses the 5-knot line:

```java
public class SpeedCrossingDetector extends KeyedProcessFunction<Integer, AisPosition, String> {

  // Pure: no Flink types, no state access. Test it with plain JUnit, every case, in milliseconds.
  static Optional<String> crossing(boolean wasFast, boolean isFast) {
    if (!wasFast && isFast) return Optional.of("SPEEDED_UP");
    if (wasFast && !isFast) return Optional.of("SLOWED_DOWN");
    return Optional.empty();
  }

  private transient ValueState<Boolean> wasFast;

  @Override
  public void open(OpenContext openContext) {
    wasFast = getRuntimeContext().getState(new ValueStateDescriptor<>("wasFast", Types.BOOLEAN));
  }

  @Override
  public void processElement(AisPosition p, Context ctx, Collector<String> out) throws Exception {
    boolean before = Boolean.TRUE.equals(wasFast.value()); // null = never seen: decide what that means
    boolean now = p.speedKnots() > 5.0;
    crossing(before, now).ifPresent(out::collect);          // emit 0 or 1 events
    wasFast.update(now);                                    // store for the next record of THIS ship
  }
}
```

Two habits worth copying:
- **Handle `null` at the boundary.** `state.value()` returns `null` for a key with no state yet. Convert it
  once, in the wrapper, so the pure function never sees `null`.
- **Emit many events from one record:** `events.forEach(out::collect);`, or a loop calling `out.collect(e)`.

### State that holds a collection: give it a real type

`ValueState<List<String>>` needs a `TypeInformation<List<String>>` for the descriptor:

```java
new ValueStateDescriptor<>("previousZoneIds", Types.LIST(Types.STRING)); // Flink's own list serializer
```

| You write | Flink serializes with | Notes |
|---|---|---|
| `Types.LIST(Types.STRING)` | `ListSerializer` | Native: no Kryo, state can evolve. Any `List` implementation works when writing; you read back an `ArrayList`. |
| `Types.MAP(Types.STRING, Types.INT)` | `MapSerializer` | Same idea for maps. |
| `Types.OBJECT_ARRAY(Types.STRING)` | array serializer | `String[]`. |
| `TypeInformation.of(new TypeHint<List<String>>() {})` | Kryo (`GenericType`) | Flink can't see through the interface here. |
| `TypeInformation.of(MyRecord.class)` | `PojoSerializer` | For your own records, as in Task 3. |

(`Types` is `org.apache.flink.api.common.typeinfo.Types`.) Remember Task 4: the same problem as a
field inside a record in the *stream* is harder to avoid. In *state*, you pick the type yourself.

### Keying by something inside the record

```java
matches.keyBy(m -> m.position().shipId())       // key = a nested value; the lambda returns Integer
```

The lambda's return type must be something Flink can analyse (`Integer`, `String`, a record of those).

### `reinterpretAsKeyedStream` (experiment 2 only)

```java
KeyedStream<ZoneMatch, Integer> keyed =
    DataStreamUtils.reinterpretAsKeyedStream(matches, m -> m.position().shipId());
```

It tells Flink "this stream is **already** partitioned exactly like a `keyBy` on this key", so no shuffle
happens. If you're wrong, records land on subtasks that don't hold their key's state, and the results
are silently wrong. It's `org.apache.flink.streaming.api.datastream.DataStreamUtils`.

### Testing the wrapper

Same keyed harness as Task 3 (`KeyedOneInputStreamOperatorTestHarness`), with `m -> m.position().shipId()` as
the key selector. The restore pattern (`snapshot` → new harness → `initializeState` → `open`) works the
same way for any state.
