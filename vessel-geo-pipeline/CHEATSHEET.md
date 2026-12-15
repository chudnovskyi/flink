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
