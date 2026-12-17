# Lichess Live Pipeline

**Real-time chess analytics with Flume, Kafka, Spark Structured Streaming, HDFS and Dash.**

An end-to-end big data pipeline that ingests the live [Lichess TV](https://lichess.org/tv) event stream, moves it through Flume and Kafka, archives the raw events in HDFS, cleans and aggregates them in real time with Spark Structured Streaming, and shows the results on a live dashboard.

Everything runs on a **single VMware virtual machine (CentOS 6.5)**, see [Environment](#environment-tested-on).

New here? Start with the **[pipeline walkthrough](Docs/pipeline-walkthrough.md)**, which follows one chess move from Lichess to the dashboard.

<!-- After you add a screenshot to Docs/dashboard.png, uncomment the next line -->
<!-- ![Dashboard](Docs/dashboard.png) -->

---

## Table of contents

1. [Architecture](#architecture)
2. [Data source: Lichess TV](#data-source-lichess-tv)
3. [What the Spark job does](#what-the-spark-job-does)
4. [Dashboard](#dashboard)
5. [Environment (tested on)](#environment-tested-on)
6. [Setup](#setup)
7. [How to run](#how-to-run)
8. [Repository layout](#repository-layout)
9. [Troubleshooting](#troubleshooting)
10. [Known limitations](#known-limitations)
11. [Roadmap](#roadmap)
12. [Credits](#credits)

---

## Architecture

```mermaid
flowchart LR
    A["Lichess TV API<br/>(NDJSON stream)"] -->|"curl"| B["Flume agent a1<br/>exec source"]
    B --> C[("Kafka topic: pipeline<br/>3 partitions")]
    C --> D["Flume agent a2<br/>Kafka source"]
    D --> E[("HDFS<br/>/pipeline/lichess/YYYY-MM-DD")]
    C --> F["Spark Structured Streaming<br/>chess_metrics.py"]
    F --> G[("SQLite<br/>metrics table")]
    G --> H["Dash dashboard<br/>port 8050"]
```

Kafka is the hub, and two independent consumers read from it:

| Path | Flow | Purpose |
|---|---|---|
| **Batch / archive path** | Kafka → Flume agent `a2` → HDFS | Keep every raw event, in one folder per day, for later batch analysis |
| **Real-time path** | Kafka → Spark Structured Streaming → SQLite → Dash | Clean the stream, compute per-minute metrics, show them live |

Each consumer uses its own Kafka consumer group, so they do not interfere with each other.

---

## Data source: Lichess TV

**Endpoint:** `https://lichess.org/api/tv/feed`

It is a long-lived HTTP response that keeps sending one JSON object per line ([NDJSON](https://github.com/ndjson/ndjson-spec)) while a featured game is being played. In our runs it needed no API key and no account, and a plain `curl` can read it:

```bash
curl -N https://lichess.org/api/tv/feed
```

### Event types

The field `t` tells you the event type:

| `t` | Meaning | Fields used by this project |
|---|---|---|
| `featured` | A new game was selected for Lichess TV | counted as "new games" |
| `fen` | A move was played in the current game | `fen`, `lm`, `wc`, `bc` |

Example `fen` event (a real event from our runs):

```json
{"t":"fen","d":{"fen":"1k2r2r/pq1bb1Qp/3pp1p1/1PR1B3/4N3/8/P4PPP/4R1K1 b - - 0 22","lm":"g3e5","wc":32,"bc":32}}
```

| Field | Meaning |
|---|---|
| `fen` | Position of the board after the move, in [FEN notation](https://en.wikipedia.org/wiki/Forsyth%E2%80%93Edwards_Notation). Upper-case letters are white pieces, lower-case are black, digits are empty squares |
| `lm` | Last move, e.g. `g3e5` = a piece moved from g3 to e5 |
| `wc` / `bc` | Seconds left on the white / black clock |

Games we observed started with **60 seconds per player** (the clock is a total budget for the whole game, so the player whose clock reaches 0 loses).

### Why this source

| What we needed | Lichess TV |
|---|---|
| Free, no signup | No key or account needed in our tests |
| A **real push stream**, not polling | Yes, one HTTP connection that keeps delivering events |
| Always on | A featured game is almost always being played, so the stream does not go quiet |
| Plugs **directly into Flume** | Flume has no built-in source for HTTP streams, WebSockets or MQTT. Because Lichess TV works with plain `curl`, Flume's built-in `exec` source can run it with no custom code and no extra client library |
| Light enough for one small VM | Low event rate and tiny JSON messages, which suits a 4 GB machine |
| Interesting to analyse | Clocks and board state give real metrics (time pressure, game phase) |

Alternatives we evaluated and why we did not use them:

- **Polling REST APIs** (for example football score APIs): free plans have request quotas, and live data only exists while matches are being played, so a demo can be empty.
- **MQTT feeds** (a public transport feed we tried): need an MQTT client installed, and on our old CentOS 6 stack the TLS certificate check failed.
- **WebSocket feeds**: also need a client library, which breaks the "Flume reads it directly" goal.

Trade-offs we accept: only **one featured game at a time** (the analytics are intentionally simple), and `fen` events carry **no game id**, so our metrics are aggregates per minute rather than per game.

---

## What the Spark job does

[`Spark/chess_metrics.py`](Spark/chess_metrics.py) reads the Kafka topic and turns raw event lines into five numbers per minute.

### Cleaning steps

1. **Parse**: the Kafka value (bytes) is cast to a string and parsed with `from_json` against a fixed schema. Fields we do not need (player names, ratings) are dropped.
2. **Drop broken messages**: lines that are not valid JSON become null and are removed (`t IS NOT NULL`).
3. **Fix the timestamp**: Flume 1.7 does not set a Kafka record timestamp, so Kafka's `timestamp` column is empty (it shows up as 1970). We stamp each event with the Spark arrival time (`current_timestamp()`), which is close to the real time because the stream is live.
4. **Derive a feature**: `pieces` = number of pieces on the board. We take the board part of the FEN (before the first space), remove everything that is not a letter, and count what is left. A new game has 32 pieces and the number drops as the game progresses.
5. **Separate event types**: `featured` events also contain a FEN and have no clock values, so moves and piece counts are computed from `fen` events only, and `featured` events are only counted as new games.
6. **Ignore missing values**: averages skip nulls automatically, so events without clocks do not distort clock metrics.

### Metrics (1-minute windows)

| Column | Meaning |
|---|---|
| `moves` | Number of moves in the minute (stream activity) |
| `avg_clock` | Average of the two players' remaining seconds |
| `min_clock` | Lowest remaining seconds of any player in the minute (time pressure) |
| `avg_pieces` | Average pieces on the board (lower means games are in the endgame) |
| `new_games` | Number of new games that started |

A 2-minute watermark lets Spark discard old window state, which keeps memory use low. Results are written every 5 seconds with `INSERT OR REPLACE`, because the current minute is updated several times before it closes.

---

## Dashboard

[`Dashboard/dashboard.py`](Dashboard/dashboard.py) is a [Dash](https://dash.plotly.com/) app that reads the SQLite table every 5 seconds and shows:

- Four KPI cards for the latest minute: moves, average clock, lowest clock, average pieces.
- Charts for moves per minute, clock left (average vs lowest), average pieces on board, and new games per minute.

It does no heavy processing. It only reads and displays, so the dashboard and the Spark job can be started and stopped independently.

---

## Environment (tested on)

Everything ran on **one VMware Workstation virtual machine**.

| Item | Version / detail |
|---|---|
| Virtualization | VMware Workstation, single VM |
| OS | **CentOS 6.5** (glibc 2.12) |
| RAM | 3.8 GB (6 GB or more is recommended, see [Troubleshooting](#troubleshooting)) |
| Python | **3.7.4** (Anaconda, `base` environment) |
| Java | OpenJDK 1.8.0_252 for Spark, Kafka and Flume. The Hadoop daemons ran on OpenJDK 1.7 in this VM |
| Apache Flume | 1.7.0 |
| Apache Kafka | 2.5.0 (`kafka_2.12-2.5.0`, Scala 2.12) |
| Apache Hadoop (HDFS only) | 2.7.3 (YARN is not started) |
| Apache Spark | 3.0.1 (Scala 2.12.10) with `spark-sql-kafka-0-10_2.12:3.0.1` |
| Dashboard | Dash 2.9.3, pandas |
| Storage between Spark and dashboard | SQLite (Python standard library) |

**Why Dash + SQLite instead of Grafana + InfluxDB?** The original design used InfluxDB and Grafana. CentOS 6 is end-of-life and its system libraries are old (glibc 2.12), and recent Grafana builds need newer ones, as far as we know. Dash is pure Python and installs with `pip`, so it avoids that risk entirely.

---

## Setup

Assumes Zookeeper, Kafka, Flume, Hadoop (HDFS) and Spark are already installed, and that `KAFKA_HOME`, `FLUME_HOME` and `SPARK_HOME`/`PATH` are set.

**1. Create the Kafka topic**

```bash
cd $KAFKA_HOME
bin/kafka-topics.sh --create --bootstrap-server localhost:9092 \
  --replication-factor 1 --partitions 3 --topic pipeline
```

**2. Create the HDFS folder** (HDFS must be running)

```bash
hdfs dfs -mkdir -p /pipeline/lichess
```

**3. Copy the Flume configs**

```bash
cp Flume/lichess-to-kafka.conf Flume/kafka-to-hdfs.conf $FLUME_HOME/conf/
```

**4. Install the dashboard dependencies**

```bash
pip install -r requirements.txt
```

**5. Download the Spark–Kafka connector (first run only)**

```bash
spark-submit --master local[2] --driver-memory 1g \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.0.1 \
  Spark/chess_metrics.py
```

This downloads the connector jars into `~/.ivy2/jars`. Stop it with `Ctrl+C` after it starts; later runs use the cached jars (see below). Some `bintray` SSL errors in the output are harmless.

**6. Check the database path**

`DB` at the top of `Spark/chess_metrics.py` and `Dashboard/dashboard.py` is set to `/home/bigdata/Desktop/chess_metrics.db`. Change it in **both** files if your path is different.

---

## How to run

Open one terminal per component and start them in this order. Stop a component with `Ctrl+C`, **not** `Ctrl+Z` (`Ctrl+Z` only suspends a program, and it keeps using memory).

**1. Zookeeper**

```bash
cd $KAFKA_HOME
bin/zookeeper-server-start.sh config/zookeeper.properties
```

**2. Kafka**

```bash
cd $KAFKA_HOME
bin/kafka-server-start.sh config/server.properties
```

**3. Flume agent `a1`: Lichess → Kafka**

```bash
$FLUME_HOME/bin/flume-ng agent --conf $FLUME_HOME/conf \
  --conf-file $FLUME_HOME/conf/lichess-to-kafka.conf \
  --name a1 -Dflume.root.logger=INFO,console
```

**4. (Optional) Watch the raw events in Kafka**

```bash
cd $KAFKA_HOME
bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic pipeline
```

**5. HDFS and Flume agent `a2`: Kafka → HDFS**

```bash
start-dfs.sh        # HDFS only, do not start YARN
$FLUME_HOME/bin/flume-ng agent --conf $FLUME_HOME/conf \
  --conf-file $FLUME_HOME/conf/kafka-to-hdfs.conf \
  --name a2 -Dflume.root.logger=INFO,console
```

Check the files after about 2 minutes:

```bash
hdfs dfs -ls -R /pipeline
```

> The file currently being written ends with `.tmp` and may show size 0. Flume closes it every 2 minutes (`rollInterval = 120`).

**6. Spark Structured Streaming job**

Remove old checkpoints first, so Spark does not replay a backlog from a previous run:

```bash
rm -rf /tmp/spark_checkpoints

spark-submit --master local[2] --driver-memory 1g \
  --jars $(ls ~/.ivy2/jars/*.jar | tr '\n' ',' | sed 's/,$//') \
  Spark/chess_metrics.py
```

You should see `batch N -> 1 rows saved` every few seconds. Set `SHOW_RAW = False` in the script to stop printing raw events.

Verify the results:

```bash
python -c "import sqlite3; print(*sqlite3.connect('/home/bigdata/Desktop/chess_metrics.db').execute('select * from metrics order by window_start desc limit 5').fetchall(), sep='\n')"
```

**7. Dashboard**

```bash
python Dashboard/dashboard.py
```

Open `http://<VM-IP>:8050` in a browser on your host machine (get the VM address with `hostname -I`). If the page does not load, the VM firewall may be blocking port 8050. For a throwaway lab VM you can run `sudo service iptables stop`. Let the Spark job run for about 10 minutes so the charts have data.

---

## Repository layout

```
Lichess-live-pipeline/
├── README.md
├── LICENSE
├── requirements.txt
├── .gitignore
├── Flume/
│   ├── lichess-to-kafka.conf     # agent a1: Lichess (curl) -> Kafka
│   └── kafka-to-hdfs.conf        # agent a2: Kafka -> HDFS
├── Spark/
│   └── chess_metrics.py          # streaming job: clean + aggregate -> SQLite
├── Dashboard/
│   └── dashboard.py              # Dash app
└── Docs/
    └── pipeline-walkthrough.md   # one event end to end, components, design decisions, FAQ
```

---

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| Flume log says `No configuration found for this host: a1` and starts an empty agent | The `--name` in the command must match the prefix in the config file. `lichess-to-kafka.conf` uses `a1`, `kafka-to-hdfs.conf` uses `a2` |
| `OutOfMemoryError: unable to create new native thread`, or even `jps` fails | The VM ran out of RAM. Check `free -m` and `jps` for duplicate or stale processes (`Application` = a Flume agent, `ConsoleConsumer`, `SparkSubmit`). Do not start YARN, and increase the VM memory to 6 GB or more |
| Spark: `Failed to find data source: kafka` | The job was started with `python` instead of `spark-submit`, or without the connector jars |
| `bintray` SSL errors while Spark resolves packages | Harmless. The Maven Central jars are downloaded anyway |
| Kafka timestamps show 1970 | Flume 1.7 does not set a record timestamp. The Spark job uses its own arrival time instead |
| `.tmp` file with size 0 in HDFS | Normal while the file is open. It is closed at the next roll |
| Dashboard unreachable from the host | Check the VM IP with `hostname -I`, and the firewall on port 8050 |

---

## Known limitations

- **No Spark batch job yet.** Raw events are archived in HDFS, but the batch analysis on top of them is not implemented.
- **Flume `exec` source has no delivery guarantee.** If the agent stops, events may be lost, and `curl` is restarted automatically (`restart = true`, with `--speed-limit` and `--speed-time` so a stalled connection is detected).
- **Message order is not guaranteed across the 3 Kafka partitions.** This does not affect the aggregated metrics.
- **Timestamps are arrival time, not event time**, because of Flume 1.7 (see above).
- **No deduplication** and no validation of value ranges.
- **Move events have no game id**, so metrics are per minute, not per game.
- **Single node, one VM.** SQLite is used for simplicity and is not meant for concurrent production use.

---

## Roadmap

- Spark batch job on the HDFS archive (daily summaries, saved as Parquet or CSV).
- Move to a newer OS and replace SQLite and Dash with InfluxDB and Grafana, as in the original design.
- Add the game id to `fen` events, so metrics can be computed per game.
- Package the whole stack with Docker Compose.

---

## Credits

Data comes from the public [Lichess API](https://lichess.org/api). This project is not affiliated with Lichess. Please respect their API usage guidelines.

Released under the [MIT License](LICENSE).
