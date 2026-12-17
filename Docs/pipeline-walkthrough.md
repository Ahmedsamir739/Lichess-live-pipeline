# Pipeline walkthrough

This document explains how the pipeline works by following **one chess move** from Lichess to the dashboard, then summarises each component, the design decisions, and the questions people usually ask.

---

## 1. The journey of one event

```mermaid
sequenceDiagram
    participant L as Lichess TV
    participant A1 as Flume a1
    participant K as Kafka topic pipeline
    participant A2 as Flume a2
    participant H as HDFS
    participant S as Spark job
    participant D as SQLite and Dash

    L->>A1: one JSON line per event
    A1->>K: events in batches of 20
    par Archive path
        K->>A2: consumer group flume-hdfs
        A2->>H: daily folder, new file every 2 minutes
    and Real-time path
        K->>S: Structured Streaming, every 5 seconds
        S->>D: 1-minute window metrics
    end
```

Take this event, produced when a player moves a bishop:

```json
{"t":"fen","d":{"fen":"1k2r2r/pq1bb1Qp/3pp1p1/1PR1B3/4N3/8/P4PPP/4R1K1 b - - 0 22","lm":"g3e5","wc":32,"bc":32}}
```

| Step | Component | What happens to the event |
|---|---|---|
| 1 | **Lichess TV** | Sends the line over a long-lived HTTP connection |
| 2 | **Flume agent `a1`** | The `exec` source runs `curl` and treats each output line as one Flume event. It goes through a memory channel and the Kafka sink publishes it to the topic `pipeline` |
| 3 | **Kafka** | Stores the event in one of the 3 partitions of the topic. It stays there until retention removes it, so several consumers can read it independently |
| 4a | **Flume agent `a2`** | A Kafka source (consumer group `flume-hdfs`) reads the event, and the HDFS sink appends it as a text line to `/pipeline/lichess/<date>/chess.<id>`. The file is closed and a new one opened every 120 seconds |
| 4b | **Spark job** | Reads the same event (a different consumer group) and runs the cleaning steps below |
| 5 | **SQLite** | Receives one row per 1-minute window, updated every 5 seconds until the minute ends |
| 6 | **Dash dashboard** | Reads the latest rows every 5 seconds and redraws the cards and charts |

### What Spark does to this event

| Stage | Result |
|---|---|
| Kafka value (bytes) cast to string, then parsed with the schema | `t = fen`, `fen = "1k2r2r/..."`, `lm = g3e5`, `wc = 32`, `bc = 32` |
| Valid JSON? | Yes, so the row is kept (broken lines would be dropped) |
| Timestamp added | `ts` = the moment Spark received the event |
| Pieces counted from the board part of the FEN | `pieces = 22` (letters only, digits and `/` removed) |
| Clock values | average of both clocks = 32, lowest of both clocks = 32 |
| Grouped by the 1-minute window containing `ts` | contributes `+1` to `moves`, and to the averages and the minimum of that minute |

After a minute, the SQLite table has a row like this (illustrative values):

| window_start | moves | avg_clock | min_clock | avg_pieces | new_games |
|---|---|---|---|---|---|
| 2026-12-16 15:10:00 | 24 | 31.5 | 8 | 18.2 | 0 |

---

## 2. Components and their roles

| Component | Role in this project | Config / code |
|---|---|---|
| Lichess TV API | Live source of chess events | `https://lichess.org/api/tv/feed` |
| Flume agent `a1` | Brings the stream into Kafka | `flume/lichess-to-kafka.conf` |
| Kafka (+ Zookeeper) | Central buffer. Decouples the source from the consumers | topic `pipeline`, 3 partitions, replication 1 |
| Flume agent `a2` | Archives raw events into HDFS | `flume/kafka-to-hdfs.conf` |
| HDFS | Long-term storage of the raw events, one folder per day | `/pipeline/lichess/YYYY-MM-DD/` |
| Spark Structured Streaming | Cleans the stream and computes per-minute metrics | `spark/chess_metrics.py` |
| SQLite | Small store between Spark and the dashboard | table `metrics` |
| Dash | Live visualisation | `dashboard/dashboard.py` |

Key settings worth knowing:

- **`a1` source**: `curl -sN --connect-timeout 20 --speed-limit 1 --speed-time 60 ...` with `restart = true`. If the connection drops or stalls for 60 seconds, `curl` exits and Flume starts it again after 10 seconds.
- **`a2` source**: `auto.offset.reset = earliest`, so a new consumer group starts from the oldest event still in Kafka.
- **`a2` sink**: `rollInterval = 120`, `rollSize = 0`, `rollCount = 0`, so files are closed by time only. The open file has the `.tmp` suffix.
- **Spark**: `local[2]`, 4 shuffle partitions (instead of the default 200, to save RAM), 5-second trigger, 2-minute watermark.

---

## 3. Reading the dashboard

### The clock

A chess game is played against a clock. **Each player gets a fixed time budget for the whole game** (the games we observed started with 60 seconds each). A player's clock runs only while it is their turn. A player whose clock reaches zero loses, even if their position is better.

| Dashboard value | How it is computed | What it tells you |
|---|---|---|
| **Avg clock left** | For each move, the average of the two clocks, then the average over the minute | The general time situation |
| **Lowest clock** | For each move, the smaller of the two clocks, then the minimum over the minute | Whether somebody is about to run out of time |

Analogy: cars on a road and their fuel. The average is the typical fuel level, and the lowest is the car closest to empty. When the lowest value approaches 0, a player is almost out of time and play becomes fast and tense. When the average jumps up, a new game has started and the clocks were reset.

### The board (FEN)

`fen` describes the board in one line. The first part is the board, row by row from the top (rank 8) to the bottom (rank 1): upper-case letters are white pieces, lower-case letters are black pieces, and a digit is the number of empty squares.

`1k2r2r/pq1bb1Qp/3pp1p1/1PR1B3/4N3/8/P4PPP/4R1K1` looks like this:

```
8  . k . . r . . r
7  p q . b b . Q p
6  . . . p p . p .
5  . P R . B . . .
4  . . . . N . . .
3  . . . . . . . .
2  P . . . . P P P
1  . . . . R . K .
   a b c d e f g h
```

Letters: `k` king, `q` queen, `r` rook, `b` bishop, `n` knight, `p` pawn. Counting the letters gives the pieces on the board (22 here). A game starts with 32 pieces, so **Average pieces on board** falling means the games are in the middle or end phase, and a jump back up means a new game started.

---

## 4. Design decisions and trade-offs

| Decision | Reason | Trade-off |
|---|---|---|
| Kafka between source and consumers | One copy of the data feeds two independent consumers (archive and real-time), and a slow consumer does not block the other | One more service to run on a small VM |
| Two Flume agents | One agent per hop keeps each config simple (source to Kafka, Kafka to HDFS) | Two JVMs, more memory |
| `exec` source with `curl` | No custom code or extra client library | No delivery guarantee: events can be lost if the agent stops |
| Spark arrival time as the timestamp | Flume 1.7 leaves the Kafka record timestamp empty | Time is when Spark saw the event, not when it happened |
| 1-minute aggregates, not per-game metrics | `fen` events carry no game id | Less detailed analytics |
| SQLite and Dash | Run on the old CentOS 6.5 VM without system packages | Not suited to many concurrent users |
| 3 Kafka partitions | Room for parallel consumers | Order is not guaranteed across partitions. Aggregates are not affected |

---

