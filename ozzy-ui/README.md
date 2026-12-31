# ozzy-ui

Administration of running [Ozzy](https://github.com/paddor/ozzy) brokers over
their `admin` endpoints:

- `ozzy-tui` shows a deployment live in the terminal, says what is wrong with
  it, and changes topics, groups, and principals.
- `ozzy-admin` runs one command and prints the answer, for scripts and
  monitoring. See [Commands](#commands).

## Run

```bash
ozzy-tui --config deployment.toml                    # every broker
ozzy-tui --config deployment.toml --broker broker-0  # one of them
ozzy-tui ipc://@ozzy-admin
```

- Each broker needs an `admin` endpoint. An `ipc://` one is reachable from its
  own host. A `tcp://` one is reachable from others; only brokers with a
  `public_key` may have it.
- Without keys in the deployment, anyone who can connect is an admin.
- With keys, `--key FILE` names your secret key file. `--config` knows the
  brokers' public keys; with an endpoint, add `--broker-key`:

  ```bash
  ozzy-tui --config deployment.toml --key ops.key
  ozzy-tui tcp://10.0.0.1:7200 --key ops.key --broker-key '<public key>'
  ```

- A key without administrator rights sees only what its principal may observe.
- Records come from the brokers' client endpoints, which `--config` names. The
  host you are on has to reach them, and your key needs the right to read the
  topic; an admin's has it.
- `--interval-ms` sets the refresh interval, 1000 by default. Rates are per
  second between two refreshes, measured by the broker's uptime.
- To try every screen with live traffic, follow
  [Try it](https://github.com/paddor/ozzy/blob/main/GETTING_STARTED.md#try-it):
  `ozzy quickstart` runs a broker and the `ozzy_demo` example of `ozzy-broker`
  writes and reads as group `workers`.

## Screens

| Key | Screen | Shows |
| --- | --- | --- |
| `1` | Overview | What is wrong, with a hint for each problem; every broker's link, load, and clients; the last minutes of traffic; the selected broker's facts, average times, storage devices, and key counters |
| `2` | Topics | Every topic with its traffic, size, state, retention, deduplication window, and maximum delay; `n` creates one, `e` changes how much a created one keeps, `p` gives it more partitions, `d` deletes it |
| `3` | Partitions | Each partition's leader, state, record offsets, rates, size, producers, dedup fill, and pending work; the selected one's limits |
| `4` | Replication | The links between brokers, repair counters, how far each broker is behind on each partition, and the journal positions of the selected partition's copies |
| `5` | Groups | Consumer groups with their lag, how it changes, and records they missed; the selected group's members, where they are, and cursors; `e` has it go on from elsewhere, `d` deletes it |
| `6` | Clients | Every connected client: whose key it holds, its address, whether it writes or reads, how long it has been connected, its brokers and consumer groups |
| `7` | Principals | Who may do what, in a deployment with keys; `n` creates one, `e` changes one, `d` deletes one. Only an admin gets them |
| `8` | Logs | The last 64 diagnostics of every broker, newest first; the selected message in full |
| `9` | Counters | Every event counter of one broker, totaled or for one thread |
| `0` | Records | What one partition holds, 100 records at a time: offset, when it was made, size, ID, and content; the selected record in full. Enter on a partition opens it with the newest records, Enter on a group's cursor with the next one the group has to do |

A single broker has no Replication screen, and a deployment without keys no
Principals screen. The screens after them move up. Records is there while a
partition is open.

| Key | Does |
| --- | --- |
| Tab, Shift+Tab, `0` to `9` | Go to another screen |
| Arrows, PgUp, PgDn, Home, End, or `j` `k` `g` `G` | Select a line |
| Left, Right, or `h` `l` | Go to the other table of the screen |
| Enter | Show more: a problem's screen, a topic's partitions, a group's cursors, a partition's records, or a whole record |
| Left, Right, `o` | With records: show older ones, newer ones, or those from an offset on |
| `/` | Show only lines that contain every typed word. Enter keeps the filter, Esc shows all lines again |
| `s`, `S` | Sort by the next column; reverse the order |
| `b` | Turn to the next broker, for its facts, repairs, and counters |
| `m` | Move a leader: that of the selected partition, or all of the selected broker on the Overview screen |
| `M` | Spread the leaders evenly over the brokers |
| `z` | Show counters that are zero |
| `r`, `?` | Refresh now; list the keys |
| `q` | Quit |

- A click selects a tab or a line, or sorts by a column title; the wheel
  scrolls. Hold Shift to select text instead.
- Deletions and moves ask first. Only `y` confirms. `m` in answer to a move
  proposes the other broker.
- Records show as text, or in hex after `0x` if they are not. `r` reads the same
  page again. When a record was made comes from its ID, in UTC; records of
  Kafka's idempotent producers do not say.
- A command goes to the selected broker, or to another one while that is not
  connected. Its effect reaches every broker. Only a move goes to the leader.
- The Topics form asks for a name and a partition count; the other fields may
  stay empty. Ages take `s`, `m`, `h`, or `d`, as in `7d`; sizes take `KiB` to
  `TiB`, as in `50GiB`. It needs `[runtime_topics]` in the deployment.
- A group can go on from its earliest records, the end, or an offset, on all
  partitions or on one. It then repeats or skips records, so this asks first.
  Stop its members before: a group with members refuses.
- Topics of the configuration cannot be changed or deleted here. Lower limits
  for a topic ask first, because older records go for good.
- The Principals form takes several keys and topic patterns per field, with
  spaces between them. A pattern is a topic name, or a prefix and `*`. Two keys
  let a client's key rotate without a gap.
- A password makes the principal a user of the
  [Kafka gateway](https://github.com/paddor/ozzy/blob/main/gateways/kafka/README.md#users),
  with the consumer groups it may use. The form never shows a password: empty
  keeps the one there is, and `-` removes it. Gateway is `yes` for the
  gateways' own principal.
- In a form, Up, Down, and Tab move between fields, Enter sends, Esc cancels.
- Narrow terminals hide the less important columns.

## What counts as a problem

| Level | Problem |
| --- | --- |
| critical | A partition without a leader, or one that does not serve yet |
| critical | A single broker that is not reached, or does not answer |
| critical | Two of three brokers not reached, or silent, while the one that is left has no link to them: no write is confirmed |
| critical | I/O operations that fail now, or clients refused at `max_clients` |
| critical | A storage device with less than 3% free, or 16 GiB on a large one |
| warning | One of several brokers not reached, or silent |
| warning | A link between two brokers that is down |
| warning | A broker that lost stores, until all its copies vote again |
| warning | A replica at least 1,000 operations and 5 seconds of traffic behind |
| warning | A replica that needs its leader's checkpoint to catch up, but has no room or memory for it, or can never take it |
| warning | Clocks that disagree, 90% of `max_clients`, or 90% of a deduplication index |
| warning | Disk reads, writes, or syncs that take over 100 ms now |
| warning | A storage device with less than 10% or 64 GiB free, or with less than its topics may still take under their retention |
| warning | I/O operations that failed before, appends refused now, silent shards, errors logged in the last 10 minutes |
| warning | A topic that some brokers have ready and others do not |
| warning | Connections refused now because of their key; the log names it and says why |
| warning | A group that lost records to retention, has records to read and no members, or falls behind by a minute of traffic and more |

A silent broker is connected but left a request unanswered for 5 s: it hangs,
or its host is gone without a word. What it said before no longer counts.

The console knows only what the connected brokers say. Watch all of them:
one broker of three cannot tell whether the others only fail to reach it. The
brokers you do not name count as running.

## Commands

```bash
ozzy-admin --config deployment.toml status
ozzy-admin --config deployment.toml --json partitions
ozzy-admin --config deployment.toml read orders/0 --since 2h --count 20
ozzy-admin --config deployment.toml reset-group orders billing --since 2h
ozzy-admin ipc://@ozzy-admin create-topic events --partitions 4 --retention-age 7d
ozzy-admin ipc://@ozzy-admin set-retention events --age 1d --bytes 50GiB
ozzy-admin ipc://@ozzy-admin set-partitions events --partitions 8
```

| Command | Does |
| --- | --- |
| `status` | Lists the brokers and what is wrong |
| `metrics` | Prints [metrics for Prometheus](#metrics), or serves them with `--listen ADDRESS` |
| `topics`, `create-topic`, `delete-topic` | List topics, create one, delete a created one |
| `set-retention` | Changes how much every partition of a created topic keeps; an omitted limit stays, 0 removes it |
| `set-partitions` | Gives a created topic more partitions. It never has fewer again, and keys go to other partitions |
| `partitions` | Lists partitions with their leader, offsets, size, and which brokers are behind by how many operations |
| `read` | Shows the newest records of a partition, or those from `--from OFFSET` or `--since AGE` on |
| `move-leader`, `drain`, `balance` | Have another broker lead one partition, move every leader off a broker, spread the leaders evenly |
| `groups`, `delete-group` | List consumer groups with their lag, delete one |
| `reset-group` | Has a group without members go on from `--earliest`, `--latest`, `--offset OFFSET`, or `--since AGE`, on every partition or one |
| `devices` | Lists every broker's storage devices with their free space, what their partitions take, and how much more retention lets them take |
| `clients` | Lists the connected clients, whose they are, and where they come from |
| `principals`, `set-principal`, `remove-principal`, `reset-principals` | List principals, set one's keys and rights, remove one or all |

- It connects as `ozzy-tui` does. A command that changes something goes to
  the first broker that is connected.
- `status` exits with 0 when nothing is wrong, 1 for warnings, and 2 when
  something is critical. The other commands exit with 1 when the broker refuses
  or does not answer.
- `groups` asks again for up to 5 s while a partition does not show its records,
  or only a copy that is behind does. Then it exits with 1 and names those left,
  as their lag is not known.
- `--json` prints one JSON document in place of the text: a list of objects
  with plain numbers in bytes, milliseconds, and records.
- `read` cuts a long record. With `--json` it has all of it: each part as a
  string, or as `{"hex": ...}` if it is not text.
- `ozzy-admin help COMMAND` lists the options.
- `set-principal` replaces everything the principal had, except its password:
  that stays until `--password-file FILE` sets another (`-` reads it from
  standard input) or `--no-password` removes it.
- `reset-principals --yes` removes every principal. It also ends the lockout
  after a damaged catalog entry, and clears what clients wrote to the catalog
  before the deployment had keys.

## Metrics

One `ozzy-admin` serves the metrics of every broker to Prometheus, or to
anything else that reads its text format:

```bash
ozzy-admin --config deployment.toml metrics --listen 127.0.0.1:9464
curl http://127.0.0.1:9464/metrics
```

| Metric | Labels | Is |
| --- | --- | --- |
| `ozzy_up` | `broker` | 1 while the broker answers |
| `ozzy_problems` | `severity` | How many problems of [each level](#what-counts-as-a-problem) there are now |
| `ozzy_uptime_seconds`, `ozzy_clients`, `ozzy_clients_limit` | `broker` | Time since its start, connected clients, and how many it takes |
| `ozzy_link_up` | `broker`, `to` | 1 while a broker is connected to another one |
| `ozzy_device_bytes`, `ozzy_device_free_bytes` | `broker`, `device` | Size of a storage device, and what is left for the broker |
| `ozzy_partition_leader`, `ozzy_partition_behind_operations` | `broker`, `topic`, `partition` | 1 for the broker that leads, and how far each copy is behind |
| `ozzy_partition_serves`, `ozzy_partition_first_offset`, `ozzy_partition_next_offset`, `ozzy_partition_bytes` | `topic`, `partition` | Whether clients are served, which records there are, and what one copy takes |
| `ozzy_partition_damaged_segments` | `broker`, `topic`, `partition` | Segments of a copy that a storage check found damaged |
| `ozzy_group_members` | `topic`, `group` | Members of a consumer group |
| `ozzy_group_lag_records`, `ozzy_group_missed_records` | `topic`, `group`, `partition` | Records the group has not processed yet, and those that retention removed before |
| `ozzy_events_total`, `ozzy_level` | `broker`, `event` | Every counter and level of the Counters screen |

- Alert on `ozzy_problems{severity="critical"} > 0`, and on the metrics
  themselves being absent.
- Records per second of a topic are
  `sum by (topic) (rate(ozzy_partition_next_offset[1m]))`.
- Average times are quotients of two events, for example of `io_sync_us` and
  `io_sync`, or `append_confirm_us` and `append_timed`:

  ```promql
  sum by (broker) (rate(ozzy_events_total{event="io_sync_us"}[1m]))
    / sum by (broker) (rate(ozzy_events_total{event="io_sync"}[1m]))
  ```
- A broker that does not answer has only `ozzy_up`. What nobody knows has no
  sample.
- `ozzy_partition_serves` is 0 for every partition while two of three brokers do
  not answer, and the one that does has no link to them.
- A request takes 5 s at most, also while a broker is silent. Keep the scrape
  timeout above that; Prometheus has 10 s by default.
- Every request asks the brokers anew. The rates behind some problems, such as
  a group that falls behind, are those since the request before.
- The address has no password and no encryption. Whoever reaches it can read the
  names of topics, groups, and brokers, so keep it on the host or in a trusted
  network. With keys, `ozzy-admin` needs one with the right to `observe`.

## Stop a broker for maintenance

```bash
ozzy-admin --config deployment.toml drain broker-1
# stop broker-1, do the work, start it again
ozzy-admin --config deployment.toml status    # until nothing is wrong
```

- `drain` ends once the other brokers serve everything `broker-1` led, so the
  stop interrupts no writes. Without it, the broker hands over what it leads
  when it gets SIGTERM, but goes after 5 s; clients of a partition it could not
  hand over by then wait for an election.
- A minute after `broker-1` is back, the other brokers hand its partitions back to
  it. `balance` does not wait for that, and spreads leaders that you moved by hand.
- A broker that you drained gets its partitions back too, a minute after any other
  broker came back. So stop it soon after its drain. When you restart one broker
  after the other, wait until the last one leads again before the next drain.
- `drain` and `balance` move what they can. They exit with 1 when partitions stay
  where they are, and say which and why: the leader refuses as long as the other
  brokers still copy the partition, no other copy is up to date, or no broker
  says within 5 s who leads it. Run them again later.
- `balance` also exits with 1 when the leaders stay uneven. It names the broker
  that leads too few, and what keeps it from more.
- `drain` only moves the leaders of now. If another broker fails before the
  stop, `broker-1` may lead again.
- A partition moves only to a copy that is up to date, and the broker that
  leads it has to be connected. Name every broker, or use `--config`.
- Stop one broker of three at a time. With two down, nothing is written.

## Reading the numbers

- Offsets and lag on the Partitions and Groups screens count records. Other
  positions are operation numbers; one operation can hold many records.
- Confirm is how long an append waits in its broker until it is confirmed, on
  its disks and, with three brokers, on a second broker's. Sync is how long a
  disk takes to make writes durable. Both are averages since the last refresh,
  and `-` when there was nothing. A partition times one append at a time.
  Confirm far above Sync points at the network, or at another broker's disk.
- A client's address is `local` when it is on the broker's host and came over
  `ipc://`. An SDK can hold several connections, each a client of its own.
- A leader knows how far each follower's acknowledgment is behind. When the
  leader is not connected, a follower tells its own distance to the commit it
  heard of last; `?` means that nobody knows.
- Sizes on the Topics and Partitions screens count one copy.
- A broker's numbers can trail another one's by a refresh.

## Library

`App` holds the console state and draws it with ratatui. It does no I/O and
reads no clock, so any frontend can drive it: ask `App::requests` what to
send to each broker, then feed it replies, link changes, keys, and mouse
events. A key can return `Action::Command`; send it to the broker it names and
feed its reply to `App::command_reply`. It can return `Action::Read`; read those
records and give them to `App::read`. The default `terminal` feature adds the
`client`, `reading`, and `commands` modules, on the `ozzy` SDK, and the binaries.
