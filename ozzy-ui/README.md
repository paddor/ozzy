# ozzy-ui

Administration of running [Ozzy](https://github.com/paddor/ozzy) brokers over
their `admin` endpoints:

- `ozzy-tui` shows one broker's status in the terminal and changes topics,
  groups, and principals.
- `ozzy-admin` runs one command and prints the answer, for scripts. See
  [Commands](#commands).

## Run

```bash
ozzy-tui ipc://@ozzy-admin
ozzy-tui --config deployment.toml --broker broker-0
```

- The broker needs an `admin` endpoint. A `tcp://` one, which only brokers with
  a `public_key` may have, is reachable from other hosts.
- Without keys in the deployment, anyone who can connect is an admin.
- With keys, `--key FILE` names your secret key file. `--config` knows the
  broker's public key; with an endpoint, add `--broker-key`:

  ```bash
  ozzy-tui --config deployment.toml --broker broker-0 --key ops.key
  ozzy-tui tcp://10.0.0.1:7200 --key ops.key --broker-key '<public key>'
  ```

- A key without administrator rights sees only what its principal may observe.
- `--interval-ms` sets the refresh interval, 1000 by default. Rates are per
  second between two refreshes, measured by the broker's uptime.
- To try every screen with live traffic, follow
  [Try it](https://github.com/paddor/ozzy/blob/main/GETTING_STARTED.md#try-it):
  `ozzy quickstart` runs a broker and the `ozzy_demo` example of `ozzy-broker`
  writes and reads as group `workers`.

## Screens

| Key | Screen | Shows |
| --- | --- | --- |
| `1` | Broker | Identity, connected clients, cluster members with link state and the partitions each leads, partition totals, key counters |
| `2` | Partitions | Each local partition's state, leader, record offsets, producers, segments and their size, dedup fill, commit and record rates, pending work, and cleanup; the selected partition's retention policy and dedup limit |
| `3` | Replication | Links to the other brokers, repair counters, and each partition's journal progress and how far each broker is behind |
| `4` | Groups | Consumer groups with their lag; the selected group's members and its cursor on each partition; `d` deletes the selected group after a `y` |
| `5` | Threads | Every event counter, totaled or for one thread |
| `6` | Logs | The broker process's last 64 diagnostics, newest first |
| `7` | Topics | Every topic with its partition count, origin, state, retention, deduplication window, and maximum delay; `n` creates a topic, `d` deletes the selected created topic after a `y` |
| `8` | Principals | Who may do what, in a deployment with keys: each principal's keys and topic patterns; `n` creates one, `e` changes the selected one, `d` deletes it after a `y`. Only an admin gets them |

- A single broker replicates nothing: it has no Replication screen, and
  the screens after it move up by one. The Broker and Partitions screens leave
  out cluster members, elections, leaders, views, and replica counters.
- Tab and Shift+Tab cycle screens.
- Arrows, PgUp/PgDn, Home/End (or `j`, `k`, `g`, `G`) select rows. Left and
  Right (or `h`, `l`) switch panes on Groups and Threads.
- `z` shows zero counters, `r` refreshes now, `q` or Esc quits.
- The Topics form asks for a name and a partition count; retention age and
  bytes, the deduplication window, and the maximum delay may stay empty.
  It needs `[runtime_topics]` in the deployment. Configured topics cannot be
  deleted.
- The Principals form takes several keys and topic patterns per field, with
  spaces between them. A pattern is a topic name, or a prefix and `*`. Two keys
  let a client's key rotate without a gap.
- A password makes the principal a user of the
  [Kafka gateway](https://github.com/paddor/ozzy/blob/main/gateways/kafka/README.md#users),
  with the consumer groups it may use. The form never shows a password: empty
  keeps the one there is, and `-` removes it. Gateway is `yes` for the
  gateways' own principal.
- In a form, Up, Down, and Tab move between fields, Enter sends, Esc cancels.
- A created topic and its deletion reach every broker. The other screens
  list its partitions, and those of the brokers' own `__catalog` topic.
- Click a tab or a row; the wheel scrolls the table under it. Hold Shift to
  select text instead.
- Narrow terminals hide the less important columns.

## Commands

```bash
ozzy-admin --config deployment.toml --broker broker-0 topics
ozzy-admin ipc://@ozzy-admin create-topic events --partitions 4 --retention-age-secs 86400
```

| Command | Does |
| --- | --- |
| `topics`, `create-topic`, `delete-topic` | List topics, create one, delete a created one |
| `groups`, `delete-group` | List consumer groups with their lag, delete one |
| `principals`, `set-principal`, `remove-principal` | List principals, set one's keys and rights, remove one |

- It connects as `ozzy-tui` does, and exits nonzero when the broker refuses or
  does not answer. `ozzy-admin help COMMAND` lists the options.
- `set-principal` replaces everything the principal had, except its password:
  that stays until `--password-file FILE` sets another (`-` reads it from
  standard input) or `--no-password` removes it.

## Reading the numbers

- Offsets and lag on the Partitions and Groups screens count records. Other
  positions are operation numbers; one operation can hold many records.
- On Replication, a leader knows how far each follower's acknowledgment is
  behind. A follower knows only its own distance to the leader's commit, so
  the other follower shows `-`.
- One broker stores every partition, so it shows every group. Its view can
  trail the leader by a refresh.

## Library

`App` holds the console state and draws it with ratatui. It does no I/O and
reads no clock, so any frontend can drive it: ask `App::requests` what to
send, then feed it replies, link changes, keys, and mouse events. A key can
return `Action::Command`; send it and feed its reply to
`App::command_reply`. The default `terminal` feature adds the `client` and
`commands` modules, on the `ozzy` SDK's admin client, and the binaries.
