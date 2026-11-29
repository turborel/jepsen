# Turborel's Jepsen tests

This is Turborel's [Jepsen](https://jepsen.io) test suite. It tests
[Turborel](https://github.com/turborel/turborel)'s transactions and
replication, on a replica group of three to nine nodes, under network
partitions, process crashes and pauses, and the other faults below.

## What is tested

Turborel keeps a database on a group of replicas by Viewstamped
Replication. One node, the primary, takes changes; the backups serve reads
of what they hold (see doc/operator/09-replication.md). The suite verifies
these guarantees:

- Every isolation level gives what it promises, on the primary (see
  doc/user/06-transactions.md); the suite runs each workload at each level,
  by `--isolation`:

  | Level | What it is | Checked as | Allowed, so expected |
  |---|---|---|---|
  | SERIALIZABLE | one snapshot, what it read checked again at commit (40001, TB911) | strict serializable: the primary confirms its view before it reads, so a replaced primary serves no stale reads (see RULES.md D57) | nothing |
  | REPEATABLE READ | one snapshot, nothing checked at commit; a row two transactions would change refused to the second (TB911) | snapshot isolation: no G0, G1, G-single, lost update | write skew (G2-item), G2 over predicates |
  | READ COMMITTED, the default | a snapshot for each statement | read committed: no G0, G1a, G1b, G1c | read skew, lost updates of values read then written back, G-single, G2, long fork |

  A check of a property a level does not promise still runs, its result kept
  in `results.edn`, but marked `:expected` with the reason, its own verdict
  as `:would-be-valid?`, and it does not fail the test.
- A commit returns once a majority holds it durably; no committed
  transaction is lost when any node, the primary included, is killed.
- Backups serve reads of what they hold, which may be behind. The suite runs
  transactions on the primary only: each transaction first asks its node for
  its role (`INFORMATION_SCHEMA.REPLICAS`, its own row) and is refused unless
  the node is the primary.
- A session on a backup whose `REPLICATION.READ_AFTER` names a commit's log
  position reads that commit or later (see RULES.md D194); the
  `replica-reads` workload, the one that reads backups, verifies it.
- The group's members change by `ALTER DATABASE REPLICATION MEMBERS` on the
  primary; a removed member serves nothing; a member number is never given
  twice (see RULES.md D57).

### Workloads

| Workload | Key | What it checks |
|---|---|---|
| List-append transactions (Elle) | `append` | Elle's list-append (`jepsen.tests.cycle.append`): transactions of appends to and reads of lists kept as text in rows of several tables. Checked as strict serializable at SERIALIZABLE, snapshot isolation at REPEATABLE READ, read committed at READ COMMITTED; the stronger models are checked too, expected to break. Each model is its own Elle run, in `elle-<model>/`. |
| Read-write register transactions (Elle) | `wr` | Elle's rw-register (`jepsen.tests.cycle.wr`): transactions of writes and reads of registers, checked under the same models. |
| Bank: total balance stays constant | `bank` | Transfers between eight accounts whose total must never change, nor any balance go negative (`jepsen.tests.bank`). Half the transfers check the balance first; the others rely on the table's `CHECK (BALANCE >= 0)` to refuse an overdraft. Read-only transactions read the accounts by one SELECT, whose totals must hold at every level, or one SELECT each, whose totals READ COMMITTED may see torn (expected there). |
| Linearizable register (Knossos) | `register` | Single-key registers read, written and compare-and-set, checked linearizable by Knossos on independent keys (`jepsen.tests.linearizable-register`). The concurrency must be a multiple of twice the nodes. |
| Set: no acknowledged insert lost | `set` | Inserts of unique integers, then one final read: every acknowledged insert must be there, and nothing never inserted (`jepsen.checker/set`). |
| Set: inserts visible at once and never lost | `set-full` | Inserts and reads all through the run, checked by `jepsen.checker/set-full` as linearizable: no element lost, none read late once known. |
| Counter stays within its bounds | `counter` | Increments of one row's counter and reads, each read within the bounds the increments acknowledged and attempted allow (`jepsen.checker/counter`). |
| Reads agree on one order of inserts (long fork) | `long-fork` | Single-row inserts and reads of groups of rows, which must agree on one order of the inserts (`jepsen.tests.long-fork`); expected to break at READ COMMITTED, which reads each row in its own statement's snapshot. |
| Reads never go back in time; no lost updates (monotonic) | `monotonic` | Counters incremented by read-then-write transactions, and read: no two increments write one value (a lost update, checked on its own; expected at READ COMMITTED), no process sees a key go down, and no operation sees a key lower than one that completed before it began. |
| Write skew over predicates (G2) | `g2` | Adya's G2 through predicates (`jepsen.tests.adya`), outside what Elle checks: two transactions per key each read two empty tables by `WHERE K = ? AND MOD(V, 3) = 0` and insert a first row only if both are empty; at most one may commit. Expected to break below SERIALIZABLE. |
| No aborted or intermediate reads (G1a, G1b) | `dirty` | Aborted and intermediate reads (G1a, G1b): values written by transactions rolled back on purpose, and values overwritten within one transaction, must never be read. |
| Generated IDs never repeat | `ids` | Sequence values (`NEXT VALUE FOR`) and identity values (`GENERATED ALWAYS AS IDENTITY`, read through `FINAL TABLE`): none acknowledged twice, none lost from the final read. |
| A transaction reads its own writes | `internal` | A transaction reads its own writes: a value written, then read; updated, then read again; then found by a predicate. |
| Users and grants survive crashes | `users` | Users and grants, kept in the catalog: `CREATE USER` and `GRANT` on the primary; each node asked, by its own address, for the users it knows (`INFORMATION_SCHEMA.USERS`); logins to each node as the users made. At the end every node must list every user whose `CREATE USER` was acknowledged, within a minute (the wait is reported as `:catch-up-ms`), and take a login of a sample of 20 users whose `GRANT` was acknowledged too; and a primary must never forget a user it listed. A fifth of the run's list operations are logins instead, each a PBKDF2 of the server's 600,000 iterations. A backup opened again recovers from its last checkpoint and catches up from the group, so for a while it lists fewer users and refuses their logins: counted, not failed. |
| One statement reads one snapshot | `statement-snapshot` | Pairs of rows set to one fresh value by two UPDATEs of one transaction, and read by one statement, `WHERE K IN (?, ?)` or a join of the table with itself, which must see both rows equal, at every level, READ COMMITTED's snapshot per statement included. |
| Closed connection never commits | `close` | A transaction whose statement failed with TB911 (a lock wait past its session's 200 ms `LOCKS.TIMEOUT_MS`), then closed, with or without a ROLLBACK that fails first: its insert must never be committed. |
| Backup reads after a commit's position see it | `replica-reads` | Reads on each client's own node, a backup as a rule. With `REPLICATION.READ_AFTER` set to the position of the client's last acknowledged write (`commitPosition`), a read must see that write; without it, a session's reads of a key must never go backwards. |

`append` and `wr` take `--key-count`, `--min-txn-length`,
`--max-txn-length`, `--max-writes-per-key`, `--table-count` and
`--consistency-models`.

### Faults

`--nemesis` takes fault names, comma-separated, or the sets `standard`
(`partition,kill,pause`), `all` and `none`.

| Fault | In job names | What it does |
|---|---|---|
| `partition` | partitions | Network partitions of every shape below, by iptables: one node alone, a majority and a minority, a third, overlapping majorities in a ring, a bridge node, the primary alone, and one-way |
| `partition-primary` | primary isolated | The primary alone |
| `partition-ring` | ring and bridge partitions | Overlapping majorities, and a bridge node joining two halves |
| `partition-one-way` | one-way partitions | One node hears none of some others, which still hear it |
| `flap` | flapping partitions | Bursts of partitions started and healed every second |
| `kill` | kills | SIGKILL of turboreld on one node, the primary, a majority or every node, then a restart |
| `kill-primary` | primary killed | SIGKILL of the primary |
| `lazyfs` | kills + lost un-fsynced writes | The data directory on [lazyfs](https://github.com/dsrhaslab/lazyfs); a kill also loses every write the node had not fsynced |
| `torn-write` | a torn log write | The data directory on lazyfs on every node. Once, half a minute or more into the run, on one node chosen at random, turboreld is stopped and lazyfs mounted again with its `split_write` injection on one of the next 20 to 200 writes of the log: that write is split in three, its first part alone persisted, and lazyfs then crashes, as power lost mid-write would leave the file. turboreld is started at once, and again, with the directory mounted afresh, by the next start; the `torn-write` check is unknown unless the write came and crashed lazyfs, where torn writes and kills are the run's only faults; with others, which may keep the node from writing its log in the minute the nemesis waits, whether it came is reported |
| `pause` | pauses | SIGSTOP of one node, the primary or a majority, then SIGCONT |
| `pause-primary` | primary paused | SIGSTOP of the primary |
| `clock` | clock jumps | Clocks bumped, strobed and reset (`jepsen.nemesis.time`); and, unless `--faketime` says otherwise, each node's turboreld run under libfaketime at `--faketime 1.5`, so the nodes' clocks differ though they share one kernel's. The `clock-skew` check verifies the skew reached turboreld |
| `packet` | slow, lost and reordered packets | Latency, loss, duplication and reordering of packets (tc netem) |
| `file-corruption` | file corruption | Bits flipped in one node's data files, and its log's files truncated |
| `disk-full` | full disk | The data's file system, a tmpfs of `--disk-size` on each node, filled on one node, the primary or a minority, then freed |
| `member` | membership changes | `ALTER DATABASE REPLICATION MEMBERS` on the primary: a member removed, its node stopped and its directory wiped; a node added back under the next new number, and started, as it is too when the statement adding it timed out and the primary lists it as a member after; and a removed member's old number offered again, which must be refused |
| `restart` | cluster restarts | The whole group stopped by SIGTERM and started again, or restarted one node at a time |

The test ends by healing every fault: partitions and packet faults removed,
clocks reset, paused nodes resumed, disks freed, every member started. After
`--recovery-time` seconds the workload's final reads run.

## Running in GitHub Actions

The workflow [.github/workflows/turborel.yml](../.github/workflows/turborel.yml)
runs the suite:

- on every push to `main` that changes `turborel/` or the workflow, the
  tests of [ci/push.json](ci/push.json);
- nightly, the matrix of [ci/nightly.json](ci/nightly.json);
- by hand (Actions, turborel, Run workflow), one workload under one set of
  faults, or `all` workloads of [ci/workloads.json](ci/workloads.json) under it.

Its inputs, by hand:

| Input | Default | Meaning |
|---|---|---|
| `workload` | `append` | a workload; `all`, for every workload under the inputs below; or `nightly`, for the nightly matrix |
| `nemesis` | `partition,kill` | the faults, as `--nemesis` takes them |
| `isolation` | `serializable` | the isolation level, or `all` for each of the three |
| `time_limit` | 300 | seconds of operations under faults |
| `nodes` | 5 | DB nodes: 3, 5, 7 or 9 |
| `concurrency` | `2n` | clients: a number, or a multiple of the nodes |
| `extra` | | further options of `lein run test`, as `--rate 50 --key-count 20`, `--routing pinned` or `--seed 1234` |
| `image` | `ghcr.io/turborel/turborel:nightly` | the image turboreld and turborel are taken from |
| `driver_ref` | `main` | the turborel-java commit, branch or tag the JDBC driver is built from |

The `build` job builds the JDBC driver's jar from
[turborel-java](https://github.com/turborel/turborel-java), which is not
published, takes `turboreld` and `turborel` from the image, compiles the
suite and runs its unit tests. Each `test` job then starts the DB nodes as
privileged containers of [docker/node](docker/node/Dockerfile) on the
runner, which is the control node, and runs one test. A test job fails when
Jepsen finds the history invalid, cannot tell (`:valid? :unknown`), or
crashes. Each test job is named for what it checks, its isolation level and
its faults, in the words of the tables here (from
[ci/labels.json](ci/labels.json)), as "List-append transactions (Elle) ·
SERIALIZABLE · partitions + kills"; its short key, as
`append-ser-partition-kill`, names its artifacts.

### Reproductions outside Jepsen

[.github/workflows/turborel-repro.yml](../.github/workflows/turborel-repro.yml),
run by hand, runs one turboreld in a container and a small program of the
suite's against it over the server's Unix socket, through turborel-jdbc.
`jepsen.turborel.repro.identity` has sessions insert rows of a table with an
identity column in a loop, autocommit off, each insert reading its ID back
through `FINAL TABLE` and committed, by a `PreparedStatement` executed again
and again or by a plain `Statement`; it compares the IDs returned with each
other and with the table's. Elsewhere:

```
lein run -m jepsen.turborel.repro.identity HOST USER PASSWORD prepared|statement THREADS INSERTS
```

## Reading the results

Each test job uploads its store as the artifact `store-<test>`, one archive,
`store.tar.gz` (Jepsen names a test's directory by its start time, whose
colons an artifact's paths may not hold), and its verdict as
`summary-<test>`; the `Summary` job tabulates the verdicts and the
anomalies found in the run's summary page: one row a test, with what it
checks, its result (valid, invalid, unknown with the check that could not
decide, or crashed with its first error), the anomalies found in plain words,
those its isolation level allows, and links to its job and its store. Each
store also holds `verdict.json`, the result the table is made from. In the store, under
`turborel <workload> <faults>/<time>/`:

| File | What it holds |
|---|---|
| `results.edn` | every checker's result; `:valid?` at the top is the verdict |
| `history.edn`, `history.txt` | every operation, its invocation and its completion |
| `jepsen.log` | the test's log |
| `elle-<model>/` | for `append`, Elle's analysis under each model: `anomalies.txt`, and a cycle diagram for each anomaly found |
| `timeline.html` | each process's operations over time |
| `latency-raw.png`, `latency-quantiles.png`, `rate.png` | latency and throughput, with the faults shaded |
| `n1/` … | each node's `turboreld.log` (the diagnostics, a line of JSON each), `stdout.log`, `turboreld.toml` and `data-listing.txt`, the data directory's files |
| `versions.txt` | the image, its digest, the commit it was built from (its `org.opencontainers.image.revision` label, if it has one), `turboreld --version`, the driver's commit and the suite's |

A completed operation is `:ok`, `:fail` (it certainly did not take effect)
or `:info` (it may have). A transaction that failed before its COMMIT was
sent is `:fail`, whatever the failure: the server rolls back a session's
transaction when the statement fails or the session ends. A COMMIT that
fails is `:fail` for SQLSTATE class 40 (40000, 40001, 40002) and TB911, which
roll it back, and `:info` for everything else: 08007, a commit in doubt, any
other connection failure, a timeout. A session whose database was opened
again under it, told so by SQLSTATE 08006 (RULES.md D1413) or, before
that, TB910, is `:info` wherever it comes. A login rejected because the
database is being opened again (SQLSTATE 08004, D1427) is tried again,
up to five times 200 ms apart; nothing was sent, so if it still fails the
operation is `:fail`. A read-only transaction is `:fail` if
its commit fails, as it changed nothing. The op's `:error` holds the phase,
SQLSTATE, SQLCODE and message; `:member` the member number of the node that
served it.

## What the suite finds

The nightly matrix's invalid results, each checked by hand in its history
and its nodes' logs, are tracked in
[turborel/turborel#72](https://github.com/turborel/turborel/issues/72).
At the time of writing they fall in these classes, and no other:

| Finding | Tests it shows in |
|---|---|
| A node that has lost its majority (cut off by a partition, one-way or a ring included; paused; or just restarted in its saved view) still says PRIMARY in `INFORMATION_SCHEMA.REPLICAS` and serves stale reads | `append`, `wr`, `counter`, `monotonic`, `set-full` under partitions, pauses and kills, at every level |
| A restarted node serves its last checkpoint, which no run ever takes past the group's creation, until it catches up: users missing, logins refused, live sessions told their user was dropped; catch-up grows with the run | `users` |
| A node lists a user and refuses its login | `users` |
| A prepared `SELECT … FROM FINAL TABLE (INSERT …)` executed by several sessions returns one identity value to two of them | `ids`, and `turborel-repro` |
| `ALTER DATABASE REPLICATION MEMBERS` gives a removed member's number again; a removed member serves on | `append` under `member` |
| A full disk wedges a member's replica until its server restarts; enough such members stop the group | `append` under `disk-full` |
| With clocks running at rates up to 30% apart, the group may serve no change for minutes | `append` under `clock` or `--faketime` |

## Running elsewhere

The suite runs from any control node with JDK 21, Leiningen and openssl,
against Debian trixie nodes it reaches by SSH as root:

```
cd turborel
lein run test --nodes n1,n2,n3,n4,n5 --username root \
    --ssh-private-key ~/.ssh/jepsen --binary /path/to/turboreld \
    --workload append --nemesis partition,kill --time-limit 300
```

[docker/compose.yml](docker/compose.yml) makes such nodes. The suite needs
turborel-jdbc in the local Maven repository, as the workflow installs it:

```
mvn install:install-file -Dfile=turborel-jdbc-0.0.0.jar \
    -DgroupId=com.turborel -DartifactId=turborel-jdbc -Dversion=0.0.0 -Dpackaging=jar
```

`lein run test --help` lists every option. Those of the suite:

| Option | Default | Meaning |
|---|---|---|
| `--workload` | `append` | the workload |
| `--nemesis` | none | the faults |
| `--nemesis-interval` | 10 | about the seconds between nemesis operations |
| `--rate` | 100 | about the operations a second, over every client |
| `--binary` | `bin/turboreld` | turboreld on the control node, uploaded to each node |
| `--cli-binary` | | turborel, uploaded too |
| `--cert-dir` | a new temporary directory | where the certificates are made |
| `--socket-timeout` | 10000 | milliseconds a client waits on each read from the server |
| `--connect-timeout` | 5 | seconds each step of connecting waits |
| `--tick-ms` | 100 | REPLICATION.TICK_MS |
| `--recovery-time` | 20 | seconds between healing and the final reads |
| `--final-time-limit` | 120 | seconds the final reads may take |
| `--faketime` | 1.5 with `clock`, else none | run turboreld under libfaketime, each node's clock offset by up to 30 s and running at a rate within this factor of the others' |
| `--disk-size` | `512m` | with `disk-full`, the size of each node's data file system |
| `--key-count` | 10 | keys a transaction workload works over at once |
| `--min-txn-length`, `--max-txn-length` | 1, 4 | operations in a transaction |
| `--max-writes-per-key` | 32 | writes to a key before it is retired |
| `--table-count` | 2 | tables the keys are spread over |
| `--isolation` | `serializable` | the transactions' level: `read-committed`, `repeatable-read` or `serializable` |
| `--commit-at-end` | `on` | every session's `SESSION.COMMIT_AT_END`: `on`, the server's default, or `off` |
| `--role-check`, `--no-role-check` | on | whether each transaction first asks its node for its role; off only to narrow down a finding, as reads may then be served by a backup |
| `--standalone` | off | one server, not replicated (`--nodes` naming one node), to tell a finding of the group from one of the database alone |
| `--routing` | `group` | `group`: each client's URL names every node, and the driver keeps the one taking changes; `pinned`: each client connects to its own node alone, and fails while that node is no primary |
| `--consistency-models` | those of `--isolation` | the models Elle checks, in place of the level's |
| `--seed` | the time | seeds `jepsen.random`; each run logs `Seed: N`, and the workflow's summary shows it |

## Methodology

**Indeterminacy.** An operation is `:fail` only when it certainly did not
take effect: it failed before its COMMIT was sent, which rolls the
transaction back (but for TB910, below), or its COMMIT was refused with
SQLSTATE class 40 or TB911.
A timeout, a lost connection, a commit in doubt (08007) or any other failure
of a COMMIT is `:info`. After an `:info` Jepsen retires the process and opens
a new client, and the suite drops the connection after any failure it cannot
trust, so nothing of a session in doubt is reused. Sessions keep the server's
`SESSION.COMMIT_AT_END`, ON, which commits a transaction still open as its
session ends; `--commit-at-end off` sets it OFF, as a matrix axis.
`Connection.close` rolls an open transaction back either way: turborel-jdbc
sends ROLLBACK before it ends the session, or, if the ROLLBACK fails, drops
the connection unterminated, which the server rolls back. The `close`
workload checks exactly that case. Every read waits at most
`--socket-timeout` on the server, so a client never hangs on a partitioned
node.

**Retries.** The suite retries nothing a client asked for. turborel-jdbc
does no retry, reconnect or replay of a statement: a lost connection fails
every request after it, and the driver tries the URL's hosts only as it
connects. Setup alone waits and tries again, and never runs a statement
twice that may have taken effect.

**Values.** Every value a workload writes is unique across all processes.
Keys are spread over several tables, and reads are frequent, as Elle infers
versions from reads. Internal consistency, lost updates, G1a and G1b, and
write skew over a first write to an empty table each have a workload of
their own, beside Elle's.

**Routing.** By default each client's URL names every node, and turborel-jdbc
keeps the one that takes changes; `--routing pinned` pins each client to one
node. Either way a transaction first asks its node for its role and runs only
on the primary.

**Final phase.** At the end every fault is healed: partitions and packet
faults removed, clocks reset, nodes resumed, disks freed, every member
started. After `--recovery-time` the workload's final reads run until they
succeed or `--final-time-limit` passes; a group that serves no final read in
that time fails the `recovery` check, a liveness finding, kept apart from
the safety checks. `set-full` tells a lost element from a late one by when
reads stop seeing it.

**Fault models.** Kills are SIGKILL; with `lazyfs` they also lose every
write a node had not fsynced, at Turborel's default durability (LOG.DURABILITY
DATA, unchanged). Partitions include non-transitive shapes (overlapping
majorities, a bridge) and one-way ones. Corruption touches one node at a
time, a minority. Clock faults move the clock every node shares in
containers, and give each node a clock of its own by libfaketime, verified
to have reached turboreld (`clock-skew`). A torn write (`torn-write`) leaves
one log write half persisted on one node, its file system crashed.

**Replay.** Each run is seeded (`--seed`), and its seed is in its log and
the workflow's summary. An anomaly is checked by hand in the history before
it is reported.

## How the group is set up

Each node is given a configuration file (`turboreld.toml` in its store
directory): `SERVER.TLS = REQUIRED`, its certificate and key, the replica
settings `REPLICATION.REPLICA`, `REPLICATION.MEMBERS` and `REPLICATION.CA`,
and `LOCKS.WAIT` on with a 5 s timeout; every other setting, durability
included, is Turborel's default. Each session sets its isolation level by
JDBC's `setTransactionIsolation`. The suite makes its own certificate authority and a certificate for
each node, its host name as the subject alternative name, for server and
client authentication alike, as the members' mutual TLS needs. The group is
created by starting every node over an empty directory with `--owner
jepsen`, the password on standard input; the suite connects as that user,
by its password, over TLS. Clients connect through turborel-jdbc with
every node in the URL and `target=read-write`, so the driver keeps a node
that takes changes.

## Limits of the environment

- In containers every node shares the runner's kernel, and so its clock:
  `jepsen.nemesis.time` bumps and strobes the clock of every node and the
  control node at once. So the `clock` fault also runs each node's
  turboreld under libfaketime (`--faketime 1.5` unless given otherwise),
  its clock offset by up to 30 s and running at its own rate. The
  `clock-skew` check, and `clock-check.edn` in the store, compare the time
  turboreld stamped its `listening` event with against the node's real
  time at that moment, beside the offset it was given, within 5 s.
  libfaketime shifts CLOCK_REALTIME and, with `-m`, CLOCK_MONOTONIC as the
  process sees them; the kernel's own timers are not shifted.
- lazyfs is built from source on each node as the test sets up, which takes
  a few minutes.
- lazyfs 0.3.0, as the fork drives it, loses what was not fsynced on a
  kill, and tears one write by its `split_write` injection (`torn-write`),
  configured by mounting lazyfs again: one write a run, on one node. Its `reorder`
  injection, and torn writes of the data files, are not wired yet.
- Elle has no model of READ COMMITTED's snapshot per statement; the
  `statement-snapshot` workload checks it directly, by single statements
  reading two rows written together, and bank, monotonic and long-fork check
  what a single statement must see.
