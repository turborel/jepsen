# Jepsen tests for Turborel

This directory is a [Jepsen](https://jepsen.io) test suite for
[Turborel](https://github.com/turborel/turborel), a relational database
system, run as a replica group of three to nine nodes. It checks what
Turborel's manual says a client of the group may rely on, under network
partitions, process crashes and pauses, and the other faults below.

## What is tested

Turborel keeps a database on a group of replicas by Viewstamped Replication
(doc/operator/09-replication.md in Turborel). One node, the primary, takes
changes; a change commits once a majority holds it durably; the backups
serve reads of what they hold, which may be behind. The suite takes these
claims from Turborel's manual and RULES.md (D57, D194, D441):

- A SERIALIZABLE transaction "reads and writes as if no other transaction
  ran at the same time" (doc/user/06-transactions.md).
- Reads on the primary confirm its view (RULES.md D57), so a primary that has
  been replaced does not serve stale reads: transactions on the primary
  should be strict serializable.
- A commit returns once a majority holds it durably, and no committed
  transaction is lost when a node is killed, the primary among them.
- Backups serve stale reads by design. Every workload's transaction first
  asks the node it reached for its role (`INFORMATION_SCHEMA.REPLICAS`, its
  own row) and is refused unless the node says it is the primary, so a
  backup's stale reads are not counted against the primary's guarantees.

### Workloads

| Workload | What it checks |
|---|---|
| `append` | Elle's list-append (`jepsen.tests.cycle.append`): transactions of appends to and reads of lists kept as text in rows of several tables, checked as strict serializable, serializable and snapshot isolated, each by its own Elle run, so a failure shows which models hold. |

### Faults

`--nemesis` takes fault names, comma-separated, or the sets `standard`
(`partition,kill,pause`), `all` and `none`.

| Fault | What it does |
|---|---|
| `partition` | Network partitions of every shape below, by iptables: one node alone, a majority and a minority, a third, overlapping majorities in a ring, a bridge node, the primary alone, and one-way |
| `partition-primary` | The primary alone |
| `partition-ring` | Overlapping majorities, and a bridge node joining two halves |
| `partition-one-way` | One node hears none of some others, which still hear it |
| `flap` | Bursts of partitions started and healed every second |
| `kill` | SIGKILL of turboreld on one node, the primary, a majority or every node, then a restart |
| `kill-primary` | SIGKILL of the primary |
| `lazyfs` | The data directory on [lazyfs](https://github.com/dsrhaslab/lazyfs); a kill also loses every write the node had not fsynced |
| `pause` | SIGSTOP of one node, the primary or a majority, then SIGCONT |
| `pause-primary` | SIGSTOP of the primary |
| `clock` | Clocks bumped, strobed and reset (`jepsen.nemesis.time`) |
| `packet` | Latency, loss, duplication and reordering of packets (tc netem) |
| `file-corruption` | Bits flipped in one node's data files, and its log's files truncated |
| `disk-full` | The data's file system, a tmpfs of `--disk-size` on each node, filled on one node, the primary or a minority, then freed |
| `member` | `ALTER DATABASE REPLICATION MEMBERS` on the primary: a member removed, its node stopped and its directory wiped; a node added back under the next new number; and a removed member's old number offered again, which must be refused |
| `restart` | The whole group stopped by SIGTERM and started again, or restarted one node at a time |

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
| `workload` | `append` | a workload, or `all` |
| `nemesis` | `partition,kill` | the faults, as `--nemesis` takes them |
| `time_limit` | 300 | seconds of operations under faults |
| `nodes` | 5 | DB nodes: 3, 5, 7 or 9 |
| `concurrency` | `2n` | clients: a number, or a multiple of the nodes |
| `extra` | | further options of `lein run test`, as `--rate 50 --key-count 20` |
| `image` | `ghcr.io/turborel/turborel:nightly` | the image turboreld and turborel are taken from |
| `driver_ref` | `main` | the turborel-java commit, branch or tag the JDBC driver is built from |

The `build` job builds the JDBC driver's jar from
[turborel-java](https://github.com/turborel/turborel-java), which is not
published, takes `turboreld` and `turborel` from the image, compiles the
suite and runs its unit tests. Each `test` job then starts the DB nodes as
privileged containers of [docker/node](docker/node/Dockerfile) on the
runner, which is the control node, and runs one test. A test job fails when
Jepsen finds the history invalid, cannot tell (`:valid? :unknown`), or
crashes.

## Reading the results

Each test job uploads its store as the artifact `store-<test>`, and its
verdict as `summary-<test>`; the `Summary` job tabulates the verdicts and
the anomalies found in the run's summary page. In a store, under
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
| `versions.txt` | the image, its digest, `turboreld --version`, the driver's commit and the suite's |

A completed operation is `:ok`, `:fail` (it certainly did not take effect)
or `:info` (it may have). A transaction that failed before its COMMIT was
sent is `:fail`, whatever the failure: the server rolls back a session's
transaction when the statement fails or the session ends. A COMMIT that
fails is `:fail` for SQLSTATE class 40 (40000, 40001, 40002) and TB911, which
roll it back, and `:info` for everything else: 08007, a commit in doubt, any
other connection failure, a timeout. A read-only transaction is `:fail` if
its commit fails, as it changed nothing. The op's `:error` holds the phase,
SQLSTATE, SQLCODE and message; `:member` the member number of the node that
served it.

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
| `--faketime` | | run turboreld under libfaketime, each node's clock offset by up to 30 s and running at a rate within this factor of the others' |
| `--disk-size` | `512m` | with `disk-full`, the size of each node's data file system |
| `--key-count` | 10 | keys a transaction workload works over at once |
| `--min-txn-length`, `--max-txn-length` | 1, 4 | operations in a transaction |
| `--max-writes-per-key` | 32 | writes to a key before it is retired |
| `--table-count` | 2 | tables the keys are spread over |
| `--consistency-models` | `strict-serializable,serializable,snapshot-isolation` | the models Elle checks |

## How the group is set up

Each node is given a configuration file (`turboreld.toml` in its store
directory): `SERVER.TLS = REQUIRED`, its certificate and key, the replica
settings `REPLICATION.REPLICA`, `REPLICATION.MEMBERS` and `REPLICATION.CA`,
`TRANSACTION.ISOLATION = SERIALIZABLE`, and `LOCKS.WAIT` on with a 5 s
timeout. The suite makes its own certificate authority and a certificate for
each node, its host name as the subject alternative name, for server and
client authentication alike, as the members' mutual TLS needs. The group is
created by starting every node over an empty directory with `--owner
jepsen`, the password on standard input; the suite connects as that user,
by its password, over TLS. Clients connect through turborel-jdbc with
every node in the URL and `target=read-write`, so the driver keeps a node
that takes changes.

## Limits of the environment

- In containers every node shares the runner's kernel, and so its clock:
  `clock` bumps and strobes the clock of every node and the control node at
  once, and tests what a jump of the time does, not skew between nodes.
  `--faketime` gives each node a clock of its own, through libfaketime, for
  skew and drift.
- lazyfs is built from source on each node as the test sets up, which takes
  a few minutes.
