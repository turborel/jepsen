# jepsen.turborel

Jepsen tests for [Turborel](https://github.com/turborel/turborel), a
relational database system, run as a replica group of one to nine nodes.
They check that each isolation level gives on the primary what it promises,
that acknowledged commits survive crashes, partitions and lost writes, and
that membership changes keep their rules.

## Status

The latest release run, 111 tests three times.

| Core commit | Image tag | Suite commit | Passed | Date | Runs |
|---|---|---|---|---|---|
| c361187de | `sha-c361187de7c95cf70cc3c0dcfac5a8509cf1a713` | aab28f1a | 331 / 333 | 2026-12-08 | [1](https://github.com/turborel/jepsen/actions/runs/48098071493), [2](https://github.com/turborel/jepsen/actions/runs/48098097955), [3](https://github.com/turborel/jepsen/actions/runs/48098124809) |

Both failures are of `storage-limit`, under `depose` and under `kill-all`,
and are faults of the server not yet filed. Once the cap is raised, the
primary opens its database again and serves, but the group takes no change
for the rest of the run, and in the `kill-all` run one member's replication
journal no longer opens after a kill. The issues filed before, #135, #138,
#139 and #140, are closed. Their tests pass on this image, and so do the
failing seeds of #139 and #140, three times each.

## Quickstart

### In GitHub Actions

The [turborel workflow](../.github/workflows/turborel.yml) takes the
server's binaries from an image, builds the JDBC driver from
[turborel-java](https://github.com/turborel/turborel-java), and runs each
test as a job of its own, the runner being the control node. `--ref` is the
suite's commit or branch.

The release matrix, against one core commit's image:

```sh
gh workflow run turborel.yml -R turborel/jepsen --ref main \
  -f workload=release \
  -f image=ghcr.io/turborel/turborel:sha-<full core commit>
```

One workload under some faults, at each level:

```sh
gh workflow run turborel.yml -R turborel/jepsen --ref main \
  -f workload=append -f nemesis=partition,kill -f isolation=all -f time_limit=300
```

The inputs are `workload` (a name, `all`, `nightly` or `release`), `nemesis`,
`isolation` (a level or `all`), `time_limit`, `nodes` (1, 3, 5, 7 or 9),
`concurrency`, `extra` (further options), `image` (by default the nightly
image, or `build:<commit>` to build Turborel at that commit by its
Dockerfile), `repeat` (copies of each test, each a job of its own) and
`driver_ref`. `nightly` and `release` ignore every input but `image` and
`driver_ref`. Pushes here run [ci/push.json](ci/push.json), and
the nightly schedule [ci/nightly.json](ci/nightly.json).

### On your own machine

You need Docker, a JDK 21, Leiningen, a `turboreld` binary built for Debian
trixie, and turborel-jdbc in your local Maven repository. Build the driver
with `./gradlew jar` in turborel-java and install it.

```sh
mvn install:install-file -Dfile=turborel-jdbc-0.0.0.jar \
  -DgroupId=com.turborel -DartifactId=turborel-jdbc -Dversion=0.0.0 -Dpackaging=jar
```

[docker/compose.yml](docker/compose.yml) makes the nodes, n1 to n9. Add each
node's address to `/etc/hosts`, as the workflow does, then run a test from
this directory.

```sh
JEPSEN_AUTHORIZED_KEYS=~/.ssh/id_ed25519.pub docker compose -f docker/compose.yml up -d n1 n2 n3 n4 n5
lein run test --nodes n1,n2,n3,n4,n5 --username root --ssh-private-key ~/.ssh/id_ed25519 \
  --binary bin/turboreld --workload append --nemesis partition,kill --time-limit 300 --concurrency 2n
```

`lein run test --help` lists every option, and `lein test` runs the suite's
unit tests.

### Replaying a seed

Every run logs its seed, and the Actions summary shows it for each test.
Give it back with the same workload, faults, level, nodes and time limit,
by `--seed` locally or in `extra` in Actions.

```sh
gh workflow run turborel.yml -R turborel/jepsen --ref main \
  -f workload=append -f nemesis=all -f isolation=serializable -f time_limit=240 \
  -f image=ghcr.io/turborel/turborel:sha-<full core commit> -f extra="--seed 1796582179222"
```

The seed fixes what the generators draw. The timing of the nodes does not
repeat, so a replay is close to the run, not the same.

## Workloads

Every transaction runs on the primary. Its first statement asks the node
for its role, and the transaction is refused on a backup. `--routing pinned`
gives each client one node of its own.

| Workload | What it checks | Checker or model | Levels in the matrix |
|---|---|---|---|
| `append` | List-append transactions over rows of several tables | Elle list-append, at the level's model | all three |
| `wr` | Read-write registers over rows of several tables | Elle rw-register, at the level's model | all three |
| `bank` | Transfers keep the total, and a CHECK refuses overdrafts | jepsen.tests.bank, plus reads of one SELECT per account | all three |
| `register` | A compare-and-set register per key | Knossos, linearizable, key by key | all three |
| `set` | Every acknowledged insert is read at the end | jepsen.checker/set | all three |
| `set-full` | The same, reading all the while | jepsen.checker/set-full | all three |
| `counter` | Increments against reads | jepsen.checker/counter | all three |
| `long-fork` | Reads agree on one order of inserts | jepsen.tests.long-fork | all three |
| `monotonic` | Counters never go back, and no update is lost | the suite's own | all three |
| `g2` | Write skew over predicates (G2) | jepsen.tests.adya | all three |
| `dirty` | No aborted or intermediate reads (G1a, G1b) | the suite's own | all three |
| `internal` | A transaction reads its own writes | the suite's own | all three |
| `statement-snapshot` | One statement reads one snapshot | the suite's own | all three |
| `ids` | Sequence and identity values never repeat | the suite's own | all three |
| `users` | Users and grants survive on every node, none held by one node alone | the suite's own | SERIALIZABLE |
| `close` | A connection closed after a failed statement commits nothing | the suite's own | SERIALIZABLE |
| `replica-reads` | A backup read with `REPLICATION.READ_AFTER` sees the session's last write | the suite's own | SERIALIZABLE |
| `spread` | Reads whose parts run on several members match the whole | the suite's own | SERIALIZABLE |
| `read-only` | No change is acknowledged while `DATABASE.READ_ONLY` is on | the suite's own | SERIALIZABLE |
| `storage-limit` | `STORAGE.MAX_BYTES` refuses changes cleanly, with class 53, and a raised cap takes them | the suite's own | SERIALIZABLE |
| `databases` | Two databases served beside the default stay apart when one breaks | the suite's own | SERIALIZABLE |
| `restore` | Restores through the archive hold what was committed before their point and nothing after | the suite's own | SERIALIZABLE |

A level's model is strict serializable for SERIALIZABLE, snapshot isolation
for REPEATABLE READ and read committed for READ COMMITTED. Stronger models
are checked too and kept as information, never failing the test. `spread`,
`read-only`, `storage-limit` and `databases` name the setting they need,
and a server without it makes the test valid and marked skipped. `storage-limit` raises the cap at the end by each node's configuration
file and SIGHUP, and by SET DATABASE on each node unless `--no-raise-set`
is given.

## Faults

`--nemesis` takes fault names, comma-separated, or the sets `standard`
(`partition,kill,pause`), `all` and `none`.

| Fault | What it does | Notes |
|---|---|---|
| `partition` | Halves, one node, a third, overlapping majorities, a bridge, the primary, one-way | |
| `partition-primary` | The primary isolated alone | |
| `partition-ring` | Overlapping majorities and a bridge node | |
| `partition-one-way` | One node hears none of some others, which still hear it | |
| `flap` | Partitions started and healed every second or two | |
| `depose` | The primary isolated until another member is primary, then healed at once | Its database opens again in place under its sessions |
| `kill` | SIGKILL of one node, the primary, a majority or all, then a restart | |
| `kill-primary` | SIGKILL of the primary | |
| `kill-all` | SIGKILL of every node at once | |
| `pause` | SIGSTOP of one node, the primary or a majority, then SIGCONT | |
| `pause-primary` | SIGSTOP of the primary | |
| `lazyfs` | A kill that loses every write the node did not fsync | The data directory is on lazyfs |
| `torn-write` | One log write torn, a part persisted, then lazyfs crashes | Once, half a minute or more in |
| `clock` | Clocks bumped, strobed and reset | Each node runs under libfaketime, at its own offset and rate |
| `packet` | Latency, loss, duplication and reordering by tc netem | `REPLICATION.TICK_MS` is 500 |
| `slow-majority` | 200 ms ±100 ms of delay on a majority's packets, from 5 s on | `REPLICATION.TICK_MS` is 500; not in `all` |
| `file-corruption` | Bits flipped in a node's data files, its log's files truncated | |
| `disk-full` | A node's data file system filled, then freed | |
| `disk-full-majority` | A majority's, the primary's among them, each until it fails a write | Only as a test's sole fault |
| `member` | A member removed, a node added under a new number, a used number offered again | A reused number must be refused |
| `seed` | A member removed, then added again from a backup of the primary | Not in `all` |
| `switchover` | Primacy handed to a named member by `ALTER DATABASE REPLICATION PRIMARY TO` | |
| `readdress` | A member stopped, moved to a new address, and started again | Runs `docker` and `sudo` on the control node |
| `restart` | The whole group stopped by SIGTERM and started, or restarted node by node | |
| `restart-cluster` | The whole group restarted every 60 s or so | Not in `all`, which has it by `restart` |
| `remove-first` | One member removed 10 s in, never added back | Not in `all`, which has it by `member` |
| `watch-replicas` | Nothing; the REPLICAS rows of each node, every 5 s, in the history | Not in `all` |

`all` is every fault but `seed`, `slow-majority`, `restart-cluster`,
`remove-first` and `watch-replicas`. A test that names `seed` or
`switchover` and runs against a server without the statement or setting
skips it.

No fault by design leaves fewer writable members than a quorum. A member just added counts as writable only once it says it is a backup
or primary, as until then it holds no state to vote with. A disk fill
takes only members that leave one, and while a disk is full a kill, pause or
partition does too, or is skipped. `readdress` moves one member 60 s into
every test with it, besides those the random mix draws. It starts every
member first and counts one that exits as it starts as down. With no
writable quorum it heals pauses, the partition and full disks first, and a
move with still none is skipped. A moved member must rejoin within two
minutes unless the history shows it cut off from a majority, partitioned
from the primary, its disk full or its files corrupted. A run with no move
made fails. A file fault that finds no file is skipped as `:removed` or
`:rebuilding`, and the `faults` check counts every fault performed and
skipped. The `opens` check fails a run in which a node's last start could not
open its directory, unless a file fault damaged that node's files on
purpose.

## The release matrix

`workload=release` runs [ci/nightly.json](ci/nightly.json), 105 tests, and
[ci/release.json](ci/release.json), 6 tests of whole-group kills, for 111.
A release run is three such runs on one image. Every check of every test is
strict, and a test whose check fails, or that cannot tell, fails its job.

No test is ever expected to fail, in the release run, the nightly or a run
by hand. A test that finds a fault of the server stays red until the fix
lands in Turborel, and the Status section above names the issue it maps to.

## Results

- `store/<test>/<time>/results.edn` holds every check's verdict, and
  `verdict.json` a summary of it.
- `history.txt` and `history.edn` hold every operation.
- `elle-<model>/` holds Elle's anomalies, each with its cycle explained.
- Each node's directory holds turboreld's log, its configuration and a
  listing of its data directory, and `clock-check.edn` the measured clocks.
- In Actions the store is the artifact `store-<test>`, the verdict
  `summary-<test>`, and the run's summary tabulates every test.

An operation is `:fail` only if it certainly had no effect. It failed
before its COMMIT was sent, or its COMMIT was refused with class 40, TB911,
25006 or 53100. Anything else, a timeout, a lost connection or a commit in
doubt, is `:info`, and the harness never sends a statement twice.

The `turborel-repro` workflow runs reproductions outside Jepsen, of
identity values returned by FINAL TABLE and of CLOCK_MONOTONIC under
libfaketime.

## License

Distributed under the Eclipse Public License, as Jepsen is.
