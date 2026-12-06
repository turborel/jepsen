# jepsen.turborel

Jepsen tests for [Turborel](https://github.com/turborel/turborel), run as a
replica group of three to nine nodes. They check that each isolation level
gives what it promises on the primary (SERIALIZABLE as strict serializable,
REPEATABLE READ as snapshot isolation, READ COMMITTED as read committed),
that acknowledged commits survive crashes and partitions, and that
membership changes keep their rules.

You'll need a [Jepsen environment](https://github.com/jepsen-io/jepsen#setting-up-a-jepsen-environment)
of Debian trixie nodes, a `turboreld` binary on the control node, and
turborel-jdbc in your local Maven repository. turborel-jdbc is not published
yet, so build it from [turborel-java](https://github.com/turborel/turborel-java)
and install it with `mvn install:install-file -Dfile=turborel-jdbc-0.0.0.jar
-DgroupId=com.turborel -DartifactId=turborel-jdbc -Dversion=0.0.0
-Dpackaging=jar`. [docker/compose.yml](docker/compose.yml) makes nodes.

## Quickstart

To check list-append transactions at SERIALIZABLE under partitions and
crashes:

```sh
lein run test --binary bin/turboreld --workload append --nemesis partition,kill --time-limit 300 --concurrency 2n
```

To see whether READ COMMITTED keeps a single statement's snapshot while
nodes pause:

```sh
lein run test --binary bin/turboreld --workload statement-snapshot --isolation read-committed --nemesis pause
```

To lose un-fsynced writes on every crash, at Turborel's default durability:

```sh
lein run test --binary bin/turboreld --workload bank --nemesis lazyfs --time-limit 600
```

`lein run test --help` lists every option; `--pool-bytes` and
`--budget-bytes` set each node's buffer pool and memory budget. A run prints its seed, and
`--seed` replays it.

## Workloads

`append` and `wr` are Elle's list-append and read-write register over rows
of several tables, checked against the model of the `--isolation` level,
with stronger models checked too and marked as allowed to fail. `bank`
transfers between accounts, half of them relying on a CHECK constraint to
refuse overdrafts, and checks totals read by one SELECT and by one SELECT
per account. `register` is a linearizable compare-and-set register per key,
checked by Knossos. `set` and `set-full` insert unique rows and check that
none is lost, the latter reading all the while. `counter` checks increments
against reads. `long-fork` looks for reads that disagree on the order of
inserts. `monotonic` looks for lost updates and for reads that go back in
time. `g2` is write skew over predicates, which Elle does not cover.
`dirty` looks for aborted and intermediate reads. `internal` checks that a
transaction reads its own writes. `statement-snapshot` checks that one
statement reads one snapshot at every level. `ids` checks that sequence and
identity values never repeat. `users` checks that users and grants survive
crashes on every node, and that no node holds a user alone;
`--hold-sessions` keeps each client's session on the primary for its CREATE
USERs. `close` checks that a connection closed after a
failed statement commits nothing. `replica-reads` reads backups with
`REPLICATION.READ_AFTER` and checks they see the session's last write.

Some workloads test features a server or the driver may lack, and each
names the setting or statement it needs; the option giving the name can
change it. Without it, every operation completes unperformed and the test
is valid and marked skipped. `spread` runs large reads with their parts
spread over members (`EXECUTOR.SPREAD_MEMBERS`) and checks they match the
same read on one node. `read-only` turns `DATABASE.READ_ONLY` on and off
and checks that no change is acknowledged while it is on, whichever member
is primary. `storage-limit` starts each node with `STORAGE.MAX_BYTES` and
checks that changes are refused with class 53 while reads go on, deletes
free room and a raised cap takes changes. `databases` serves two databases
of its own beside each node's default (`SERVER.DATABASES`), exhausts and
then breaks one, and checks the other is unaffected; it needs a driver that
names a database as it connects. `restore` makes restore points under
load, restores several at once through the archive, and checks each holds
what was committed before its point and nothing after, each on a timeline
of its own; run it with `--standalone`.

Every transaction runs on the primary. Its first statement asks the node
for its role, and the transaction is refused on a backup, which may serve
stale reads by design. `--routing pinned` gives each client one node of its
own rather than the whole group.

## Nemeses

`partition` cuts the network into halves, rings, bridges, one-way splits and
the primary alone; `partition-primary`, `partition-ring` and
`partition-one-way` pick one shape, and `flap` heals and cuts every second.
`depose` isolates the primary until another member is primary, then heals
at once, so it opens its database again in place while its sessions'
statements are in flight.
`kill`, `kill-primary` and `kill-all` SIGKILL turboreld, and `pause` and `pause-primary`
SIGSTOP it. `lazyfs` mounts the data on lazyfs and loses un-fsynced writes
on each kill, and `torn-write` tears one log write mid-run. `clock` bumps
and strobes clocks, and gives each node its own clock by libfaketime, since
containers share one; a check confirms the skew reached turboreld.
libfaketime fakes the wall clock alone, leaving CLOCK_MONOTONIC to the
kernel; it would fake that with values of the wall clock that the kernel's
own timeouts do not share, so a process's timed waits never end.
`--faketime-monotonic fake` fakes it all the same. `packet`
delays, drops, duplicates and reorders packets; with it, or with
`slow-majority`, REPLICATION.TICK_MS is 500 unless `--tick-ms` says
otherwise, as a node's three ticks to connect must outlast a connection
the delay slows. `file-corruption` flips
bits in and truncates one node's files. `disk-full` fills one node's data
file system, and `disk-full-majority` a majority's, the primary's among them,
each until its turboreld fails a write. `member` removes and adds members by `ALTER DATABASE
REPLICATION MEMBERS` and offers a used member number again, and checks a
removed member refuses statements, but one the history shows cut off from
a majority, by a partition or pauses, from its removal until it served. `switchover`
hands primacy to a named member by `ALTER DATABASE REPLICATION PRIMARY TO`,
and `seed` adds a member again made from a backup of the primary
(`REPLICATION.SEED_BACKUP`); either is skipped where the server lacks the
statement or setting. `readdress` stops a member, moves its container to a
new address on the Docker network, starts it again, and checks it rejoins
within two minutes unless the history shows it cut off from a majority,
partitioned from the primary before the move or the one as its wait ended,
its disk filled or its files corrupted. One move is made 60 s into every
test with the fault, besides those the random mix draws.
It runs `docker` and `sudo` on the control node, as in Actions. `restart`
restarts the whole group. `watch-replicas` injects nothing; it records the
REPLICAS rows each node reports, every 5 s, in the history. `slow-majority`,
`restart-cluster` and `remove-first` are fixed schedules of faults `all`
has, for isolating one: a majority's packets delayed 200 ms ±100 ms from
5 s on, the whole group restarted every 60 s or so, and one member removed
10 s in. `standard` is
`partition,kill,pause`, and `all`
is every fault but `seed`.

The faults never by design leave fewer writable members than a quorum:
a disk fill takes only members that leave one, counting members down,
paused, partitioned away or in doubt after a membership change, and while
a disk is full a kill, pause or partition does too, or is skipped.
`disk-full-majority` fills a majority by design, and does so only as the
test's sole fault. `readdress` starts every member first and counts one
that exits as it starts, as one refusing files a fault damaged does, as
down. With no writable quorum, it first heals the
pauses, the partition and the full disks in force and settles a member
change in doubt; a move with still none is skipped, so its two minutes
count from a moment one exists, and a run with no move performed fails. A
file fault that finds no file to damage is skipped, as `:removed` on a node
no longer a member and as `:rebuilding` on one whose data directory is being
made again. The `faults` check lists each run's nemesis ops performed and
skipped, by kind.

When the time limit is up, every fault is healed, and after
`--recovery-time` each workload reads its final state, retrying until it
can; a group that serves no final read fails the `recovery` check.

## In GitHub Actions

The [turborel workflow](../.github/workflows/turborel.yml) runs the push
tests on every change here, the [nightly matrix](ci/nightly.json) every
night, and any test by hand:

```sh
gh workflow run turborel.yml -f workload=append -f nemesis=partition,kill -f isolation=all -f time_limit=300
```

`workload=all` runs every workload, `workload=nightly` the nightly
matrix, and `workload=release` the nightly matrix and the
[release's own tests](ci/release.json), whole-group kills among them, with
no test expected to fail. Each node's container is held to 2 GiB of memory, and each
job logs the runner's memory and disk, each turboreld's resident memory
and each node's out-of-memory kills every 30 s. The `turborel-repro` workflow runs `jepsen.turborel.repro.identity`,
which checks identity values returned by FINAL TABLE outside Jepsen, by
prepared and plain statements, and `repro/monotonic_probe.c`, which shows
how CLOCK_MONOTONIC looks to a process under each way the clock fault runs
libfaketime.

## Results

Each run's results are in `store/<test>/<time>/`. `results.edn` holds every
check's verdict, `history.txt` every operation, and `elle-<model>/` Elle's
anomalies, each with its cycle explained. Each node's directory holds
turboreld's diagnostics log, its configuration and a listing of its data
directory, and `clock-check.edn` holds the measured clocks. In Actions, the
store is the artifact `store-<test>`, and the run's summary tabulates every
test's verdict and anomalies. A matrix entry's `expected_fail` names a fault
of the server not yet mended: its test fails no job and is told as
`expected-fail`, or `valid-expected-fail` once it passes.

An operation is `:fail` only if it certainly had no effect, because it
failed before its COMMIT was sent, its session's database opened again
under it included, or its COMMIT was refused with class 40, TB911, 25006 or
53100. Timeouts, lost connections and commits in doubt are `:info`. The driver retries
nothing on its own, and the harness never sends a statement twice.

Anomalies the suite finds are reported to Turborel with the run, the
workload and the faults.

## License

Distributed under the Eclipse Public License, as Jepsen is.
