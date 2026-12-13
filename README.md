[![Build Status](https://github.com/logicsquad/quartz-redis-jobstore/actions/workflows/build.yml/badge.svg?branch=develop)](https://github.com/logicsquad/quartz-redis-jobstore/actions/workflows/build.yml)
[![Maven Central](https://img.shields.io/maven-central/v/net.logicsquad/quartz-redis-jobstore)](https://central.sonatype.com/artifact/net.logicsquad/quartz-redis-jobstore)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)

quartz-redis-jobstore
=====================

A [Quartz](https://www.quartz-scheduler.org) job store that keeps jobs,
triggers and calendars in [Redis](https://redis.io) or
[Valkey](https://valkey.io), on a single server, behind sentinels or in
a cluster, so that they outlive a restart and several schedulers can
share them.

## Quick start
Add the dependency:

```xml
<dependency>
    <groupId>net.logicsquad</groupId>
    <artifactId>quartz-redis-jobstore</artifactId>
    <version>2.1</version>
</dependency>
```

Name the store and the Redis host in `quartz.properties`:

```properties
org.quartz.threadPool.threadCount = 10
org.quartz.jobStore.class = net.joelinn.quartz.jobstore.RedisJobStore
org.quartz.jobStore.host = localhost
```

Then start a scheduler as usual:

```java
Scheduler scheduler = StdSchedulerFactory.getDefaultScheduler();
scheduler.start();
```

The store's package, `net.joelinn.quartz.jobstore`, is named after the
project's original author: see [About this fork](#about-this-fork).

## Requirements
* Java 21 or later
* Quartz 2.5.2 or later
* Redis 6.0 or later, or Valkey. The tests run against Redis 6.0.5 and
  Valkey 9, each as a single node, as a master behind a sentinel, and
  as a cluster of one node.

The store depends on Jedis 8.1, Jackson 2.23 and SLF4J 2.0. It leaves
out org.json and Gson, which Jedis uses only in its RedisJSON commands
and its multi-cluster failover, so an application that uses either
adds it itself.

## Configuration
The store reads its properties from `quartz.properties`. Each name
starts with `org.quartz.jobStore.`:

| Property | Default | Description |
| --- | --- | --- |
| `class` | | `net.joelinn.quartz.jobstore.RedisJobStore` (required) |
| `host` | | The Redis host (required). For sentinels or a cluster, a comma-separated list of hosts, each as `host` or `host:port`. |
| `port` | `6379` | The Redis port, and the port of any listed host that doesn't give one |
| `password` | none | The Redis password. Through sentinels, the master's. |
| `database` | `0` | The Redis database. A cluster always uses database 0. |
| `ssl` | `false` | Whether to connect to a single node over TLS |
| `redisSentinel` | `false` | Whether `host` lists Redis sentinels |
| `masterGroupName` | none | The sentinels' master group name (required if `redisSentinel` is `true`) |
| `redisCluster` | `false` | Whether `host` lists the nodes of a Redis cluster |
| `keyPrefix` | none | A prefix for every key the store uses, prepended as it is |
| `keyDelimiter` | `:` | The delimiter between the parts of a key |
| `lockTimeout` | `30000` | How long the store's lock lasts if it isn't released, in milliseconds |
| `misfireThreshold` | `60000` | How late a trigger can be before it has misfired, in milliseconds |
| `clusterCheckinInterval` | `240000` | How long a scheduler can go without checking in before it's taken as stopped, in milliseconds |
| `conTimeout` | `3000` | How long to wait for a connection to Redis, in milliseconds |
| `soTimeout` | `3000` | How long to wait for a reply from Redis, in milliseconds |
| `maxTotal` | `8` | The largest number of connections in the pool, or in each node's pool in a cluster |

### A single server
```properties
org.quartz.jobStore.class = net.joelinn.quartz.jobstore.RedisJobStore
org.quartz.jobStore.host = redis.example.com
org.quartz.jobStore.password = secret
org.quartz.jobStore.database = 2
org.quartz.jobStore.ssl = true
```

With `ssl` set, the store connects over TLS through the JVM's default
`SSLSocketFactory`, so it checks the server's certificate against the
JVM's trust store, which the system property `javax.net.ssl.trustStore`
can name.

### Sentinels
```properties
org.quartz.jobStore.class = net.joelinn.quartz.jobstore.RedisJobStore
org.quartz.jobStore.redisSentinel = true
org.quartz.jobStore.host = sentinel1.example.com:26379,sentinel2.example.com:26379,sentinel3.example.com:26379
org.quartz.jobStore.masterGroupName = mymaster
org.quartz.jobStore.password = secret
```

The store asks the sentinels for the master of `masterGroupName`, and
follows it when it fails over. `password` and `database` apply to the
master. The store reaches the sentinels themselves without a password
or TLS.

### A cluster
```properties
org.quartz.jobStore.class = net.joelinn.quartz.jobstore.RedisJobStore
org.quartz.jobStore.redisCluster = true
org.quartz.jobStore.host = node1.example.com:6379,node2.example.com:6379
org.quartz.jobStore.password = secret
```

The store finds the rest of the cluster from the nodes listed, and
sends each command to the node that holds its key, trying it up to five
times while nodes move or fail. It connects to the cluster without TLS.

### A client of your own
For anything the properties don't cover, such as TLS to a cluster or
through sentinels, sentinels with a password, or a pool configured
differently, an application can build one of Jedis's clients and give
it to the store. Quartz's `StdSchedulerFactory` creates the store
itself, so an application that does this creates its scheduler with
`DirectSchedulerFactory`:

```java
RedisClient client = RedisClient.builder()
        .hostAndPort("redis.example.com", 6379)
        .clientConfig(DefaultJedisClientConfig.builder().password("secret").build())
        .build();
RedisJobStore jobStore = new RedisJobStore().setRedisClient(client);
jobStore.setKeyPrefix("myapp:");

DirectSchedulerFactory factory = DirectSchedulerFactory.getInstance();
factory.createScheduler("scheduler", "scheduler-1", new SimpleThreadPool(10, Thread.NORM_PRIORITY), jobStore);
Scheduler scheduler = factory.getScheduler("scheduler");
scheduler.start();
```

`setRedisSentinelClient()` takes a `RedisSentinelClient` in the same
way, and `setRedisClusterClient()` a `RedisClusterClient`. The store
sends each command through the client, and closes it when the store
shuts down. `host`, `port`, `password`, `database`, `ssl`,
`redisSentinel`, `masterGroupName`, `redisCluster`, `conTimeout`,
`soTimeout` and `maxTotal` are then ignored. The other properties still
apply, set through the store's setters, as `setKeyPrefix()` is above.

A `RedisClient` or a `RedisSentinelClient` lends a connection from its
pool for each command, and doesn't test it first unless its pool
configuration says to. So after Redis drops the client's connections,
as it does when it restarts, the first command sent on each one fails.
A `RedisClusterClient` tries a failed command again. The connections
the store builds from its properties don't have this problem.

`setJedisPool()` and `setJedisCluster()`, which take Jedis's older
types, still work, but are deprecated, and go in 3.0.

## How it works
### Keys
The store keeps each job, trigger and calendar in a hash of its own,
and indexes them in sets. With no `keyPrefix` and the default
delimiter, these are its keys:

| Key | Type | Holds |
| --- | --- | --- |
| `job:<group>:<name>`, `job_data_map:<group>:<name>` | hash | A job, and its data |
| `jobs`, `job_groups`, `job_group:<group>` | set | Every job, every job group, and the jobs in a group |
| `job_triggers:<group>:<name>` | set | A job's triggers |
| `trigger:<group>:<name>`, `trigger_data_map:<group>:<name>` | hash | A trigger, and its data |
| `triggers`, `trigger_groups`, `trigger_group:<group>` | set | Every trigger, every trigger group, and the triggers in a group |
| `waiting_triggers`, `acquired_triggers`, `blocked_triggers`, `paused_triggers`, `paused_blocked_triggers`, `completed_triggers`, `error_triggers` | sorted set | The triggers in each state, scored by their next fire time, or a completed trigger by when it completed |
| `paused_trigger_groups`, `paused_job_groups` | set | The paused groups |
| `calendar:<name>` | hash | A calendar |
| `calendars`, `calendar_triggers:<name>` | set | Every calendar, and the triggers that use one |
| `trigger_lock:<group>:<name>` | string | The scheduler run that acquired a trigger |
| `blocked_jobs` | set | The non-concurrent jobs that are running |
| `job_blocked:<group>:<name>` | string | The scheduler run that's running a non-concurrent job |
| `fired_triggers` | hash | The firings of jobs that request recovery, until they complete |
| `last_instance_active_time` | hash | When each scheduler run last checked in |
| `last_triggers_release_time` | string | When the store last released triggers |
| `lock` | string | The store's lock |

`keyPrefix` is prepended to each key as it is, so `myapp:` gives
`myapp:jobs`. `keyDelimiter` takes the place of each `:` above.

### The lock
Every operation, a read as much as a write, first takes the store's
lock. The store sets `lock` to a random value if it isn't already set,
to expire after `lockTimeout`, and tries again every 75 to 125 ms until
it can. Once the operation is done, it deletes the lock if the lock
still has its value. So the operations of every scheduler sharing a
store run one at a time, and a scheduler that stops while it holds the
lock holds up the others for `lockTimeout` at most.

### Sharing a store
Schedulers share a store when they use the same Redis, database and
`keyPrefix`, whatever their names. Any of them can fire any trigger,
but each firing is fired once: a scheduler that acquires a trigger
locks it to its own run, and fires it only if it still holds it.

Each run of a scheduler checks in, from when it starts until it shuts
down, every quarter of `clusterCheckinInterval`, and each time it
acquires triggers. A run that hasn't checked in for
`clusterCheckinInterval` is taken as stopped, and the next time any
scheduler acquires triggers:

* the triggers the stopped run had acquired go back to waiting, to be
  fired, or to misfire, as their schedules say;
* the triggers held back while it ran a non-concurrent job are released;
* the jobs it was running that request recovery are run again.

The store also releases, every ten minutes, any acquired trigger whose
lock has expired, ten minutes after it was acquired.

A scheduler that shuts down releases the triggers it has acquired but
not fired, so that another can fire them at once. A non-concurrent
job's other triggers stay held back until the run is taken as stopped,
as the job may still be running.

The store tells each run apart by its instance id and a random suffix,
so schedulers sharing a store needn't have different instance ids, and
a restarted scheduler is a new run, whose earlier run is taken as
stopped once its check-in lapses. Setting
`org.quartz.scheduler.instanceId = AUTO` gives each scheduler its host
name and the time it started, which makes runs easier to tell apart in
the log and in Redis.

### Non-concurrent jobs
A job annotated with `@DisallowConcurrentExecution` runs one firing at
a time across all the schedulers sharing a store. While it runs, its
other triggers are blocked, until the job completes or its run is taken
as stopped.

### Recovery
A job that requests recovery, and was running when its scheduler
stopped, is run again once the scheduler's run is taken as stopped. As
in Quartz's JDBC store, it's fired by a one-shot trigger of its own in
the `RECOVERING_JOBS` group, set for the original fire time, and
`JobExecutionContext.isRecovering()` is true. That includes a job still
running when its scheduler shuts down without waiting for its jobs, as
the store can't then record that the job completed. Unlike the JDBC
store, a scheduler restarted with the same instance id waits for its
earlier run to be taken as stopped, rather than recovering that run's
jobs as it starts.

## Limitations
* **Triggers.** Only `SimpleTrigger` and `CronTrigger` can be stored.
  Storing any other, such as a `CalendarIntervalTrigger` or a
  `DailyTimeIntervalTrigger`, fails.
* **Calendars.** Each of Quartz's calendars can be stored, on base
  calendars too. An `AnnualCalendar`'s excluded days are stored as days
  in its time zone, or in the JVM's default when it has none, so give
  it a time zone if schedulers in different time zones share the store.
  A calendar of a class of your own is stored only if it can be read
  back: Jackson has to be able to write it as JSON, and make it again
  from that JSON.
* **Job data.** Each value in a job's or a trigger's `JobDataMap` is
  stored as its `toString()`, and read back as a `String`. A `null`
  value isn't stored. As with the `useProperties` setting of Quartz's
  JDBC store, put only strings in it.
* **Priority.** Triggers are acquired in the order of their fire times
  alone. A trigger's priority is kept, but doesn't decide which of two
  triggers due at the same time fires first.
* **Names.** The names and groups of jobs and triggers, and the names
  of calendars, can't contain `keyDelimiter`, as the store splits keys
  on it to read them. So `keyDelimiter` is best made of punctuation
  other than `_`: the store's names for its keys and for the triggers
  that recover jobs, and Quartz's own group names, such as `DEFAULT`,
  have letters, digits and `_` in them.
* **Scheduler names.** A scheduler's name isn't part of the store's
  keys, so schedulers with different names that use the same Redis,
  database and `keyPrefix` share one store. Give each its own
  `keyPrefix` or database.
* **Atomicity.** An operation is several Redis commands, and only
  setting a trigger's state on a single node or through sentinels is a
  transaction. If Redis is lost partway through an operation, Quartz
  gets a `JobPersistenceException`, and the operation may be left
  partly done.
* **The lock.** An operation that takes longer than `lockTimeout` can
  overlap the next. As Redis replicates asynchronously, a master that
  fails over can lose the lock, so that two operations overlap.
* **Recovery of jobs stored before 2.1.** 1.2.0 and 2.0 didn't store
  `requestsRecovery()`, so a job they stored reads back with it `false`
  until it's stored again. They don't record the jobs they run, so a
  job one of them was running isn't run again.

## Upgrading from 1.2.0
2.0 and later are published as `net.logicsquad:quartz-redis-jobstore`,
in place of `net.joelinn:quartz-redis-jobstore`. They keep the package,
so `org.quartz.jobStore.class` stays as it is, but don't keep both jars
on the classpath. They store jobs, triggers and calendars in the same
keys and fields as 1.2.0, to which 2.1 adds a job's `requestsRecovery`.
So they read what 1.2.0 stored, and 1.2.0 reads what they store, but
for some calendars:

* 1.2.0 didn't store all of a `DailyCalendar`, or of a calendar on a
  base calendar, so one that it stored can't be read, by it or by any
  later version. Store it again.
* 1.2.0 and 2.0 can't read a `CronCalendar`, a `DailyCalendar` or a
  calendar on a base calendar that 2.1 or later stores, as they couldn't
  read those they stored themselves.

Upgrade together all the schedulers that share a store, as one on 1.2.0
or 2.0 releases the triggers that 2.1 and later block while a
non-concurrent job runs.

They need Java 21 and Quartz 2.5.2. With nothing set, a single node or
a sentinel's master waits 3,000 ms to connect or for a reply, where
1.2.0 waited 2,000 ms. The [CHANGELOG](CHANGELOG.md) lists every change
in each release.

## Building
```
mvn verify
```

The tests run against servers in Docker, which
[Testcontainers](https://testcontainers.com) starts, so Docker must be
running. The tests run against a single node, through a sentinel, and
against a cluster of one node. `mvn verify` tests against
Valkey 9; another image can be named, as in
`mvn verify -Dredis.image=redis:6.0.5`. `mvn verify -Dcoverage` writes
a report of the tests' coverage to `target/site/jacoco`.

## About this fork
This is the [Logic Squad](https://logicsquad.net) fork of
quartz-redis-jobstore. Joe Linn created the project, and developed and
maintained it at
[jlinn/quartz-redis-jobstore](https://github.com/jlinn/quartz-redis-jobstore)
up to its 1.2.0 release in 2021. It was inspired by
[redis-quartz](https://github.com/RedisLabs/redis-quartz). The original
project no longer appears to be under active development, so we're
carrying it on here, with our thanks to Joe for his work.

Lucee maintains another fork, published as
`org.lucee:quartz-redis-jobstore`. The two are separate projects,
though their version numbers overlap. All three artifacts share a
package, so a project should use only one of them.

quartz-redis-jobstore is licensed under the
[Apache License, Version 2.0](LICENSE).
