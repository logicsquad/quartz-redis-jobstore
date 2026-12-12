[![Build Status](https://github.com/logicsquad/quartz-redis-jobstore/actions/workflows/build.yml/badge.svg?branch=develop)](https://github.com/logicsquad/quartz-redis-jobstore/actions/workflows/build.yml)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)

quartz-redis-jobstore
=====================

> **This is the [Logic Squad](https://logicsquad.net) fork of
> quartz-redis-jobstore.** quartz-redis-jobstore was created by Joe
> Linn, who developed and maintained it at
> [jlinn/quartz-redis-jobstore](https://github.com/jlinn/quartz-redis-jobstore)
> up to its 1.2.0 release in 2021. The original project no longer
> appears to be under active development, so we're carrying it on
> here, with our thanks to Joe for his work.
>
> quartz-redis-jobstore 2.0 brings the store up to date with current
> releases of Quartz, Jedis and Java, and is published as
> `net.logicsquad:quartz-redis-jobstore`. It keeps the original's
> package, `net.joelinn.quartz.jobstore`, and stores exactly what 1.2.0
> stored in Redis. [Upgrading from 1.2.0](#upgrading-from-120) says
> what has changed.
>
> Lucee maintains another fork, published as
> `org.lucee:quartz-redis-jobstore`. The two are separate projects,
> though their version numbers overlap. All three artifacts share a
> package, so a project should use only one of them.

A [Quartz Scheduler](http://quartz-scheduler.org/) JobStore using [Redis](http://redis.io).

This project was inspired by [redis-quartz](https://github.com/RedisLabs/redis-quartz), and provides similar functionality with some key differences:

* Redis database and key prefix are configurable.
* Redis' [recommended distributed locking method](http://redis.io/topics/distlock) is used.
* A [test suite](https://github.com/logicsquad/quartz-redis-jobstore/tree/develop/src/test/java/net/joelinn/quartz) runs against a single Redis or Valkey server, and checks what the store reads and writes against data that 1.2.0 stored.

## Requirements
* Java 21 or higher
* Quartz 2.5.2 or higher
* Redis 6.0 or higher, or Valkey. The tests run against Redis 6.0.5 and
  Valkey 9, each as a single node, as a master with a sentinel, and as
  a cluster of one node.

## Installation
Maven dependency:
```xml
<dependency>
    <groupId>net.logicsquad</groupId>
    <artifactId>quartz-redis-jobstore</artifactId>
    <version>2.0</version>
</dependency>
```

## Upgrading from 1.2.0
2.0 stores exactly what 1.2.0 stored, in the same keys and fields. It
reads the jobs, triggers and calendars that 1.2.0 left in Redis, and
1.2.0 can read what 2.0 stores. The tests check both against data that
1.2.0 stored. Beyond that:

* **Coordinates.** Replace `net.joelinn:quartz-redis-jobstore` with
  `net.logicsquad:quartz-redis-jobstore`. The package is unchanged, so
  `org.quartz.jobStore.class` stays as it is. Don't keep both jars on
  the classpath: they share a package.
* **Java 21 and Quartz 2.5.2.** 2.0 implements the methods that Quartz
  has added to `JobStore` since 2.2.1, which 1.2.0 doesn't, and stores
  jobs as before although Quartz 2.5 renamed
  `isConcurrentExectionDisallowed()`.
* **Dependencies.** 2.0 depends on Jedis 8.1.0, Jackson 2.23 and SLF4J
  2.0. With Jedis 8, `setJedisCluster()` takes a `JedisCluster`, and
  `JedisClusterCommandsWrapper` is gone. A pool given to
  `setJedisPool()` is still a `Pool<Jedis>`.
* **Timeouts and pool size.** `conTimeout`, `soTimeout` and the new
  `maxTotal` are properties, and apply in every mode. With nothing set,
  a single node or a sentinel's master now waits 3,000 ms to connect or
  for a reply, where 1.2.0 waited 2,000 ms.
* **Failures.** A Redis that can't be reached, or is lost during an
  operation, now fails with a `JobPersistenceException`, which Quartz's
  callers catch, rather than with an unchecked
  `JedisConnectionException`.

## Configuration
Set the store's properties in your `quartz.properties` file. At the
least:

```properties
org.quartz.jobStore.class = net.joelinn.quartz.jobstore.RedisJobStore
org.quartz.jobStore.host = localhost
```

Each property's name starts with `org.quartz.jobStore.`:

| Property | Default | Description |
| --- | --- | --- |
| `class` | | `net.joelinn.quartz.jobstore.RedisJobStore` (required) |
| `host` | | The Redis host (required). For a cluster or sentinels, a comma-separated list of hosts, each as `host` or `host:port`. |
| `port` | `6379` | The Redis port, and the port of any listed host that doesn't give one |
| `password` | none | The Redis password |
| `database` | `0` | The Redis database. A cluster always uses database 0. |
| `ssl` | `false` | Whether to connect to a single node over TLS |
| `redisCluster` | `false` | Whether `host` lists the nodes of a Redis cluster |
| `redisSentinel` | `false` | Whether `host` lists Redis sentinels |
| `masterGroupName` | none | The sentinels' master group name (required if `redisSentinel` is `true`) |
| `keyPrefix` | none | A prefix for every key the store uses |
| `keyDelimiter` | `:` | The delimiter between the parts of a key |
| `lockTimeout` | `30000` | How long the store's lock lasts if it isn't released, in milliseconds |
| `misfireThreshold` | `60000` | How late a trigger can be before it has misfired, in milliseconds |
| `clusterCheckinInterval` | `240000` | How long a scheduler can go without checking in, as it does every quarter of this interval once started, and each time it acquires triggers, before the triggers it holds are released and the jobs it was running that request recovery are run again, including those from before a restart, in milliseconds |
| `conTimeout` | `3000` | How long to wait for a connection to Redis, in milliseconds |
| `soTimeout` | `3000` | How long to wait for a reply from Redis, in milliseconds |
| `maxTotal` | `8` | The largest number of connections in the pool, or in each node's pool in a cluster |

An application that creates the store itself can give it one of Jedis's
clients before Quartz initializes it, in place of the connection
properties: `setRedisClient()` for a single node,
`setRedisSentinelClient()` for a master found through sentinels, or
`setRedisClusterClient()` for a cluster. The store sends each command
through the client, and closes it when the store shuts down.
`setJedisPool()` and `setJedisCluster()` still work, but are
deprecated, and go in 3.0.

## Building
The tests run against servers in Docker, which
[Testcontainers](https://testcontainers.com) starts, so Docker must be
running on the machine that runs them. The store's tests run against a
single node, through a sentinel and against a cluster of one node.
`mvn verify` tests against Valkey 9; another image can be named, as in
`mvn verify -Dredis.image=redis:6.0.5`.

## Limitations
All GroupMatcher comparators have been implemented. 
Aside from that, the same limitations outlined in [redis-quartz's readme](https://github.com/RedisLabs/redis-quartz#limitations) apply.

A job that requests recovery is run again if its scheduler stops
before the job completes, once the scheduler's check-in lapses. As in
Quartz's JDBC store, it's fired by a trigger of its own in the
`RECOVERING_JOBS` group, and `JobExecutionContext.isRecovering()` is
true. That includes a job still running when its scheduler shuts down
without waiting for its jobs, as the store can't then record that the
job completed. 1.2.0 and 2.0 didn't store `requestsRecovery()`, so a
job they stored reads back with it `false` until it's stored again, and
they don't record the jobs they run, so a job one of them was running
isn't run again.
