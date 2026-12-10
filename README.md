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
> quartz-redis-jobstore 2.0, in development, brings the store up to
> date with current releases of Quartz, Jedis and Java, and is
> published as `net.logicsquad:quartz-redis-jobstore`. It keeps the
> original's package, `net.joelinn.quartz.jobstore`, and the way it
> stores its data in Redis.
>
> Lucee maintains another fork, published as
> `org.lucee:quartz-redis-jobstore`. The two are separate projects,
> though their version numbers overlap. All three artifacts share a
> package, so a project should use only one of them.

A [Quartz Scheduler](http://quartz-scheduler.org/) JobStore using [Redis](http://redis.io).

This project was inspired by [redis-quartz](https://github.com/RedisLabs/redis-quartz), and provides similar functionality with some key differences:

* Redis database and key prefix are configurable.
* Redis' [recommended distributed locking method](http://redis.io/topics/distlock) is used.
* All of the functionality of this library is covered by a [test suite](https://github.com/logicsquad/quartz-redis-jobstore/tree/develop/src/test/java/net/joelinn/quartz).

## Requirements
* Java 21 or higher
* Quartz 2.5.2 or higher
* Redis 6.0 or higher, or Valkey. The tests run against Redis 6.0.5 and
  Valkey 9. Sentinel and cluster support is kept from 1.2.0, but isn't
  tested.

## Installation
Maven dependency:
```xml
<dependency>
    <groupId>net.logicsquad</groupId>
    <artifactId>quartz-redis-jobstore</artifactId>
    <version>2.0</version>
</dependency>
```

## Configuration
The following properties may be set in your `quartz.properties` file:
```
# set the scheduler's JobStore class (required)
org.quartz.jobStore.class = net.joelinn.quartz.jobstore.RedisJobStore

# set the Redis host (required)
org.quartz.jobStore.host = <your redis host or a comma-delimited list of host:port if clustered use is desired>

# set the scheduler's trigger misfire threshold in milliseconds (optional, defaults to 60000)
org.quartz.jobStore.misfireThreshold = 60000

# set the redis password (optional, defaults null)
org.quartz.jobStore.password = <your redis password>

# set the redis port (optional, defaults to 6379)
org.quartz.jobStore.port = <your redis port>

# enable Redis clustering (optional, defaults to false)
org.quartz.jobStore.redisCluster = <true or false> 

# enable Redis sentinel (optional, defaults to false)
org.quartz.jobStore.redisSentinel = <true or false>

# set the sentinel master group name (required if redisSentinel = true)
org.quartz.jobStore.masterGroupName = <your master group name>

# set the redis database (optional, defaults to 0)
org.quartz.jobStore.database: <your redis db>

# set the Redis key prefix for all JobStore Redis keys (optional, defaults to none)
org.quartz.jobStore.keyPrefix = a_prefix_

# set the Redis lock timeout in milliseconds (optional, defaults to 30000)
org.quartz.jobStore.lockTimeout = 30000

# enable SSL (defaults to false)
org.quartz.jobStore.ssl = <true or false>

# set how long to wait for a connection to Redis, in milliseconds (optional, defaults to 3000)
org.quartz.jobStore.conTimeout = 3000

# set how long to wait for a reply from Redis, in milliseconds (optional, defaults to 3000)
org.quartz.jobStore.soTimeout = 3000

# set the largest number of connections in the pool, or in each node's pool if clustered (optional, defaults to 8)
org.quartz.jobStore.maxTotal = 8
```

The two timeouts and `maxTotal` apply in every mode. Up to 1.2.0, only a
cluster read the timeouts, and a single node or a sentinel's master
waited 2,000 ms.

## Building
The tests run against a server in Docker, which
[Testcontainers](https://testcontainers.com) starts, so Docker must be
running. `mvn verify` tests against Valkey 9; another image can be
named, as in `mvn verify -Dredis.image=redis:6.0.5`.

## Limitations
All GroupMatcher comparators have been implemented. 
Aside from that, the same limitations outlined in [redis-quartz's readme](https://github.com/RedisLabs/redis-quartz#limitations) apply.
