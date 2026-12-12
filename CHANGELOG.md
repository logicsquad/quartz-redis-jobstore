# Changelog

The format here is based on
[Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this
project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [2.1] - 2026-12-13
Fixes for bugs reported against the original project and found since,
many of them in how schedulers that share a store take over from one
that stops, and the move to Jedis's `RedisClient`. 2.1 reads what 2.0
and 1.2.0 stored, but for the calendars they didn't store in full.
Upgrade together all the schedulers that share a store, as a 2.0
scheduler releases the triggers that 2.1 blocks while a non-concurrent
job runs.

### Added
- `setRedisClient()`, `setRedisSentinelClient()` and
  `setRedisClusterClient()`, which give the store a Jedis client that
  the application builds. The store uses it a command at a time, as
  Jedis means it to be used, and closes it on shutdown. #20
- A job that requests recovery, and was running when its scheduler
  stopped, is run again once that scheduler's check-in lapses, as in
  Quartz's JDBC store. It runs from a one-shot trigger in the
  `RECOVERING_JOBS` group, with `isRecovering()` true and the original
  trigger's key. #42
- Tests in every mode: each store test runs on a single node, through a
  sentinel to its master, and on a cluster. #22
- Javadoc for every public and protected member, which gives each
  setter's unit, default and the modes it applies to. #35
- An `Automatic-Module-Name` for the jar, `net.joelinn.quartz.jobstore`,
  and reproducible builds. #23

### Changed
- The store builds its own connections with Jedis's newer API, rather
  than as a `JedisPool`, `JedisSentinelPool` or `JedisCluster`: a
  `RedisClusterClient` for a cluster, and for a single node or a
  sentinel's master, a connection lent for each operation and tested as
  it's lent, as 2.0's pools did. Every property carries over, and the
  connections keep RESP2. #20
- `RedisStorage` keeps the store's data in every mode, and its methods
  take `JedisCommands` in place of `Jedis`. Code that calls or
  subclasses the storages directly has to change. #20
- The storages no longer declare a `ClassNotFoundException`, which they
  never threw. That's binary compatible, but code that calls them
  directly and catches it won't compile. #36
- What the store keeps in Redis: a job's hash has a `requestsRecovery`
  field; check-ins, trigger locks and job blocks hold a run id, the
  instance id and a UUID, which is new at each start of the store; a new
  hash, `fired_triggers`, records each firing of a job that requests
  recovery until the job completes; and an `AnnualCalendar`'s days are
  stored at noon in its time zone. 2.1 still understands the instance
  ids that 2.0 stored. #17, #18, #42, #49
- A trigger's fire instance id is unique to each firing, made of the
  run's id and a count, where it was the same for every firing of the
  trigger. #42
- `storeCalendar()` reads a calendar back before it stores it, and fails
  with a `JobPersistenceException` if it can't, leaving in place any
  calendar it would have replaced. #47
- Once it has shut down, the store refuses every operation, and
  `shutdown()` waits for the operations in flight, for up to
  `lockTimeout`. #31
- The README is rewritten, with a quick start, an example for each mode,
  how the store works, and its limitations in full. #24
- The build needs Maven 3.6.3 or later. The integration tests wait with
  `CountDownLatch` in place of ConcurrentUnit, and no longer rely on
  timing that could fail one now and then. #23, #50

### Deprecated
- `setJedisPool()` and `setJedisCluster()`, in favour of the client
  setters, and `RedisClusterStorage`, now an empty subclass of
  `RedisStorage`. They work until they're removed in 3.0. #20

### Removed
- org.json and Gson, which Jedis brings but the store doesn't use. An
  application that uses Jedis's RedisJSON commands has to declare Jedis
  itself. #21

### Fixed
- A stopped scheduler's acquired triggers are released
  `clusterCheckinInterval` after its last check-in, 4 minutes by
  default, whatever the instance ids. They took up to 10 minutes, or
  about 20 with a fixed id, and a live scheduler's acquired triggers
  could be released from under it. #17
- A scheduler whose worker threads are all busy is no longer taken as
  stopped: the store checks it in from a thread of its own, at start and
  then every quarter of `clusterCheckinInterval`, until it shuts down.
  #38
- A non-concurrent job's triggers stay blocked however long it runs.
  After ten minutes they were released, so the job could start again.
  #39
- A scheduler that shuts down releases the triggers it acquired and
  didn't fire, so that another fires them on time. #43
- A store's shutdown closes a cluster's connections, and a
  cluster-backed store no longer goes on working after it. #29, #31
- A trigger whose class, or whose job's class, is missing is put in the
  error state, as in Quartz's JDBC store, rather than stopping every
  trigger being acquired. Once the class is back,
  `resetTriggerFromErrorState()` lets it fire again. #37
- A firing gives Quartz the time it was scheduled for, and that time
  becomes the trigger's previous fire time, in place of the time the
  store handled the firing, usually milliseconds later. A trigger's
  count of its firings is kept. #14, #15, #19
- A non-concurrent job no longer runs concurrently on a cluster, from
  the trigger it fired or one stored while it ran. On a single node or
  through a sentinel, its last firing is no longer fired again once its
  scheduler's check-in lapses. #20, #25, #40
- On a single node or through a sentinel, a change of a trigger's state
  is a transaction, so one that fails no longer leaves the trigger in no
  state. #16
- A store given `setJedisPool()` or `setJedisCluster()` no longer fails
  on every operation. #27
- A trigger stored over another keeps nothing of the old one: none of
  its fields or job data, nor its place in its job's or its calendar's
  set of triggers. A job stored over another keeps none of its fields,
  such as its description. #26, #30, #32, #41
- A removed trigger leaves its calendar's set of triggers. A removed
  job's triggers leave no job data behind, and a trigger group that
  other triggers are still in is kept. #28, #33
- Storing a calendar with `updateTriggers` stores its triggers' new fire
  times, and completes a trigger it leaves none. #34
- A resumed trigger group is no longer paused, a group paused by a
  pattern is listed as paused, and a group paused while it had no
  triggers is resumed by a pattern. #44
- A job's `requestsRecovery()` is stored. A job stored before 2.1 reads
  back with it `false` until it's stored again. #18
- Each of Quartz's calendars is stored so that it reads back, on base
  calendars too. A `CronCalendar`, a `DailyCalendar` or a calendar on a
  base calendar didn't, so a trigger on one couldn't fire. A
  `DailyCalendar`, or a calendar on a base calendar, that 2.0 stored has
  to be stored again. #47
- An `AnnualCalendar`'s excluded days no longer move back a day in a
  time zone ahead of UTC. Days stored before 2.1 are read in the
  calendar's time zone. #49
- A `keyDelimiter` such as `|`, `.` or `*` no longer stops the store
  reading its keys. #48

## [2.0] - 2026-12-10
The first release of Logic Squad's fork, which carries the project on
from Joe Linn's 1.2.0. It's published as
`net.logicsquad:quartz-redis-jobstore`, keeps the package
`net.joelinn.quartz.jobstore`, and stores exactly what 1.2.0 stored:
it reads what 1.2.0 left in Redis, and 1.2.0 reads what it stores. The
README's
[Upgrading from 1.2.0](https://github.com/logicsquad/quartz-redis-jobstore#upgrading-from-120)
says what a 1.2.0 user needs to know.

### Added
- The four methods that Quartz has added to `JobStore` since 2.2.1:
  `getAcquireRetryDelay()`, which returns `JobStoreSupport`'s
  15,000 ms, `resetTriggerFromErrorState()`, `getJobDetails()` and
  `getTriggersByJobAndTriggerGroup()`. 1.2.0 doesn't have them, so on
  a later Quartz a call to any of them throws an
  `AbstractMethodError`. #5
- The job-store properties `conTimeout`, `soTimeout` and `maxTotal`,
  which set the pool's timeouts and size in every Redis mode. In 1.2.0
  the timeouts couldn't be set without a subclass, and only a cluster
  read them. #8
- Tests against data that 1.2.0 stored, in both directions: 2.0 reads
  each object back, and stores exactly the same keys and fields. #7

### Changed
- The project is published as `net.logicsquad:quartz-redis-jobstore`,
  in place of `net.joelinn:quartz-redis-jobstore`. The package is
  unchanged, so `org.quartz.jobStore.class` stays as it is, but don't
  keep both jars on the classpath. #1, #2
- Java 21 or later is required. #2
- Quartz 2.5.2 or later is required. Jobs are stored as before,
  although Quartz 2.5 renamed `isConcurrentExectionDisallowed()`. #5
- Jedis goes from 3.3.0 to 8.1.0. `setJedisCluster()` takes a
  `JedisCluster`, and a pool given to `setJedisPool()` is still a
  `Pool<Jedis>`. The store needs Redis 6.0 or later, or Valkey, and is
  tested against Redis 6.0.5 and Valkey 9. Sentinel and cluster
  support is kept from 1.2.0, but isn't tested. #6
- With nothing set, a single node or a sentinel's master now waits
  3,000 ms to connect or for a reply, where 1.2.0 waited 2,000 ms. Set
  `conTimeout` and `soTimeout` to 2000 to keep 1.2.0's timeouts. #8
- Jackson goes from 2.11.1 to 2.23.0, and SLF4J's API from 1.7.7 to
  2.0.20, which Quartz 2.5.2 asks for. #3, #10
- The tests run on JUnit Jupiter, against Valkey 9 or Redis 6.0.5 in a
  container that Testcontainers starts, in place of embedded Redis
  2.8.19, so building needs Docker. #4
- Each Java source file carries the Apache 2.0 licence header, and
  those that 2.0 has changed say so. The README says what has changed
  since 1.2.0, and lists every property with its default. #12, #13

### Removed
- The jar with dependencies is no longer attached to a release. #2
- The dependency on `quartz-jobs`, which the store doesn't use. #5
- `JedisClusterCommandsWrapper`, since Jedis 8's `JedisCluster`
  implements the commands itself. #6

### Fixed
- A Redis that can't be reached, or that is lost during an operation,
  fails the call with a `JobPersistenceException`, which Quartz's
  callers catch, rather than with an unchecked
  `JedisConnectionException`. If the operation had already failed,
  its own failure is the one reported. #9

## Before 2.0
Joe Linn's changelog from the original project, as he left it at
1.2.0.
### 2019-07-02
* Upgrade to Jedis 3.0.1

### 2019-06-26
* Delete job data map set from Redis prior to storing new job data when updating / overwriting a job. 
This will prevent keys which were removed from the job's data map prior to storage from being preserved.

### 2018-03-01
* Detect dead schedulers and unblock their blocked triggers
* Keep track of `previousFireTime` for triggers

### 2018-02-27
* Set fire instance id on retrieved triggers
* Fixed a bug where trigger locks would get incorrectly removed for non-concurrent jobs

### 2016-12-30
* Fix a bug when handling trigger firing for triggers with no next fire time

### 2016-12-04
* Fixed handling of jobs marked with `@DisallowConcurrentExecution`.

### 2016-10-30
* Fix serialization of HolidayCalendar

### 2016-10-23
* Add support for storing trigger-specific job data

### 2016-05-04
* Add support for Redis password

### 2016-03-17
* Allow Redis db to be set when using Sentinel

### 2016-03-02
* Fix a bug where acquired triggers were not being released.

### 2016-01-31
* Add support for Redis Sentinel

### 2015-08-19
* Add support for [Jedis cluster](https://github.com/xetorthio/jedis#jedis-cluster).
* Allow a pre-configured Pool<Jedis> or JedisCluster to be passed in to RedisJobStore.
* Update to Jackson v2.6.1.

### 2014-12-09
* Remove Guava dependency

### 2014-09-24
* Add the ability to specify a redis database.
* Fix setter methods for `keyPrefix` and `keyDelimiter` properties.
* Set default port to 6379.

### 2014-08-21
* Fix a bug where non-durable jobs with only one trigger would be deleted when replaceTrigger() was called with that trigger.

### 2014-07-25
* Handle `ObjectAlreadyExistsException` separately in RedisJobStore::storeJobAndTrigger()

### 2014-07-24
* Enable the use of all GroupMatchers (not just EQUALS)