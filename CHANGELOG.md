# Changelog

The format here is based on
[Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this
project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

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