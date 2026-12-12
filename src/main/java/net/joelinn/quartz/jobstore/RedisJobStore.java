/**
 * Copyright (C) 2014 Joe Linn
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */
// Modifications copyright (C) 2026 Logic Squad.
package net.joelinn.quartz.jobstore;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.ObjectMapper;
import net.joelinn.quartz.jobstore.mixin.AnnualCalendarModule;
import net.joelinn.quartz.jobstore.mixin.BaseCalendarMixin;
import net.joelinn.quartz.jobstore.mixin.CronCalendarMixin;
import net.joelinn.quartz.jobstore.mixin.CronTriggerMixin;
import net.joelinn.quartz.jobstore.mixin.DailyCalendarMixin;
import net.joelinn.quartz.jobstore.mixin.HolidayCalendarMixin;
import net.joelinn.quartz.jobstore.mixin.JobDetailMixin;
import net.joelinn.quartz.jobstore.mixin.TriggerMixin;
import org.quartz.Calendar;
import org.quartz.*;
import org.quartz.impl.calendar.BaseCalendar;
import org.quartz.impl.calendar.CronCalendar;
import org.quartz.impl.calendar.DailyCalendar;
import org.quartz.impl.calendar.HolidayCalendar;
import org.quartz.impl.matchers.GroupMatcher;
import org.quartz.spi.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.*;
import redis.clients.jedis.commands.JedisCommands;
import redis.clients.jedis.exceptions.JedisException;
import redis.clients.jedis.providers.ConnectionProvider;
import redis.clients.jedis.providers.PooledConnectionProvider;
import redis.clients.jedis.providers.SentineledConnectionProvider;
import redis.clients.jedis.util.Pool;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Joe Linn
 * 7/12/2014
 */
@SuppressWarnings("unchecked")
public class RedisJobStore implements JobStore {
    private static final Logger logger = LoggerFactory.getLogger(RedisJobStore.class);

    /**
     * Delay in milliseconds before trying again to acquire triggers
     */
    private static final long ACQUIRE_RETRY_DELAY = 15_000L;

    /**
     * A pool given to the store, which lends it a connection for each operation
     */
    private Pool<Jedis> jedisPool;

    /**
     * A client given to the store, or a cluster's client built from its properties, which lends a connection for each
     * command
     */
    private UnifiedJedis client;

    /**
     * Built from the store's properties for a single node, or a master found through sentinels: lends the store a
     * connection for each operation, as 2.0's pools did
     */
    private ConnectionProvider connectionProvider;

    /**
     * Set once the store has shut down, after which it refuses every operation rather than reconnect
     */
    private volatile boolean shutDown;

    /**
     * Held shared by each operation, and exclusively by {@link #shutdown()}, which so waits for those in flight
     */
    private final ReentrantReadWriteLock operations = new ReentrantReadWriteLock();

    /**
     * Checks the scheduler in from a thread of the store's own, from when it starts until it shuts down
     */
    private ScheduledExecutorService checkIns;

    /**
     * The triggers the scheduler has acquired, and not yet fired or released, which {@link #shutdown()} releases. It
     * changes as Redis does, under the store's lock, so that it's whole once {@code shutdown()} has waited for the
     * operations in flight. A trigger in it that's no longer acquired is left alone.
     */
    private final Set<TriggerKey> acquired = ConcurrentHashMap.newKeySet();

    private static final String SHUT_DOWN = "The job store has shut down.";

    /**
     * Redis lock timeout in milliseconds
     */
    protected int lockTimeout = 30_000;

    /**
     * Redis host
     */
    protected String host;

    /**
     * Redis port
     */
    protected int port = 6379;

    /**
     * Redis password
     */
    protected String password;

    /**
     * Redis database
     */
    protected short database = 0;

    /**
     * Redis sentinel master group name
     */
    protected String masterGroupName;

    /**
     * Redis key prefix
     */
    protected String keyPrefix = "";

    /**
     * Redis key delimiter
     */
    protected String keyDelimiter = ":";

    /**
     * Set to true if the store should use a cluster. {@link #host} will be split on ',', and the resulting strings
     * will be used as hostnames for the cluster nodes.
     */
    private boolean redisCluster;

    /**
     * Set to true if the store should find its master through sentinels. {@link #host} will be split on ',', and the
     * resulting strings will be used as hostnames for the sentinel nodes. {@link #masterGroupName} will be
     * used as the master group name.
     */
    private boolean redisSentinel;

    private int misfireThreshold = 60_000;

    /**
     * The scheduler's instance id, given before the store is initialized
     */
    protected String instanceId;

    /**
     * The storage, for a single node or a cluster, set up when the store is initialized
     */
    protected AbstractRedisStorage storage;

    /**
     * Connection timeout in milliseconds, in every mode
     */
    protected int conTimeout = 3000;

    /**
     * connection retries counter
     */
    protected int conRetries = 5;

    /**
     * Socket timeout in milliseconds, in every mode
     */
    protected int soTimeout = 3000;

    /**
     * Largest number of connections in the pool (in cluster mode, in each node's pool); 8 is commons-pool2's default
     */
    protected int maxTotal = 8;

    /**
     * ssl flag
     */
    protected boolean ssl = false;


    /**
     * Time in MILLISECONDS after which an inactive clustered scheduler will be considered dead.
     */
    protected long clusterCheckinInterval = 4 * 60 * 1000;

    /**
     * Creates a store, which Quartz configures through its setters and then initializes.
     */
    public RedisJobStore() {
    }


    /**
     * Gives the store a pool to use, in place of one built from its properties. The store destroys it on shutdown.
     * @param jedisPool the pool, of connections to a single node or through sentinels
     * @return this store
     * @deprecated jedis deprecates its pools: give the store a {@link RedisClient} or a {@link RedisSentinelClient}
     * instead. This goes in 3.0.
     */
    @Deprecated
    public RedisJobStore setJedisPool(Pool<Jedis> jedisPool) {
        this.jedisPool = jedisPool;
        return this;
    }


    /**
     * Gives the store a cluster to use, in place of one built from its properties. The store closes it on shutdown.
     * @param jedisCluster the cluster
     * @return this store
     * @deprecated jedis deprecates {@link JedisCluster}: give the store a {@link RedisClusterClient} instead. This goes
     * in 3.0.
     */
    @Deprecated
    public RedisJobStore setJedisCluster(JedisCluster jedisCluster) {
        this.client = jedisCluster;
        return this;
    }


    /**
     * Gives the store a client for a single node to use, in place of one built from its properties. The client lends
     * a connection for each command the store sends. The store closes it on shutdown.
     * @param redisClient the client
     * @return this store
     */
    public RedisJobStore setRedisClient(RedisClient redisClient) {
        this.client = redisClient;
        return this;
    }


    /**
     * Gives the store a client for a master found through sentinels to use, in place of one built from its
     * properties. The client lends a connection for each command the store sends. The store closes it on shutdown.
     * @param redisSentinelClient the client
     * @return this store
     */
    public RedisJobStore setRedisSentinelClient(RedisSentinelClient redisSentinelClient) {
        this.client = redisSentinelClient;
        return this;
    }


    /**
     * Gives the store a client for a cluster to use, in place of one built from its properties. The client lends a
     * connection for each command the store sends. The store closes it on shutdown.
     * @param redisClusterClient the client
     * @return this store
     */
    public RedisJobStore setRedisClusterClient(RedisClusterClient redisClusterClient) {
        this.client = redisClusterClient;
        return this;
    }


    /**
     * Sets how late a trigger may be to fire before it has misfired.
     *
     * @param misfireThreshold the threshold in milliseconds (60,000 unless set)
     */
    public void setMisfireThreshold(int misfireThreshold) {
        this.misfireThreshold = misfireThreshold;
    }


    /**
     * Sets how long a scheduler sharing the store may go without checking in before it's taken as stopped: the
     * triggers it held are released, and the jobs it was running that request recovery are run again. A restarted
     * scheduler's triggers and jobs from before the restart are recovered when this interval has passed since it last
     * checked in. A scheduler checks in each time it acquires triggers, and
     * from when it starts until it shuts down, every quarter of this interval, from a thread of the store's own, so
     * that it isn't taken as stopped while all its threads are busy.
     *
     * @param interval the interval in milliseconds (240,000 unless set)
     */
    public void setClusterCheckinInterval(long interval) {
        this.clusterCheckinInterval = interval;
    }

    /**
     * Called by the QuartzScheduler before the <code>JobStore</code> is
     * used, in order to give the it a chance to initialize.
     *
     * @param loadHelper class loader helper
     * @param signaler schedule signaler object
     */
    @Override
    public void initialize(ClassLoadHelper loadHelper, SchedulerSignaler signaler) throws SchedulerConfigException {
        final RedisJobStoreSchema redisSchema = new RedisJobStoreSchema(keyPrefix, keyDelimiter);

        // Jackson deprecates setSerializationInclusion() in favour of setDefaultPropertyInclusion(); the store has
        // always used it, and moving off it isn't part of moving to jedis's new clients
        @SuppressWarnings("deprecation")
        ObjectMapper mapper = new ObjectMapper()
                .addMixIn(CronTrigger.class, CronTriggerMixin.class)
                .addMixIn(SimpleTrigger.class, TriggerMixin.class)
                .addMixIn(JobDetail.class, JobDetailMixin.class)
                .addMixIn(BaseCalendar.class, BaseCalendarMixin.class)
                .addMixIn(CronCalendar.class, CronCalendarMixin.class)
                .addMixIn(DailyCalendar.class, DailyCalendarMixin.class)
                .addMixIn(HolidayCalendar.class, HolidayCalendarMixin.class)
                .registerModule(new AnnualCalendarModule())
                .setSerializationInclusion(JsonInclude.Include.NON_NULL);

        if (loadHelper != null && loadHelper.getClassLoader() != null) {
          mapper.setTypeFactory(mapper.getTypeFactory().withClassLoader(loadHelper.getClassLoader()));
        }

        // A client or pool given through its setter is used as it is; otherwise one is built from the properties
        if (client != null || jedisPool != null) {
            if (logger.isDebugEnabled()) {
                logger.debug("Using the " + (client != null ? client.getClass().getSimpleName() : "pool")
                        + " given to the store");
            }
        } else if (redisCluster) {
            ConnectionPoolConfig poolConfig = new ConnectionPoolConfig();
            poolConfig.setMaxTotal(maxTotal);
            // As 2.0's JedisCluster was: a command is tried up to conRetries times, for as long as that many replies
            // could take
            client = RedisClusterClient.builder()
                    .nodes(buildNodesSetFromHost())
                    .clientConfig(DefaultJedisClientConfig.builder().connectionTimeoutMillis(conTimeout)
                            .socketTimeoutMillis(soTimeout).password(password).build())
                    .maxAttempts(conRetries)
                    .maxTotalRetriesDuration(Duration.ofMillis((long) soTimeout * conRetries))
                    .poolConfig(poolConfig)
                    .build();
        } else {
            // A connection is lent for each operation, and tested as it's lent, as 2.0's pools lent theirs, so one that
            // Redis has dropped isn't used. jedis's clients lend one for each command, and testing each would double
            // the round trips. The store sends its commands through a Jedis, which reads replies as RESP2, so the
            // connection keeps the protocol the server starts with rather than negotiate RESP3.
            ConnectionPoolConfig poolConfig = new ConnectionPoolConfig();
            poolConfig.setTestOnBorrow(true);
            poolConfig.setMaxTotal(maxTotal);
            DefaultJedisClientConfig.Builder clientConfig = DefaultJedisClientConfig.builder().serverDefaultProtocol()
                    .connectionTimeoutMillis(conTimeout).socketTimeoutMillis(soTimeout).password(password)
                    .database(database);
            if (redisSentinel) {
                if (logger.isDebugEnabled()) {
                    logger.debug("Connecting to master " + masterGroupName + " through sentinels " + host);
                }
                connectionProvider = new SentineledConnectionProvider(masterGroupName, clientConfig.build(), poolConfig,
                        buildNodesSetFromHost(), DefaultJedisClientConfig.builder().serverDefaultProtocol().build());
            } else {
                if (logger.isDebugEnabled()) {
                    logger.debug("Connecting to host " + host + " and port " + port);
                }
                // jedis deprecates ssl() in favour of sslOptions(), whose defaults build their own SSL context rather
                // than use the JVM's default socket factory, as ssl() and 2.0's pool did
                @SuppressWarnings("deprecation")
                final JedisClientConfig singleNodeConfig = clientConfig.ssl(ssl).build();
                connectionProvider = new PooledConnectionProvider(new HostAndPort(host, port), singleNodeConfig,
                        poolConfig);
            }
        }
        storage = new RedisStorage(redisSchema, mapper, signaler, instanceId, lockTimeout);
        storage.setMisfireThreshold(misfireThreshold)
                .setClusterCheckInterval(clusterCheckinInterval);
    }

    /**
     * Called by the QuartzScheduler to inform the <code>JobStore</code> that
     * the scheduler has started.
     *
     * <p>The store then checks the scheduler in every quarter of the cluster check-in interval, from a thread of its
     * own, until it shuts down, as Quartz's JDBC store does, so that the other schedulers sharing it don't take it as
     * stopped while all its threads are busy, and its scheduler thread doesn't acquire triggers.</p>
     */
    @Override
    public synchronized void schedulerStarted() throws SchedulerException {
        if (checkIns != null || shutDown) {
            return;
        }
        checkIns = Executors.newSingleThreadScheduledExecutor(task -> {
            final Thread thread = new Thread(task, "RedisJobStore-CheckIn-" + instanceId);
            thread.setDaemon(true);
            return thread;
        });
        checkIns.scheduleWithFixedDelay(this::checkIn, 0, Math.max(1, clusterCheckinInterval / 4),
                TimeUnit.MILLISECONDS);
    }

    // A check-in that fails is made again at the next, and so mustn't throw, which would end them
    private void checkIn() {
        try {
            doWithLock(new LockCallbackWithoutResult() {
                @Override
                public Void doWithLock(JedisCommands jedis) {
                    storage.checkIn(jedis);
                    return null;
                }
            }, "Could not check in.");
        } catch (Exception e) {
            if (!shutDown) {
                logger.warn("Could not check the scheduler in.", e);
            }
        }
    }

    /**
     * Called by the QuartzScheduler to inform the <code>JobStore</code> that
     * the scheduler has been paused.
     */
    @Override
    public void schedulerPaused() {
        // nothing to do: the scheduler goes on checking in, for the jobs it's still running
    }

    /**
     * Called by the QuartzScheduler to inform the <code>JobStore</code> that
     * the scheduler has resumed after being paused.
     */
    @Override
    public void schedulerResumed() {
        // nothing to do
    }

    /**
     * Called by the QuartzScheduler to inform the <code>JobStore</code> that
     * it should free up all of it's resources because the scheduler is
     * shutting down.
     *
     * <p>The store then refuses every operation, and lets those in flight finish first, for up to the lock timeout, so
     * that each has written all it will, and released the store's lock in Redis, before the connections close.
     * Quartz's {@code shutdown(false)} doesn't wait for its scheduler thread, and a JedisCluster reconnects after it
     * has been closed, so a store that went on working would let a scheduler that has shut down write, and look alive
     * to the others.</p>
     *
     * <p>Once they have, the store releases the triggers its scheduler acquired and didn't fire, so that another
     * scheduler can fire them at once, rather than once this one's check-in lapses: Quartz's scheduler thread, halted
     * while it waits to fire them, can stop without firing or releasing them. A non-concurrent job's triggers stay
     * blocked, as the job may still be running, until the check-in lapses. A second call does nothing.</p>
     */
    @Override
    public void shutdown() {
        synchronized (this) {
            if (shutDown) {
                return;
            }
            shutDown = true;
            if (checkIns != null) {
                // a check-in in flight is waited for below, as the other operations are
                checkIns.shutdown();
            }
        }
        boolean quiet = false;
        // A thread in an operation itself, such as a listener told of a misfire, can't wait for the others to finish
        if (operations.getReadHoldCount() == 0) {
            try {
                quiet = operations.writeLock().tryLock(lockTimeout, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (!quiet) {
            logger.warn("Shutting down with job store operations still in flight.");
        }
        try {
            // with an operation in flight, this store may hold its lock in Redis, which isn't re-entrant
            if (quiet && !acquired.isEmpty()) {
                releaseAcquiredTriggers();
            }
            if (client != null) {
                client.close();
            }
            if(jedisPool != null){
                jedisPool.destroy();
            }
            if (connectionProvider != null) {
                closeConnectionProvider();
            }
        } finally {
            if (quiet) {
                operations.writeLock().unlock();
            }
        }
    }

    // ConnectionProvider's close() is AutoCloseable's, which may throw a checked exception, though jedis's throw none
    private void closeConnectionProvider() {
        try {
            connectionProvider.close();
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            logger.warn("Could not close the store's connections.", e);
        }
    }

    // Called by shutdown() once the store refuses its operations, so it takes the lock itself. A failure is only
    // logged: the triggers are then released once the scheduler's check-in lapses.
    private void releaseAcquiredTriggers() {
        final long deadline = System.currentTimeMillis() + lockTimeout;
        try {
            final JedisCommands jedis = getResource();
            try {
                if (!storage.waitForLock(jedis, () -> System.currentTimeMillis() > deadline)) {
                    logger.warn("Could not release the triggers the scheduler acquired: the store's lock wasn't free.");
                    return;
                }
                try {
                    storage.releaseAcquiredTriggers(acquired, jedis);
                } finally {
                    storage.unlock(jedis);
                }
            } finally {
                if (jedis instanceof Jedis) {
                    ((Jedis) jedis).close();
                }
            }
        } catch (Exception e) {
            logger.warn("Could not release the triggers the scheduler acquired.", e);
        }
    }

    @Override
    public boolean supportsPersistence() {
        return true;
    }

    /**
     * How long (in milliseconds) the <code>JobStore</code> implementation
     * estimates that it will take to release a trigger and acquire a new one.
     */
    @Override
    public long getEstimatedTimeToReleaseAndAcquireTrigger() {
        return 100;
    }

    /**
     * Whether or not the <code>JobStore</code> implementation is clustered.
     */
    @Override
    public boolean isClustered() {
        return true;
    }

    /**
     * Store the given <code>{@link org.quartz.JobDetail}</code> and <code>{@link org.quartz.Trigger}</code>.
     *
     * @param newJob     The <code>JobDetail</code> to be stored.
     * @param newTrigger The <code>Trigger</code> to be stored.
     * @throws org.quartz.ObjectAlreadyExistsException if a <code>Job</code> with the same name/group already
     *                                                 exists.
     */
    @Override
    public void storeJobAndTrigger(final JobDetail newJob, final OperableTrigger newTrigger) throws ObjectAlreadyExistsException, JobPersistenceException {
        try {
            doWithLock(new LockCallbackWithoutResult() {
                @Override
                public Void doWithLock(JedisCommands jedis) throws JobPersistenceException {
                    storage.storeJob(newJob, false, jedis);
                    storage.storeTrigger(newTrigger, false, jedis);
                    return null;
                }
            });
        } catch (ObjectAlreadyExistsException e) {
            logger.info("Job and / or trigger already exist in storage.", e);
            throw e;
        } catch (Exception e) {
            logger.error("Could not store job.", e);
            throw new JobPersistenceException(e.getMessage(), e);
        }
    }

    /**
     * Store the given <code>{@link org.quartz.JobDetail}</code>.
     *
     * @param newJob          The <code>JobDetail</code> to be stored.
     * @param replaceExisting If <code>true</code>, any <code>Job</code> existing in the
     *                        <code>JobStore</code> with the same name &amp; group should be
     *                        over-written.
     * @throws org.quartz.ObjectAlreadyExistsException if a <code>Job</code> with the same name/group already
     *                                                 exists, and replaceExisting is set to false.
     */
    @Override
    public void storeJob(final JobDetail newJob, final boolean replaceExisting) throws ObjectAlreadyExistsException, JobPersistenceException {
        try {
            doWithLock(new LockCallbackWithoutResult() {
                @Override
                public Void doWithLock(JedisCommands jedis) throws JobPersistenceException {
                    storage.storeJob(newJob, replaceExisting, jedis);
                    return null;
                }
            });
        } catch (ObjectAlreadyExistsException e) {
            logger.info("Job hash already exists");
            throw e;
        } catch (Exception e) {
            logger.error("Could not store job.", e);
            throw new JobPersistenceException(e.getMessage(), e);
        }
    }

    @Override
    public void storeJobsAndTriggers(final Map<JobDetail, Set<? extends Trigger>> triggersAndJobs, final boolean replace) throws ObjectAlreadyExistsException, JobPersistenceException {
        doWithLock(new LockCallbackWithoutResult() {
            @Override
            public Void doWithLock(JedisCommands jedis) throws JobPersistenceException {
                for (Map.Entry<JobDetail, Set<? extends Trigger>> entry : triggersAndJobs.entrySet()) {
                    storage.storeJob(entry.getKey(), replace, jedis);
                    for (Trigger trigger : entry.getValue()) {
                        storage.storeTrigger((OperableTrigger) trigger, replace, jedis);
                    }
                }
                return null;
            }
        }, "Could not store jobs and triggers.");
    }

    /**
     * Remove (delete) the <code>{@link org.quartz.Job}</code> with the given
     * key, and any <code>{@link org.quartz.Trigger}</code> s that reference
     * it.
     * <p>
     * If removal of the <code>Job</code> results in an empty group, the
     * group should be removed from the <code>JobStore</code>'s list of
     * known group names.
     * </p>
     *
     * @param jobKey the key of the job to be removed
     * @return <code>true</code> if a <code>Job</code> with the given name &amp;
     * group was found and removed from the store.
     */
    @Override
    public boolean removeJob(final JobKey jobKey) throws JobPersistenceException {
        return doWithLock(new LockCallback<Boolean>() {
            @Override
            public Boolean doWithLock(JedisCommands jedis) throws JobPersistenceException {
                return storage.removeJob(jobKey, jedis);
            }
        }, "Could not remove job.");
    }

    @Override
    public boolean removeJobs(final List<JobKey> jobKeys) throws JobPersistenceException {
        return doWithLock(new LockCallback<Boolean>() {
            @Override
            public Boolean doWithLock(JedisCommands jedis) throws JobPersistenceException {
                boolean removed = jobKeys.size() > 0;
                for (JobKey jobKey : jobKeys) {
                    removed = storage.removeJob(jobKey, jedis) && removed;
                }
                return removed;
            }
        }, "Could not remove jobs.");
    }

    /**
     * Retrieve the <code>{@link org.quartz.JobDetail}</code> for the given
     * <code>{@link org.quartz.Job}</code>.
     *
     * @param jobKey the {@link org.quartz.JobKey} describing the desired job
     * @return The desired <code>Job</code>, or null if there is no match.
     */
    @Override
    public JobDetail retrieveJob(final JobKey jobKey) throws JobPersistenceException {
        return doWithLock(new LockCallback<JobDetail>() {
            @Override
            public JobDetail doWithLock(JedisCommands jedis) throws JobPersistenceException {
                return storage.retrieveJob(jobKey, jedis);
            }
        }, "Could not retrieve job.");
    }

    /**
     * Retrieve the jobs in the groups that the given matcher matches, in no particular order.
     *
     * @param matcher the matcher with which to compare job groups
     * @return the matching jobs, or an empty list if there are none
     * @throws JobPersistenceException if a job can't be read
     */
    @Override
    public List<JobDetail> getJobDetails(final GroupMatcher<JobKey> matcher) throws JobPersistenceException {
        return doWithLock(new LockCallback<List<JobDetail>>() {
            @Override
            public List<JobDetail> doWithLock(JedisCommands jedis) throws JobPersistenceException {
                final Set<JobKey> jobKeys = storage.getJobKeys(matcher, jedis);
                List<JobDetail> jobs = new ArrayList<>(jobKeys.size());
                for (JobKey jobKey : jobKeys) {
                    final JobDetail job = storage.retrieveJob(jobKey, jedis);
                    if (job != null) {
                        jobs.add(job);
                    }
                }
                return jobs;
            }
        }, "Could not retrieve jobs.");
    }

    /**
     * Store the given <code>{@link org.quartz.Trigger}</code>.
     *
     * @param newTrigger      The <code>Trigger</code> to be stored.
     * @param replaceExisting If <code>true</code>, any <code>Trigger</code> existing in
     *                        the <code>JobStore</code> with the same name &amp; group should
     *                        be over-written.
     * @throws org.quartz.ObjectAlreadyExistsException if a <code>Trigger</code> with the same name/group already
     *                                                 exists, and replaceExisting is set to false.
     * @see #pauseTriggers(org.quartz.impl.matchers.GroupMatcher)
     */
    @Override
    public void storeTrigger(final OperableTrigger newTrigger, final boolean replaceExisting) throws ObjectAlreadyExistsException, JobPersistenceException {
        doWithLock(new LockCallbackWithoutResult() {
            @Override
            public Void doWithLock(JedisCommands jedis) throws JobPersistenceException {
                storage.storeTrigger(newTrigger, replaceExisting, jedis);
                return null;
            }
        }, "Could not store trigger.");
    }

    /**
     * Remove (delete) the <code>{@link org.quartz.Trigger}</code> with the
     * given key.
     * <p>
     * If removal of the <code>Trigger</code> results in an empty group, the
     * group should be removed from the <code>JobStore</code>'s list of
     * known group names.
     * </p>
     * <p>
     * If removal of the <code>Trigger</code> results in an 'orphaned' <code>Job</code>
     * that is not 'durable', then the <code>Job</code> should be deleted
     * also.
     * </p>
     *
     * @param triggerKey the key of the trigger to be removed
     * @return <code>true</code> if a <code>Trigger</code> with the given
     * name &amp; group was found and removed from the store.
     */
    @Override
    public boolean removeTrigger(final TriggerKey triggerKey) throws JobPersistenceException {
        return doWithLock(new LockCallback<Boolean>() {
            @Override
            public Boolean doWithLock(JedisCommands jedis) throws JobPersistenceException {
                return storage.removeTrigger(triggerKey, jedis);
            }
        }, "Could not remove trigger.");
    }

    @Override
    public boolean removeTriggers(final List<TriggerKey> triggerKeys) throws JobPersistenceException {
        return doWithLock(new LockCallback<Boolean>() {
            @Override
            public Boolean doWithLock(JedisCommands jedis) throws JobPersistenceException {
                boolean removed = triggerKeys.size() > 0;
                for (TriggerKey triggerKey : triggerKeys) {
                    removed = storage.removeTrigger(triggerKey, jedis) && removed;
                }
                return removed;
            }
        }, "Could not remove trigger.");
    }

    /**
     * Remove (delete) the <code>{@link org.quartz.Trigger}</code> with the
     * given key, and store the new given one - which must be associated
     * with the same job.
     *
     * @param triggerKey the key of the trigger to be replaced
     * @param newTrigger The new <code>Trigger</code> to be stored.
     * @return <code>true</code> if a <code>Trigger</code> with the given
     * name &amp; group was found and removed from the store.
     */
    @Override
    public boolean replaceTrigger(final TriggerKey triggerKey, final OperableTrigger newTrigger) throws JobPersistenceException {
        return doWithLock(new LockCallback<Boolean>() {
            @Override
            public Boolean doWithLock(JedisCommands jedis) throws JobPersistenceException {
                return storage.replaceTrigger(triggerKey, newTrigger, jedis);
            }
        }, "Could not remove trigger.");
    }

    /**
     * Retrieve the given <code>{@link org.quartz.Trigger}</code>.
     *
     * @param triggerKey the key of the desired trigger
     * @return The desired <code>Trigger</code>, or null if there is no
     * match.
     */
    @Override
    public OperableTrigger retrieveTrigger(final TriggerKey triggerKey) throws JobPersistenceException {
        return doWithLock(new LockCallback<OperableTrigger>() {
            @Override
            public OperableTrigger doWithLock(JedisCommands jedis) throws JobPersistenceException {
                return storage.retrieveTrigger(triggerKey, jedis);
            }
        }, "Could not retrieve trigger.");
    }

    /**
     * Determine whether a {@link org.quartz.Job} with the given identifier already
     * exists within the scheduler.
     *
     * @param jobKey the identifier to check for
     * @return true if a Job exists with the given identifier
     * @throws org.quartz.JobPersistenceException if the store has shut down, or Redis fails
     */
    @Override
    public boolean checkExists(final JobKey jobKey) throws JobPersistenceException {
        return doWithLock(new LockCallback<Boolean>() {
            @Override
            public Boolean doWithLock(JedisCommands jedis) throws JobPersistenceException {
                return storage.checkExists(jobKey, jedis);
            }
        }, "Could not check if job exists: " + jobKey);
    }

    /**
     * Determine whether a {@link org.quartz.Trigger} with the given identifier already
     * exists within the scheduler.
     *
     * @param triggerKey the identifier to check for
     * @return true if a Trigger exists with the given identifier
     * @throws org.quartz.JobPersistenceException if the store has shut down, or Redis fails
     */
    @Override
    public boolean checkExists(final TriggerKey triggerKey) throws JobPersistenceException {
        return doWithLock(new LockCallback<Boolean>() {
            @Override
            public Boolean doWithLock(JedisCommands jedis) throws JobPersistenceException {
                return storage.checkExists(triggerKey, jedis);
            }
        }, "Could not check if trigger exists: " + triggerKey);
    }

    /**
     * Clear (delete!) all scheduling data - all {@link org.quartz.Job}s, {@link org.quartz.Trigger}s
     * {@link org.quartz.Calendar}s.
     *
     * @throws org.quartz.JobPersistenceException if the store has shut down, or the data couldn't all be removed
     */
    @Override
    public void clearAllSchedulingData() throws JobPersistenceException {
        doWithLock(new LockCallbackWithoutResult() {
            @Override
            public Void doWithLock(JedisCommands jedis) throws JobPersistenceException {
                storage.clearAllSchedulingData(jedis);
                return null;
            }
        }, "Could not clear scheduling data.");
    }

    /**
     * Store the given <code>{@link org.quartz.Calendar}</code>.
     *
     * @param name The name of the calendar
     * @param calendar        The <code>Calendar</code> to be stored.
     * @param replaceExisting If <code>true</code>, any <code>Calendar</code> existing
     *                        in the <code>JobStore</code> with the same name &amp; group
     *                        should be over-written.
     * @param updateTriggers  If <code>true</code>, any <code>Trigger</code>s existing
     *                        in the <code>JobStore</code> that reference an existing
     *                        Calendar with the same name with have their next fire time
     *                        re-computed with the new <code>Calendar</code>.
     * @throws org.quartz.ObjectAlreadyExistsException if a <code>Calendar</code> with the same name already
     *                                                 exists, and replaceExisting is set to false.
     * @throws JobPersistenceException if the calendar can't be stored, as when it couldn't be read back once stored
     */
    @Override
    public void storeCalendar(final String name, final Calendar calendar, final boolean replaceExisting, final boolean updateTriggers) throws ObjectAlreadyExistsException, JobPersistenceException {
        doWithLock(new LockCallbackWithoutResult() {
            @Override
            public Void doWithLock(JedisCommands jedis) throws JobPersistenceException {
                storage.storeCalendar(name, calendar, replaceExisting, updateTriggers, jedis);
                return null;
            }
        }, "Could not store calendar.");
    }

    /**
     * Remove (delete) the <code>{@link org.quartz.Calendar}</code> with the
     * given name.
     * <p>
     * If removal of the <code>Calendar</code> would result in
     * <code>Trigger</code>s pointing to non-existent calendars, then a
     * <code>JobPersistenceException</code> will be thrown.</p>
     * *
     *
     * @param calName The name of the <code>Calendar</code> to be removed.
     * @return <code>true</code> if a <code>Calendar</code> with the given name
     * was found and removed from the store.
     */
    @Override
    public boolean removeCalendar(final String calName) throws JobPersistenceException {
        return doWithLock(new LockCallback<Boolean>() {
            @Override
            public Boolean doWithLock(JedisCommands jedis) throws JobPersistenceException {
                return storage.removeCalendar(calName, jedis);
            }
        }, "Could not remove calendar.");
    }

    /**
     * Retrieve the given <code>{@link org.quartz.Trigger}</code>.
     *
     * @param calName The name of the <code>Calendar</code> to be retrieved.
     * @return The desired <code>Calendar</code>, or null if there is no
     * match.
     */
    @Override
    public Calendar retrieveCalendar(final String calName) throws JobPersistenceException {
        return doWithLock(new LockCallback<Calendar>() {
            @Override
            public Calendar doWithLock(JedisCommands jedis) throws JobPersistenceException {
                return storage.retrieveCalendar(calName, jedis);
            }
        }, "Could not retrieve calendar.");
    }

    /**
     * Get the number of <code>{@link org.quartz.Job}</code> s that are
     * stored in the <code>JobsStore</code>.
     */
    @Override
    public int getNumberOfJobs() throws JobPersistenceException {
        return  doWithLock(new LockCallback<Integer>() {
            @Override
            public Integer doWithLock(JedisCommands jedis) throws JobPersistenceException {
                return storage.getNumberOfJobs(jedis);
            }
        }, "Could not get number of jobs.");
    }

    /**
     * Get the number of <code>{@link org.quartz.Trigger}</code> s that are
     * stored in the <code>JobsStore</code>.
     */
    @Override
    public int getNumberOfTriggers() throws JobPersistenceException {
        return doWithLock(new LockCallback<Integer>() {
            @Override
            public Integer doWithLock(JedisCommands jedis) throws JobPersistenceException {
                return storage.getNumberOfTriggers(jedis);
            }
        }, "Could not get number of jobs.");
    }

    /**
     * Get the number of <code>{@link org.quartz.Calendar}</code> s that are
     * stored in the <code>JobsStore</code>.
     */
    @Override
    public int getNumberOfCalendars() throws JobPersistenceException {
        return doWithLock(new LockCallback<Integer>() {
            @Override
            public Integer doWithLock(JedisCommands jedis) throws JobPersistenceException {
                return storage.getNumberOfCalendars(jedis);
            }
        }, "Could not get number of jobs.");
    }

    /**
     * Get the keys of all of the <code>{@link org.quartz.Job}</code> s that
     * have the given group name.
     * <p>
     * If there are no jobs in the given group name, the result should be
     * an empty collection (not <code>null</code>).
     * </p>
     *
     * @param matcher the matcher for job key comparison
     */
    @Override
    public Set<JobKey> getJobKeys(final GroupMatcher<JobKey> matcher) throws JobPersistenceException {
        return doWithLock(new LockCallback<Set<JobKey>>() {
            @Override
            public Set<JobKey> doWithLock(JedisCommands jedis) throws JobPersistenceException {
                return storage.getJobKeys(matcher, jedis);
            }
        }, "Could not retrieve JobKeys.");
    }

    /**
     * Get the names of all of the <code>{@link org.quartz.Trigger}</code> s
     * that have the given group name.
     * <p>
     * If there are no triggers in the given group name, the result should be a
     * zero-length array (not <code>null</code>).
     * </p>
     *
     * @param matcher the matcher with which to compare trigger groups
     */
    @Override
    public Set<TriggerKey> getTriggerKeys(final GroupMatcher<TriggerKey> matcher) throws JobPersistenceException {
        return doWithLock(new LockCallback<Set<TriggerKey>>() {
            @Override
            public Set<TriggerKey> doWithLock(JedisCommands jedis) throws JobPersistenceException {
                return storage.getTriggerKeys(matcher, jedis);
            }
        }, "Could not retrieve TriggerKeys.");
    }

    /**
     * Get the names of all of the <code>{@link org.quartz.Job}</code>
     * groups.
     * <p>
     * If there are no known group names, the result should be a zero-length
     * array (not <code>null</code>).
     * </p>
     */
    @Override
    public List<String> getJobGroupNames() throws JobPersistenceException {
        return doWithLock(new LockCallback<List<String>>() {
            @Override
            public List<String> doWithLock(JedisCommands jedis) throws JobPersistenceException {
                return storage.getJobGroupNames(jedis);
            }
        }, "Could not retrieve job group names.");
    }

    /**
     * Get the names of all of the <code>{@link org.quartz.Trigger}</code>
     * groups.
     * <p>
     * If there are no known group names, the result should be a zero-length
     * array (not <code>null</code>).
     * </p>
     */
    @Override
    public List<String> getTriggerGroupNames() throws JobPersistenceException {
        return doWithLock(new LockCallback<List<String>>() {
            @Override
            public List<String> doWithLock(JedisCommands jedis) throws JobPersistenceException {
                return storage.getTriggerGroupNames(jedis);
            }
        }, "Could not retrieve trigger group names.");
    }

    /**
     * Get the names of all of the <code>{@link org.quartz.Calendar}</code> s
     * in the <code>JobStore</code>.
     * <p>
     * If there are no Calendars in the given group name, the result should be
     * a zero-length array (not <code>null</code>).
     * </p>
     */
    @Override
    public List<String> getCalendarNames() throws JobPersistenceException {
        return doWithLock(new LockCallback<List<String>>() {
            @Override
            public List<String> doWithLock(JedisCommands jedis) throws JobPersistenceException {
                return storage.getCalendarNames(jedis);
            }
        }, "Could not retrieve calendar names.");
    }

    /**
     * Get all of the Triggers that are associated to the given Job.
     * <p>
     * If there are no matches, a zero-length array should be returned.
     * </p>
     *
     * @param jobKey the key of the job for which to retrieve triggers
     */
    @Override
    public List<OperableTrigger> getTriggersForJob(final JobKey jobKey) throws JobPersistenceException {
        return doWithLock(new LockCallback<List<OperableTrigger>>() {
            @Override
            public List<OperableTrigger> doWithLock(JedisCommands jedis) throws JobPersistenceException {
                return storage.getTriggersForJob(jobKey, jedis);
            }
        }, "Could not retrieve triggers for job.");
    }

    /**
     * Get the triggers of the jobs in the groups that the job matcher matches, which are in groups that the trigger
     * matcher matches. Quartz's {@code getTriggersByJobGroup()} and {@code getTriggersByTriggerGroup()} call this with
     * one of the two matchers matching any group.
     *
     * @param jobMatcher the matcher with which to compare job groups
     * @param triggerMatcher the matcher with which to compare trigger groups
     * @return the matching triggers, or an empty list if there are none
     * @throws JobPersistenceException if a trigger can't be read
     */
    @Override
    public List<OperableTrigger> getTriggersByJobAndTriggerGroup(final GroupMatcher<JobKey> jobMatcher, final GroupMatcher<TriggerKey> triggerMatcher) throws JobPersistenceException {
        return doWithLock(new LockCallback<List<OperableTrigger>>() {
            @Override
            public List<OperableTrigger> doWithLock(JedisCommands jedis) throws JobPersistenceException {
                final Set<JobKey> jobKeys = storage.getJobKeys(jobMatcher, jedis);
                List<OperableTrigger> triggers = new ArrayList<>();
                for (JobKey jobKey : jobKeys) {
                    final List<OperableTrigger> jobTriggers = storage.getTriggersForJob(jobKey, jedis);
                    for (OperableTrigger trigger : jobTriggers) {
                        if (triggerMatcher.isMatch(trigger.getKey())) {
                            triggers.add(trigger);
                        }
                    }
                }
                return triggers;
            }
        }, "Could not retrieve triggers.");
    }

    /**
     * Get the current state of the identified <code>{@link org.quartz.Trigger}</code>.
     *
     * @param triggerKey the key of the trigger for which to retrieve state
     * @see org.quartz.Trigger.TriggerState
     */
    @Override
    public Trigger.TriggerState getTriggerState(final TriggerKey triggerKey) throws JobPersistenceException {
        return doWithLock(new LockCallback<Trigger.TriggerState>() {
            @Override
            public Trigger.TriggerState doWithLock(JedisCommands jedis) throws JobPersistenceException {
                return storage.getTriggerState(triggerKey, jedis);
            }
        }, "Could not retrieve trigger state.");
    }

    /**
     * Pause the <code>{@link org.quartz.Trigger}</code> with the given key.
     *
     * @param triggerKey the key for the trigger to be paused
     * @see #resumeTrigger(org.quartz.TriggerKey)
     */
    @Override
    public void pauseTrigger(final TriggerKey triggerKey) throws JobPersistenceException {
        doWithLock(new LockCallbackWithoutResult() {
            @Override
            public Void doWithLock(JedisCommands jedis) throws JobPersistenceException {
                storage.pauseTrigger(triggerKey, jedis);
                return null;
            }
        }, "Could not pause trigger.");
    }

    /**
     * Pause all of the <code>{@link org.quartz.Trigger}s</code> in the
     * given group.
     * <p>
     * The JobStore should "remember" that the group is paused, and impose the
     * pause on any new triggers that are added to the group while the group is
     * paused.
     * </p>
     *
     * @param matcher a trigger group matcher
     */
    @Override
    public Collection<String> pauseTriggers(final GroupMatcher<TriggerKey> matcher) throws JobPersistenceException {
        return doWithLock(new LockCallback<Collection<String>>() {
            @Override
            public Collection<String> doWithLock(JedisCommands jedis) throws JobPersistenceException {
                return storage.pauseTriggers(matcher, jedis);
            }
        }, "Could not pause triggers.");
    }

    /**
     * Pause the <code>{@link org.quartz.Job}</code> with the given name - by
     * pausing all of its current <code>Trigger</code>s.
     *
     * @param jobKey the key of the job to be paused
     * @see #resumeJob(org.quartz.JobKey)
     */
    @Override
    public void pauseJob(final JobKey jobKey) throws JobPersistenceException {
        doWithLock(new LockCallbackWithoutResult() {
            @Override
            public Void doWithLock(JedisCommands jedis) throws JobPersistenceException {
                storage.pauseJob(jobKey, jedis);
                return null;
            }
        }, "Could not pause job.");
    }

    /**
     * Pause all of the <code>{@link org.quartz.Job}s</code> in the given
     * group - by pausing all of their <code>Trigger</code>s.
     * <p>
     * The JobStore should "remember" that the group is paused, and impose the
     * pause on any new jobs that are added to the group while the group is
     * paused.
     * </p>
     *
     * @param groupMatcher the mather which will determine which job group should be paused
     * @see #resumeJobs(org.quartz.impl.matchers.GroupMatcher)
     */
    @Override
    public Collection<String> pauseJobs(final GroupMatcher<JobKey> groupMatcher) throws JobPersistenceException {
        return doWithLock(new LockCallback<Collection<String>>() {
            @Override
            public Collection<String> doWithLock(JedisCommands jedis) throws JobPersistenceException {
                return storage.pauseJobs(groupMatcher, jedis);
            }
        }, "Could not pause jobs.");
    }

    /**
     * Resume (un-pause) the <code>{@link org.quartz.Trigger}</code> with the
     * given key.
     * <p>
     * If the <code>Trigger</code> missed one or more fire-times, then the
     * <code>Trigger</code>'s misfire instruction will be applied.
     * </p>
     *
     * @param triggerKey the key of the trigger to be resumed
     * @see #pauseTrigger(org.quartz.TriggerKey)
     */
    @Override
    public void resumeTrigger(final TriggerKey triggerKey) throws JobPersistenceException {
        doWithLock(new LockCallbackWithoutResult() {
            @Override
            public Void doWithLock(JedisCommands jedis) throws JobPersistenceException {
                storage.resumeTrigger(triggerKey, jedis);
                return null;
            }
        }, "Could not resume trigger.");
    }

    /**
     * Resume (un-pause) all of the <code>{@link org.quartz.Trigger}s</code>
     * in the given group.
     * <p>
     * If any <code>Trigger</code> missed one or more fire-times, then the
     * <code>Trigger</code>'s misfire instruction will be applied.
     * </p>
     *
     * @param matcher a trigger group matcher
     * @see #pauseTriggers(org.quartz.impl.matchers.GroupMatcher)
     */
    @Override
    public Collection<String> resumeTriggers(final GroupMatcher<TriggerKey> matcher) throws JobPersistenceException {
        return doWithLock(new LockCallback<Collection<String>>() {
            @Override
            public Collection<String> doWithLock(JedisCommands jedis) throws JobPersistenceException {
                return storage.resumeTriggers(matcher, jedis);
            }
        }, "Could not resume trigger group(s).");
    }

    @Override
    public Set<String> getPausedTriggerGroups() throws JobPersistenceException {
        return doWithLock(new LockCallback<Set<String>>() {
            @Override
            public Set<String> doWithLock(JedisCommands jedis) throws JobPersistenceException {
                return storage.getPausedTriggerGroups(jedis);
            }
        }, "Could not retrieve paused trigger groups.");
    }

    /**
     * Resume (un-pause) the <code>{@link org.quartz.Job}</code> with the
     * given key.
     * <p>
     * If any of the <code>Job</code>'s<code>Trigger</code> s missed one
     * or more fire-times, then the <code>Trigger</code>'s misfire
     * instruction will be applied.
     * </p>
     *
     * @param jobKey the key of the job to be resumed
     * @see #pauseJob(org.quartz.JobKey)
     */
    @Override
    public void resumeJob(final JobKey jobKey) throws JobPersistenceException {
        doWithLock(new LockCallbackWithoutResult() {
            @Override
            public Void doWithLock(JedisCommands jedis) throws JobPersistenceException {
                storage.resumeJob(jobKey, jedis);
                return null;
            }
        }, "Could not resume job.");
    }

    /**
     * Resume (un-pause) all of the <code>{@link org.quartz.Job}s</code> in
     * the given group.
     * <p>
     * If any of the <code>Job</code> s had <code>Trigger</code> s that
     * missed one or more fire-times, then the <code>Trigger</code>'s
     * misfire instruction will be applied.
     * </p>
     *
     * @param matcher the matcher for job group name comparison
     * @see #pauseJobs(org.quartz.impl.matchers.GroupMatcher)
     */
    @Override
    public Collection<String> resumeJobs(final GroupMatcher<JobKey> matcher) throws JobPersistenceException {
        return doWithLock(new LockCallback<Collection<String>>() {
            @Override
            public Collection<String> doWithLock(JedisCommands jedis) throws JobPersistenceException {
                return storage.resumeJobs(matcher, jedis);
            }
        }, "Could not resume jobs.");
    }

    /**
     * Pause all triggers - equivalent of calling <code>pauseTriggerGroup(group)</code>
     * on every group.
     * <p>
     * When <code>resumeAll()</code> is called (to un-pause), trigger misfire
     * instructions WILL be applied.
     * </p>
     *
     * @see #resumeAll()
     * @see #pauseTriggers(org.quartz.impl.matchers.GroupMatcher)
     */
    @Override
    public void pauseAll() throws JobPersistenceException {
        doWithLock(new LockCallbackWithoutResult() {
            @Override
            public Void doWithLock(JedisCommands jedis) throws JobPersistenceException {
                storage.pauseAll(jedis);
                return null;
            }
        }, "Could not pause all triggers.");
    }

    /**
     * Resume (un-pause) all triggers - equivalent of calling <code>resumeTriggerGroup(group)</code>
     * on every group.
     * <p>
     * If any <code>Trigger</code> missed one or more fire-times, then the
     * <code>Trigger</code>'s misfire instruction will be applied.
     * </p>
     *
     * @see #pauseAll()
     */
    @Override
    public void resumeAll() throws JobPersistenceException {
        doWithLock(new LockCallbackWithoutResult() {
            @Override
            public Void doWithLock(JedisCommands jedis) throws JobPersistenceException {
                storage.resumeAll(jedis);
                return null;
            }
        }, "Could not resume all triggers.");
    }

    /**
     * Get a handle to the next trigger to be fired, and mark it as 'reserved'
     * by the calling scheduler.
     *
     * @param noLaterThan If > 0, the JobStore should only return a Trigger
     *                    that will fire no later than the time represented in this value as
     *                    milliseconds.
     * @param maxCount the maximum number of triggers to return
     * @param timeWindow  @see #releaseAcquiredTrigger(Trigger)
     */
    @Override
    public List<OperableTrigger> acquireNextTriggers(final long noLaterThan, final int maxCount, final long timeWindow) throws JobPersistenceException {
        return doWithLock(new LockCallback<List<OperableTrigger>>() {
            @Override
            public List<OperableTrigger> doWithLock(JedisCommands jedis) throws JobPersistenceException {
                final List<OperableTrigger> triggers =
                        storage.acquireNextTriggers(noLaterThan, maxCount, timeWindow, jedis);
                triggers.forEach(trigger -> acquired.add(trigger.getKey()));
                return triggers;
            }
        }, "Could not acquire next triggers.");
    }

    /**
     * Inform the <code>JobStore</code> that the scheduler no longer plans to
     * fire the given <code>Trigger</code>, that it had previously acquired
     * (reserved).
     *
     * @param trigger the trigger to be released
     */
    @Override
    public void releaseAcquiredTrigger(final OperableTrigger trigger) {
        try {
            doWithLock(new LockCallbackWithoutResult() {
                @Override
                public Void doWithLock(JedisCommands jedis) throws JobPersistenceException {
                    storage.releaseAcquiredTrigger(trigger, jedis);
                    acquired.remove(trigger.getKey());
                    return null;
                }
            }, "Could not release acquired trigger.");
        } catch (JobPersistenceException e) {
            logger.error("Could not release acquired trigger.", e);
        }
    }

    /**
     * Inform the <code>JobStore</code> that the scheduler is now firing the
     * given <code>Trigger</code> (executing its associated <code>Job</code>),
     * that it had previously acquired (reserved).
     *
     * @param triggers a list of triggers which are being fired by the scheduler
     * @return may return null if all the triggers or their calendars no longer exist, or
     * if the trigger was not successfully put into the 'executing'
     * state.  Preference is to return an empty list if none of the triggers
     * could be fired.
     */
    @Override
    public List<TriggerFiredResult> triggersFired(final List<OperableTrigger> triggers) throws JobPersistenceException {
        return doWithLock(new LockCallback<List<TriggerFiredResult>>() {
            @Override
            public List<TriggerFiredResult> doWithLock(JedisCommands jedis) throws JobPersistenceException {
                final List<TriggerFiredResult> results = storage.triggersFired(triggers, jedis);
                // a trigger that wasn't fired, such as one whose calendar is gone, may still be acquired
                for (TriggerFiredResult result : results) {
                    if (result.getTriggerFiredBundle() != null) {
                        acquired.remove(result.getTriggerFiredBundle().getTrigger().getKey());
                    }
                }
                return results;
            }
        }, "Could not set triggers as fired.");
    }

    /**
     * Inform the <code>JobStore</code> that the scheduler has completed the
     * firing of the given <code>Trigger</code> (and the execution of its
     * associated <code>Job</code> completed, threw an exception, or was vetoed),
     * and that the <code>{@link org.quartz.JobDataMap}</code>
     * in the given <code>JobDetail</code> should be updated if the <code>Job</code>
     * is stateful.
     *
     * @param trigger the completetd trigger
     * @param jobDetail the completed job
     * @param triggerInstCode the trigger completion code
     */
    @Override
    public void triggeredJobComplete(final OperableTrigger trigger, final JobDetail jobDetail, final Trigger.CompletedExecutionInstruction triggerInstCode) {
        try {
            doWithLock(new LockCallbackWithoutResult() {
                @Override
                public Void doWithLock(JedisCommands jedis) throws JobPersistenceException {
                    storage.triggeredJobComplete(trigger, jobDetail, triggerInstCode, jedis);
                    return null;
                }
            });
        } catch (JobPersistenceException e) {
            logger.error("Could not handle job completion.", e);
        }
    }


    /**
     * Reset a trigger that is in the error state, as Quartz does when asked to through
     * {@link Scheduler#resetTriggerFromErrorState(TriggerKey)}.
     *
     * @param triggerKey the key of the trigger to reset
     * @throws JobPersistenceException if the trigger's state can't be read or set
     */
    @Override
    public void resetTriggerFromErrorState(final TriggerKey triggerKey) throws JobPersistenceException {
        doWithLock(new LockCallbackWithoutResult() {
            @Override
            public Void doWithLock(JedisCommands jedis) throws JobPersistenceException {
                storage.resetTriggerFromErrorState(triggerKey, jedis);
                return null;
            }
        }, "Could not reset trigger from error state.");
    }

    /**
     * Return how long the scheduler waits before it tries again to acquire triggers, after failing twice or more in a
     * row: 15,000 ms, which is the default that Quartz's {@code JobStoreSupport} gives itself.
     *
     * @param failureCount the number of failures so far
     * @return the delay in milliseconds
     */
    @Override
    public long getAcquireRetryDelay(int failureCount) {
        return ACQUIRE_RETRY_DELAY;
    }


    /**
     * Perform Redis operations while possessing lock
     * @param callback operation(s) to be performed during lock
     * @param <T> return type
     * @return response from callback, if any
     * @throws JobPersistenceException if the store has shut down, or the callback or Redis fails
     */
    protected  <T> T doWithLock(LockCallback<T> callback) throws JobPersistenceException {
        return doWithLock(callback, null);
    }


    /**
     * Perform a redis operation while lock is acquired
     * @param callback a callback containing the actions to perform during lock
     * @param errorMessage optional error message to include in exception should an error arise
     * @param <T> return class
     * @return the result of the actions performed while locked, if any
     * @throws JobPersistenceException if the store has shut down, or the callback or Redis fails
     */
    protected <T> T doWithLock(LockCallback<T> callback, String errorMessage) throws JobPersistenceException {
        if (errorMessage == null || errorMessage.isEmpty()) {
            errorMessage = "Job storage error.";
        }
        operations.readLock().lock();
        try {
            if (shutDown) {
                throw new JobPersistenceException(errorMessage, new IllegalStateException(SHUT_DOWN));
            }
            return doWithLockAndConnection(callback, errorMessage);
        } finally {
            operations.readLock().unlock();
        }
    }

    private <T> T doWithLockAndConnection(LockCallback<T> callback, String errorMessage)
            throws JobPersistenceException {
        // jedis's exceptions are unchecked, and Quartz's callers catch only a JobPersistenceException, so a Redis that
        // can't be reached, or is lost, must end as one, whether at the connection, in the work or at the unlock.
        final JedisCommands jedis;
        try {
            jedis = getResource();
        } catch (JedisException e) {
            throw new JobPersistenceException(errorMessage, e);
        }
        JobPersistenceException failure = null;
        // The lock's value is the store's, not the thread's: a thread that didn't take the lock would release another's
        boolean locked = false;
        try {
            locked = storage.waitForLock(jedis, () -> shutDown);
            if (!locked) {
                throw new IllegalStateException(SHUT_DOWN);
            }
            return callback.doWithLock(jedis);
        } catch (ObjectAlreadyExistsException e) {
            failure = e;
            throw e;
        } catch (Exception e) {
            failure = new JobPersistenceException(errorMessage, e);
            throw failure;
        } finally {
            try {
                if (locked) {
                    storage.unlock(jedis);
                }
            } catch (JedisException e) {
                // The work's own failure, if any, is the one to report
                if (failure != null) {
                    failure.addSuppressed(e);
                } else {
                    throw new JobPersistenceException(errorMessage, e);
                }
            } finally {
                if (jedis instanceof Jedis) {
                    // a client lends its own connections, command by command
                    ((Jedis) jedis).close();
                }
            }
        }
    }


    /**
     * Gives a connection for an operation, which the operation closes, or a client, which lends one for each command.
     */
    private JedisCommands getResource() {
        if (client != null) {
            return client;
        } else if (jedisPool != null) {
            return jedisPool.getResource();
        } else {
            return new Jedis(connectionProvider.getConnection());
        }
    }


    /**
     * Work done while holding the store's lock
     * @param <T> the type of the work's result
     */
    protected interface LockCallback<T> {
        /**
         * Does the work, while the store's lock is held.
         * @param jedis a connection to Redis
         * @return the work's result, if any
         * @throws JobPersistenceException if the work fails
         */
        T doWithLock(JedisCommands jedis) throws JobPersistenceException;
    }

    private abstract class LockCallbackWithoutResult implements LockCallback<Void> {}

    /**
     * Sets how long the store's lock lasts if the scheduler holding it doesn't release it.
     *
     * @param lockTimeout the timeout in milliseconds (30,000 unless set)
     */
    public void setLockTimeout(int lockTimeout) {
        this.lockTimeout = lockTimeout;
    }

    /**
     * Sets the lock timeout, as {@link #setLockTimeout(int)} does, from its string form.
     *
     * @param lockTimeout the timeout in milliseconds
     */
    public void setLockTimeout(String lockTimeout){
        setLockTimeout(Integer.valueOf(lockTimeout));
    }

    /**
     * Sets the host to connect to. In cluster or Sentinel mode, it's a comma-separated list of the nodes or the
     * sentinels, each as a host or as host:port.
     *
     * @param host the host, or hosts
     */
    public void setHost(String host) {
        this.host = host;
    }

    /**
     * Sets the port to connect to: in cluster or Sentinel mode, the port of each host given without one.
     *
     * @param port the port (6379 unless set)
     */
    public void setPort(int port) {
        this.port = port;
    }

    /**
     * Sets the port, as {@link #setPort(int)} does, from its string form.
     *
     * @param port the port
     */
    public void setPort(String port){
        setPort(Integer.valueOf(port));
    }

    /**
     * Sets the number of the database to use, on a single node or through Sentinel. In cluster mode, it's not used.
     *
     * @param database the database number (0 unless set)
     */
    public void setDatabase(int database){
        this.database = (short) database;
    }

    /**
     * Sets the database number, as {@link #setDatabase(int)} does, from its string form.
     *
     * @param database the database number
     */
    public void setDatabase(String database){
        setDatabase(Short.valueOf(database));
    }

    /**
     * Sets whether to connect to a single node over TLS. In Sentinel or cluster mode, it's not used.
     *
     * @param ssl true to use TLS (false unless set)
     */
    public void setSsl(boolean ssl){
        this.ssl = ssl;
    }

    /**
     * Sets whether to use TLS, as {@link #setSsl(boolean)} does, from its string form.
     *
     * @param ssl "true" to use TLS
     */
    public void setSsl(String ssl){
        setSsl(Boolean.valueOf(ssl));
    }

    /**
     * Sets how long to wait for a connection to Redis, in every mode.
     *
     * @param conTimeout the timeout in milliseconds (3,000 unless set)
     */
    public void setConTimeout(int conTimeout) {
        this.conTimeout = conTimeout;
    }

    /**
     * Sets how long to wait for a reply from Redis, in every mode.
     *
     * @param soTimeout the timeout in milliseconds (3,000 unless set)
     */
    public void setSoTimeout(int soTimeout) {
        this.soTimeout = soTimeout;
    }

    /**
     * Sets the largest number of connections that the pool holds. In cluster mode, each node has a pool this size.
     *
     * @param maxTotal the largest number of connections (8 unless set)
     */
    public void setMaxTotal(int maxTotal) {
        this.maxTotal = maxTotal;
    }

    /**
     * Sets a prefix for every key that the store uses.
     *
     * @param keyPrefix the prefix (none unless set)
     */
    public void setKeyPrefix(String keyPrefix) {
        this.keyPrefix = keyPrefix;
    }

    /**
     * Sets the delimiter between the parts of the store's keys.
     *
     * @param keyDelimiter the delimiter (":" unless set)
     */
    public void setKeyDelimiter(String keyDelimiter) {
        this.keyDelimiter = keyDelimiter;
    }

    /**
     * Sets whether to connect to a cluster, whose nodes {@link #setHost(String)} lists.
     *
     * @param clustered true to connect to a cluster (false unless set)
     */
    public void setRedisCluster(boolean clustered) {
        this.redisCluster = clustered;
    }

    /**
     * Sets whether to connect through Sentinel, to the master that {@link #setMasterGroupName(String)} names, by
     * way of the sentinels that {@link #setHost(String)} lists.
     *
     * @param sentinel true to connect through Sentinel (false unless set)
     */
    public void setRedisSentinel(boolean sentinel) {
        this.redisSentinel = sentinel;
    }

    /**
     * Sets the name of the master to connect to through Sentinel.
     *
     * @param masterGroupName the master's name
     */
    public void setMasterGroupName(String masterGroupName) {
        this.masterGroupName = masterGroupName;
    }

    /**
     * Gives the password that the store connects with.
     *
     * @return the password, or null if there's none
     */
    public String getPassword() {
        return password;
    }

    /**
     * Sets the password to connect with: in Sentinel mode, the master's.
     *
     * @param password the password (none unless set)
     */
    public void setPassword(String password) {
        this.password = password;
    }

    /**
     * Inform the <code>JobStore</code> of the Scheduler instance's Id,
     * prior to initialize being invoked.
     *
     * @param schedInstId the instanceid for the current scheduler
     * @since 1.7
     */
    @Override
    public void setInstanceId(String schedInstId) {
        instanceId = schedInstId;
    }

    /**
     * Inform the <code>JobStore</code> of the Scheduler instance's name,
     * prior to initialize being invoked.
     *
     * @param schedName the name of the current scheduler
     * @since 1.7
     */
    @Override
    public void setInstanceName(String schedName) {
        // nothing to do
    }

    /**
     * Tells the JobStore the pool size used to execute jobs
     *
     * @param poolSize amount of threads allocated for job execution
     * @since 2.0
     */
    @Override
    public void setThreadPoolSize(int poolSize) {
        // nothing to do
    }

    private Set<HostAndPort> buildNodesSetFromHost() {
        Set<HostAndPort> nodes = new HashSet<>();
        for (String hostName : host.split(",")) {
            int hostPort = port;
            if (hostName.contains(":")) {
                String[] parts = hostName.split(":");
                hostName = parts[0];
                hostPort = Integer.valueOf(parts[1]);
            }
            nodes.add(new HostAndPort(hostName, hostPort));
        }
        return nodes;
    }

}
