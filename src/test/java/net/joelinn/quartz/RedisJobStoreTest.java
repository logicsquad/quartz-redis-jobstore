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
package net.joelinn.quartz;

import net.joelinn.quartz.jobstore.RedisJobStore;
import org.apache.commons.pool2.impl.GenericObjectPool;
import org.junit.jupiter.api.Test;
import org.quartz.JobDetail;
import org.quartz.JobPersistenceException;
import org.quartz.SimpleScheduleBuilder;
import org.quartz.Trigger;
import org.quartz.Trigger.CompletedExecutionInstruction;
import org.quartz.TriggerBuilder;
import org.quartz.impl.triggers.CronTriggerImpl;
import org.quartz.spi.OperableTrigger;
import org.quartz.spi.SchedulerSignaler;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.JedisCluster;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.RedisClient;
import redis.clients.jedis.RedisClusterClient;
import redis.clients.jedis.UnifiedJedis;
import redis.clients.jedis.providers.PooledConnectionProvider;
import redis.clients.jedis.providers.SentineledConnectionProvider;

import java.lang.reflect.Field;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * Joe Linn
 * 7/22/2014
 */
public class RedisJobStoreTest extends BaseTest{
    private static final int TRIGGERS_IN_FLIGHT = 500;

    @Test
    public void redisJobStoreWithScheduler() throws Exception {
        Properties quartzProperties = new Properties();
        quartzProperties.setProperty("org.quartz.scheduler.instanceName", "testScheduler");
        quartzProperties.setProperty("org.quartz.threadPool.threadCount", "3");
        quartzProperties.setProperty("org.quartz.jobStore.class", RedisJobStore.class.getName());
        server.configure(quartzProperties);
        quartzProperties.setProperty("org.quartz.jobStore.lockTimeout", "2000");
        quartzProperties.setProperty("org.quartz.jobStore.database", Integer.toString(server.database(1)));

        testJobStore(quartzProperties);
    }

    @Test
    public void poolSettingsAreJobStoreProperties() throws Exception {
        Properties quartzProperties = new Properties();
        quartzProperties.setProperty("org.quartz.scheduler.instanceName", "testScheduler");
        quartzProperties.setProperty("org.quartz.threadPool.threadCount", "3");
        quartzProperties.setProperty("org.quartz.jobStore.class", RedisJobStore.class.getName());
        server.configure(quartzProperties);
        quartzProperties.setProperty("org.quartz.jobStore.database", Integer.toString(server.database(1)));
        // Quartz refuses a job store property that has no setter
        quartzProperties.setProperty("org.quartz.jobStore.conTimeout", "5000");
        quartzProperties.setProperty("org.quartz.jobStore.soTimeout", "5000");
        quartzProperties.setProperty("org.quartz.jobStore.maxTotal", "16");

        testJobStore(quartzProperties);
    }

    @Test
    public void soTimeoutBoundsTheWaitForAReply() throws Exception {
        // The kernel accepts the connection, and nothing ever replies
        try (ServerSocket silent = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            RedisJobStore store = new RedisJobStore();
            store.setHost(silent.getInetAddress().getHostAddress());
            store.setPort(silent.getLocalPort());
            store.setSoTimeout(250);
            store.initialize(null, mock(SchedulerSignaler.class));
            final long start = System.nanoTime();
            assertThrows(JobPersistenceException.class, store::getNumberOfJobs);
            final long waited = (System.nanoTime() - start) / 1_000_000;
            store.shutdown();
            // The default, 3,000 ms, or 1.2.0's 2,000 ms would take much longer
            assertTrue(waited >= 200 && waited < 1_500, "waited " + waited + " ms");
        }
    }

    @Test
    public void maxTotalSizesThePool() throws Exception {
        for (GenericObjectPool<?> pool : pools(jobStore)) {
            assertEquals(8, pool.getMaxTotal());
        }

        RedisJobStore store = new RedisJobStore();
        server.configure(store);
        store.setMaxTotal(16);
        store.initialize(null, mock(SchedulerSignaler.class));
        final List<GenericObjectPool<?>> pools = pools(store);
        assertFalse(pools.isEmpty());
        for (GenericObjectPool<?> pool : pools) {
            assertEquals(16, pool.getMaxTotal());
            // The store asks only a pool of single-node connections to test them when they're borrowed
            if (mode != TestRedisServer.Mode.CLUSTER) {
                assertTrue(pool.getTestOnBorrow());
            }
        }
        store.shutdown();
    }

    /**
     * Gives the pools of the connections the store built from its properties: one, for a single node or a sentinel's
     * master, or one for each of a cluster's nodes.
     */
    private static List<GenericObjectPool<?>> pools(RedisJobStore store) throws ReflectiveOperationException {
        if (field(store, RedisJobStore.class, "client") instanceof RedisClusterClient cluster) {
            return new ArrayList<>(cluster.getClusterNodes().values());
        }
        final Object provider = field(store, RedisJobStore.class, "connectionProvider");
        if (provider instanceof PooledConnectionProvider pooled) {
            return List.of(pooled.getPool());
        }
        // The provider keeps a pool for the master the sentinels last gave it, and doesn't show it
        return List.of((GenericObjectPool<?>) field(provider, SentineledConnectionProvider.class, "pool"));
    }

    private static Object field(Object object, Class<?> type, String name) throws ReflectiveOperationException {
        final Field field = type.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(object);
    }

    @Test
    public void clearAllSchedulingData() throws Exception {
        // create and store some jobs, triggers, and calendars
        Map<JobDetail, Set<? extends Trigger>> jobsAndTriggers = getJobsAndTriggers(2, 2, 2, 2);
        jobStore.storeJobsAndTriggers(jobsAndTriggers, false);

        // ensure that the jobs, triggers, and calendars were stored
        assertEquals(2, (long) jedis.scard(schema.jobGroupsSet()));
        assertEquals(4, (long) jedis.scard(schema.jobsSet()));
        assertEquals(8, (long) jedis.scard(schema.triggerGroupsSet()));
        assertEquals(16, (long) jedis.scard(schema.triggersSet()));

        jobStore.clearAllSchedulingData();

        assertEquals(0, (long) jedis.scard(schema.jobGroupsSet()));
        assertEquals(0, (long) jedis.scard(schema.jobsSet()));
        assertEquals(0, (long) jedis.scard(schema.triggerGroupsSet()));
        assertEquals(0, (long) jedis.scard(schema.triggersSet()));
    }

    @Test
    // The setters for a pool and a cluster are deprecated, as jedis deprecates JedisPool and JedisCluster, and work
    // until 3.0
    @SuppressWarnings("deprecation")
    public void aGivenPoolOrClusterIsUsed() throws Exception {
        final RedisJobStore store = new RedisJobStore();
        if (mode == TestRedisServer.Mode.CLUSTER) {
            store.setJedisCluster(new JedisCluster(new HostAndPort(host, port)));
        } else {
            store.setJedisPool(new JedisPool(host, port));
        }
        store.setInstanceId("givenConnectionTest");
        store.initialize(null, mock(SchedulerSignaler.class));
        try {
            final JobDetail job = getJobDetail();
            store.storeJob(job, false);
            assertEquals(job.getKey(), store.retrieveJob(job.getKey()).getKey());
        } finally {
            store.shutdown();
        }
    }

    /**
     * A client of jedis's given to the store is used for every command, in pipelines and, but on a cluster, in
     * transactions, on connections it lends for them and the store gives back. The store closes it on shutdown.
     */
    @Test
    public void aGivenClientIsUsed() throws Exception {
        final Set<String> before = clientIds();
        final RedisJobStore store = new RedisJobStore();
        store.setInstanceId("givenClientTest");
        final UnifiedJedis client = server.giveClient(store, 1);
        store.initialize(null, mock(SchedulerSignaler.class));
        final Set<String> opened;
        try {
            final JobDetail job = getJobDetail();
            final CronTriggerImpl trigger = getCronTrigger("trigger", "group", job.getKey(), "* * * * * ?");
            trigger.setCalendarName(null);
            store.storeJobAndTrigger(job, trigger);
            final List<OperableTrigger> acquired = store.acquireNextTriggers(System.currentTimeMillis() + 5000, 1, 0);
            assertEquals(List.of(trigger.getKey()), acquired.stream().map(Trigger::getKey).toList());
            assertEquals(1, store.triggersFired(acquired).size());
            store.triggeredJobComplete(acquired.get(0), job, CompletedExecutionInstruction.NOOP);

            assertEquals(Trigger.TriggerState.NORMAL, store.getTriggerState(trigger.getKey()));
            assertTrue(jedis.exists(schema.jobHashKey(job.getKey())), "the job isn't in the client's database");
            if (client instanceof RedisClient redisClient) {
                assertEquals(0, redisClient.getPool().getNumActive(), "the store kept a connection it borrowed");
            }
            opened = clientIds();
            opened.removeAll(before);
            assertFalse(opened.isEmpty(), "the client has connections of its own");
        } finally {
            store.shutdown();
        }
        assertClosed(opened);
    }

    @Test
    public void shutdownClosesTheStoresConnections() throws Exception {
        final Set<String> before = clientIds();
        final RedisJobStore store = new RedisJobStore();
        server.configure(store);
        store.setInstanceId("shutdownTest");
        store.setDatabase(server.database(1));
        store.initialize(null, mock(SchedulerSignaler.class));
        store.storeJob(getJobDetail(), false);
        final Set<String> opened = clientIds();
        opened.removeAll(before);
        assertFalse(opened.isEmpty(), "the store has connections of its own");

        store.shutdown();

        assertClosed(opened);
    }

    /**
     * Checks that the server has dropped the connections with the given client ids.
     */
    private void assertClosed(final Set<String> opened) throws InterruptedException {
        // The server drops a closed connection from its list once it has read the close
        final long deadline = System.currentTimeMillis() + 2_000L;
        Set<String> open = clientIds();
        open.retainAll(opened);
        while (!open.isEmpty() && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
            open = clientIds();
            open.retainAll(opened);
        }
        assertTrue(open.isEmpty(), "connections left open after shutdown: " + open);
    }

    /**
     * A store that has shut down refuses every operation. A JedisCluster reconnects after it has been closed, so a
     * store that didn't would let a scheduler that has shut down go on writing, and look alive to the others.
     */
    @Test
    public void aStoreThatHasShutDownRefusesOperations() throws Exception {
        final RedisJobStore store = new RedisJobStore();
        server.configure(store);
        store.setInstanceId("shutDownTest");
        store.setDatabase(server.database(1));
        store.initialize(null, mock(SchedulerSignaler.class));
        store.storeJob(getJobDetail(), false);
        store.shutdown();
        final Set<String> before = clientIds();

        final JobDetail job = getJobDetail("afterShutdown", "shutDownTest");
        assertThrows(JobPersistenceException.class, () -> store.storeJob(job, false));

        assertFalse(jedis.exists(schema.jobHashKey(job.getKey())), "the store wrote after shutting down");
        final Set<String> opened = clientIds();
        opened.removeAll(before);
        assertTrue(opened.isEmpty(), "the store connected after shutting down: " + opened);
    }

    /**
     * A listener told of a misfire hears of it within the store's operation, so if it shuts the scheduler down, the
     * store can't wait for its operations to finish, its own among them.
     */
    @Test
    public void aShutdownFromWithinAnOperationDoesNotWaitForIt() throws Exception {
        final RedisJobStore store = new RedisJobStore();
        server.configure(store);
        store.setInstanceId("shutDownTest");
        store.setDatabase(server.database(1));
        final SchedulerSignaler signaler = mock(SchedulerSignaler.class);
        doAnswer(invocation -> {
            store.shutdown();
            return null;
        }).when(signaler).notifyTriggerListenersMisfired(any());
        store.initialize(null, signaler);
        final JobDetail job = getJobDetail();
        final OperableTrigger trigger = (OperableTrigger) TriggerBuilder.newTrigger()
                .forJob(job.getKey())
                .withIdentity("misfired", "shutDownTest")
                .startAt(new Date(System.currentTimeMillis() - 120_000L))
                .withSchedule(SimpleScheduleBuilder.repeatSecondlyForever())
                .build();
        trigger.computeFirstFireTime(null);
        store.storeJobAndTrigger(job, trigger);

        assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
            try {
                store.acquireNextTriggers(System.currentTimeMillis() + 1_000L, 1, 0L);
            } catch (JobPersistenceException e) {
                // the store has shut down under it
            }
        });

        verify(signaler).notifyTriggerListenersMisfired(any());
        assertThrows(JobPersistenceException.class, () -> store.retrieveJob(job.getKey()));
    }

    /**
     * Quartz's {@code shutdown(false)} interrupts its scheduler thread, and shuts the store down without waiting for
     * it, so the thread can still be in a store call. That call must be over when the store has shut down, its lock
     * released, or what it writes lands after: the scheduler's last active time, say, which makes a scheduler that
     * has shut down look alive to the others.
     */
    @Test
    public void shutdownWaitsForAnOperationInFlight() throws Exception {
        final RedisJobStore store = new RedisJobStore();
        server.configure(store);
        store.setInstanceId("lockTest");
        store.setDatabase(server.database(1));
        store.initialize(null, mock(SchedulerSignaler.class));

        // Storing many triggers holds the store's lock for a while
        final JobDetail job = getJobDetail();
        final Set<Trigger> triggers = new HashSet<>();
        for (int i = 0; i < TRIGGERS_IN_FLIGHT; i++) {
            triggers.add(getCronTrigger("trigger" + i, "lockTest", job.getKey()));
        }
        final CompletableFuture<Void> storing = new CompletableFuture<>();
        final Thread thread = new Thread(() -> {
            try {
                store.storeJobsAndTriggers(Map.of(job, triggers), false);
                storing.complete(null);
            } catch (Throwable e) {
                storing.completeExceptionally(e);
            }
        });
        thread.start();
        final long deadline = System.currentTimeMillis() + 5_000L;
        while (!jedis.exists(schema.lockKey())) {
            assertTrue(System.currentTimeMillis() < deadline, "the store never took its lock");
            Thread.onSpinWait();
        }

        // As Quartz's shutdown(false) does
        thread.interrupt();
        store.shutdown();

        assertEquals(TRIGGERS_IN_FLIGHT, (long) jedis.scard(schema.triggersSet()), "the store shut down mid-operation");
        assertFalse(jedis.exists(schema.lockKey()), "the store's lock outlived it");
        storing.get(10, TimeUnit.SECONDS);
    }

    /**
     * Gives the ids of the clients connected to the server the store keeps its data on.
     */
    private Set<String> clientIds() {
        final Set<String> ids = new HashSet<>();
        for (String client : jedis.clientList().split("\n")) {
            for (String field : client.split(" ")) {
                if (field.startsWith("id=")) {
                    ids.add(field.substring(3));
                }
            }
        }
        return ids;
    }

    @Test
    public void acquireRetryDelay() {
        // As JobStoreSupport's default; a store without one kills the scheduler thread after two failures
        assertEquals(15_000L, jobStore.getAcquireRetryDelay(2));
    }
}
