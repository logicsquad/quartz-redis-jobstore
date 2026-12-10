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
import org.quartz.Trigger;
import org.quartz.spi.SchedulerSignaler;

import java.lang.reflect.Field;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * Joe Linn
 * 7/22/2014
 */
public class RedisJobStoreTest extends BaseTest{

    @Test
    public void redisJobStoreWithScheduler() throws Exception {
        Properties quartzProperties = new Properties();
        quartzProperties.setProperty("org.quartz.scheduler.instanceName", "testScheduler");
        quartzProperties.setProperty("org.quartz.threadPool.threadCount", "3");
        quartzProperties.setProperty("org.quartz.jobStore.class", RedisJobStore.class.getName());
        quartzProperties.setProperty("org.quartz.jobStore.host", host);
        quartzProperties.setProperty("org.quartz.jobStore.port", Integer.toString(port));
        quartzProperties.setProperty("org.quartz.jobStore.lockTimeout", "2000");
        quartzProperties.setProperty("org.quartz.jobStore.database", "1");

        testJobStore(quartzProperties);
    }

    @Test
    public void poolSettingsAreJobStoreProperties() throws Exception {
        Properties quartzProperties = new Properties();
        quartzProperties.setProperty("org.quartz.scheduler.instanceName", "testScheduler");
        quartzProperties.setProperty("org.quartz.threadPool.threadCount", "3");
        quartzProperties.setProperty("org.quartz.jobStore.class", RedisJobStore.class.getName());
        quartzProperties.setProperty("org.quartz.jobStore.host", host);
        quartzProperties.setProperty("org.quartz.jobStore.port", Integer.toString(port));
        quartzProperties.setProperty("org.quartz.jobStore.database", "1");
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
        assertEquals(8, pool(jobStore).getMaxTotal());

        RedisJobStore store = new RedisJobStore();
        store.setHost(host);
        store.setPort(port);
        store.setMaxTotal(16);
        store.initialize(null, mock(SchedulerSignaler.class));
        assertEquals(16, pool(store).getMaxTotal());
        assertTrue(pool(store).getTestOnBorrow());
        store.shutdown();
    }

    private static GenericObjectPool<?> pool(RedisJobStore store) throws ReflectiveOperationException {
        Field pool = RedisJobStore.class.getDeclaredField("jedisPool");
        pool.setAccessible(true);
        return (GenericObjectPool<?>) pool.get(store);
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
    public void acquireRetryDelay() {
        // As JobStoreSupport's default; a store without one kills the scheduler thread after two failures
        assertEquals(15_000L, jobStore.getAcquireRetryDelay(2));
    }
}
