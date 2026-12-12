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

import net.joelinn.junit.Retry;
import net.joelinn.quartz.jobstore.RedisJobStore;
import net.joelinn.quartz.jobstore.RedisJobStoreSchema;
import org.hamcrest.Matchers;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.quartz.*;
import org.quartz.impl.StdSchedulerFactory;
import org.quartz.impl.matchers.NameMatcher;
import org.quartz.simpl.SimpleInstanceIdGenerator;
import org.quartz.spi.OperableTrigger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.Jedis;

import java.util.Date;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

import static org.junit.jupiter.api.Assertions.fail;
import static net.joelinn.quartz.TestUtils.createCronTrigger;
import static net.joelinn.quartz.TestUtils.createJob;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;

/**
 * @author Joe Linn
 *         12/10/2016
 */
public class MultiSchedulerIntegrationTest extends BaseIntegrationTest {
    private static final Logger log = LoggerFactory.getLogger(MultiSchedulerIntegrationTest.class);

    private static final String KEY_ID = "id";


    private Scheduler scheduler2;
    private RedisJobStoreSchema schema;

    private static String jobThreadName;
    private static volatile CountDownLatch jobStarted;

    @BeforeEach
    @Override
    public void setUp() throws Exception {
        super.setUp();
        Properties props = schedulerConfig();
        props.setProperty(StdSchedulerFactory.PROP_SCHED_INSTANCE_NAME, "second");
        props.setProperty(StdSchedulerFactory.PROP_SCHED_BATCH_TIME_WINDOW, "500");
        props.setProperty(StdSchedulerFactory.PROP_SCHED_IDLE_WAIT_TIME, "1000");
        scheduler2 = new StdSchedulerFactory(props).getScheduler();
        schema = new RedisJobStoreSchema();
    }


    @AfterEach
    @Override
    public void tearDown() throws Exception {
        scheduler2.shutdown(true);
        super.tearDown();
    }


    @Override
    protected Properties schedulerConfig() {
        Properties config = super.schedulerConfig();
        config.setProperty("org.quartz.threadPool.threadCount", "2");
        config.setProperty("org.quartz.scheduler.instanceId", "AUTO");
        config.setProperty(StdSchedulerFactory.PROP_SCHED_INSTANCE_ID_GENERATOR_CLASS, SimpleInstanceIdGenerator.class.getName());
        return config;
    }

    @Retry(5)
    public void testMultipleSchedulers() throws Exception {
        scheduler.setJobFactory(new RedisJobFactory());
        scheduler2.setJobFactory(new RedisJobFactory());

        assertThat(scheduler.getSchedulerInstanceId(), notNullValue());
        assertThat(scheduler2.getSchedulerInstanceId(), notNullValue());
        assertThat(scheduler.getSchedulerInstanceId(), not(equalTo(scheduler2.getSchedulerInstanceId())));

        JobDetail job = createJob(SchedulerIDCheckingJob.class, "testJob", "group");
        final String triggerName = "test-trigger";
        CronTrigger trigger = createCronTrigger(triggerName, "group", "* * * * * ?");

        CountDownLatch done = new CountDownLatch(1);
        scheduler.getListenerManager().addTriggerListener(new CompleteListener(done),
                NameMatcher.triggerNameEquals(triggerName));
        scheduler.scheduleJob(job, trigger);

        await(done, 1500);

        try (Jedis jedis = jedisPool.getResource()) {
            assertThat(jedis.get(KEY_ID), equalTo(scheduler.getSchedulerInstanceId()));
        }

        scheduler.shutdown(true);
        done = new CountDownLatch(1);
        scheduler2.getListenerManager().addTriggerListener(new CompleteListener(done),
                NameMatcher.triggerNameEquals(triggerName));
        if (log.isDebugEnabled()) {
            log.debug("Starting second scheduler.");
        }
        scheduler2.start();

        await(done, 1500);

        try (Jedis jedis = jedisPool.getResource()) {
            assertThat(jedis.get(KEY_ID), equalTo(scheduler2.getSchedulerInstanceId()));
        }

        List<? extends Trigger> triggers = scheduler2.getTriggersOfJob(job.getKey());
        assertThat(triggers, Matchers.hasSize(greaterThan(0)));
        for (Trigger t : triggers) {
            assertThat(t.getPreviousFireTime(), notNullValue());
        }
    }


    @Test
    public void testDeadScheduler() throws Exception {
        scheduler.setJobFactory(new RedisJobFactory());
        scheduler2.setJobFactory(new RedisJobFactory());

        assertThat(scheduler.getSchedulerInstanceId(), notNullValue());
        assertThat(scheduler2.getSchedulerInstanceId(), notNullValue());
        assertThat(scheduler.getSchedulerInstanceId(), not(equalTo(scheduler2.getSchedulerInstanceId())));

        JobDetail job = createJob(SchedulerIDCheckingJob.class, "testJob", "group")
                .getJobBuilder()
                .usingJobData("sleep", 15_000L)
                .build();
        final String triggerName = "test-trigger";
        CronTrigger trigger = createCronTrigger(triggerName, "group", "* * * * * ?");

        jobStarted = new CountDownLatch(1);
        scheduler.scheduleJob(job, trigger);
        await(jobStarted, 1500);

        scheduler.shutdown(false);
        getThreadByName(jobThreadName).interrupt();

        try (Jedis jedis = jedisPool.getResource()) {
            assertThat(jedis.get(KEY_ID), equalTo(scheduler.getSchedulerInstanceId()));
            // The scheduler checked in as its run: its instance id, then a UUID
            final String run = scheduler.getSchedulerInstanceId() + ":";
            final List<String> checkIns = jedis.hkeys(schema.lastInstanceActiveTime()).stream()
                    .filter(checkIn -> checkIn.startsWith(run)).toList();
            assertThat(checkIns, Matchers.hasSize(1));
            jedis.hset(schema.lastInstanceActiveTime(), checkIns.get(0),
                    String.valueOf(System.currentTimeMillis() - 5 * 60_000));
            assertThat("job still blocked", jedis.sismember(schema.blockedJobsSet(), schema.jobHashKey(job.getKey())), equalTo(true));
        }

        jobStarted = new CountDownLatch(1);
        scheduler2.start();
        await(jobStarted, 1500);

        getThreadByName(jobThreadName).interrupt();

        try (Jedis jedis = jedisPool.getResource()) {
            assertThat(jedis.get(KEY_ID), equalTo(scheduler2.getSchedulerInstanceId()));
        }
    }


    @Test
    public void aJobThatRequestsRecoveryIsRunAgainOnceItsSchedulerLapses() throws Exception {
        scheduler.setJobFactory(new RedisJobFactory());
        scheduler2.setJobFactory(new RedisJobFactory());
        final JobDetail job = JobBuilder.newJob(RecoveryCheckingJob.class).withIdentity("testJob", "group")
                .requestRecovery().build();
        final Trigger trigger = TriggerBuilder.newTrigger().withIdentity("test-trigger", "group").startNow().build();
        RecoveryCheckingJob.started = new CountDownLatch(1);
        RecoveryCheckingJob.recovered = new CountDownLatch(1);
        scheduler.scheduleJob(job, trigger);
        await(RecoveryCheckingJob.started, 1500);

        // As if the scheduler had stopped while running the job: it can't record that the job completed, and its run
        // lapses
        scheduler.shutdown(false);
        RecoveryCheckingJob.running.interrupt();
        try (Jedis jedis = jedisPool.getResource()) {
            final String run = scheduler.getSchedulerInstanceId() + ":";
            for (String checkIn : jedis.hkeys(schema.lastInstanceActiveTime())) {
                if (checkIn.startsWith(run)) {
                    jedis.hset(schema.lastInstanceActiveTime(), checkIn,
                            String.valueOf(System.currentTimeMillis() - 5 * 60_000));
                }
            }
        }

        scheduler2.start();
        await(RecoveryCheckingJob.recovered, 1500);

        assertThat(RecoveryCheckingJob.recoveredBy, equalTo(scheduler2.getSchedulerInstanceId()));
        assertThat(RecoveryCheckingJob.recoveringTriggerKey, equalTo(trigger.getKey()));
    }

    /**
     * A job that, unless it's recovering, runs until it's interrupted, and that records who recovered it, and which
     * trigger's firing.
     */
    public static class RecoveryCheckingJob implements Job {
        static volatile CountDownLatch started;
        static volatile CountDownLatch recovered;
        static volatile Thread running;
        static volatile String recoveredBy;
        static volatile TriggerKey recoveringTriggerKey;

        @Override
        public void execute(JobExecutionContext context) throws JobExecutionException {
            if (context.isRecovering()) {
                try {
                    recoveredBy = context.getScheduler().getSchedulerInstanceId();
                } catch (SchedulerException e) {
                    throw new JobExecutionException(e);
                }
                recoveringTriggerKey = context.getRecoveringTriggerKey();
                recovered.countDown();
                return;
            }
            running = Thread.currentThread();
            started.countDown();
            try {
                Thread.sleep(15_000);
            } catch (InterruptedException e) {
                // the scheduler running it has stopped
            }
        }
    }

    @Test
    public void aTriggerAcquiredByASchedulerThatShutsDownIsFiredByAnother() throws Exception {
        // The first scheduler would otherwise take the trigger, and could in standby: its thread, once past its check
        // for standby, acquires all the same, and may be waiting for the store's lock until the trigger is stored.
        // Shut down, and its thread waited for, it can't.
        scheduler.shutdown(true);
        Properties props = schedulerConfig();
        props.setProperty(StdSchedulerFactory.PROP_SCHED_INSTANCE_NAME, "stalling");
        props.setProperty(StdSchedulerFactory.PROP_SCHED_INSTANCE_ID, "stalling");
        props.setProperty(StdSchedulerFactory.PROP_JOB_STORE_CLASS, StallingStore.class.getName());
        final Scheduler stalling = new StdSchedulerFactory(props).getScheduler();
        try {
            stalling.setJobFactory(new RedisJobFactory());
            scheduler2.setJobFactory(new RedisJobFactory());
            StallingStore.acquired = new CountDownLatch(1);
            stalling.start();
            final JobDetail job = createJob(SchedulerIDCheckingJob.class, "testJob", "group");
            final String triggerName = "test-trigger";
            stalling.scheduleJob(job, TriggerBuilder.newTrigger().withIdentity(triggerName, "group")
                    .startAt(new Date(System.currentTimeMillis() + 1000)).build());
            await(StallingStore.acquired, 1500);

            // Its scheduler thread, back from acquiring the trigger, finds itself halted, and neither fires nor
            // releases it
            stalling.shutdown(true);

            final CountDownLatch done = new CountDownLatch(1);
            scheduler2.getListenerManager().addTriggerListener(new CompleteListener(done),
                    NameMatcher.triggerNameEquals(triggerName));
            scheduler2.start();
            await(done, 2000);
            try (Jedis jedis = jedisPool.getResource()) {
                assertThat(jedis.get(KEY_ID), equalTo(scheduler2.getSchedulerInstanceId()));
            }
        } finally {
            stalling.shutdown();
        }
    }

    /**
     * A store that, once it has acquired a trigger, holds its scheduler's thread there until the scheduler halts it,
     * so that the thread comes back with the trigger to find itself halted.
     */
    public static class StallingStore extends RedisJobStore {
        /** Counted down once the store has acquired a trigger */
        static volatile CountDownLatch acquired;

        @Override
        public List<OperableTrigger> acquireNextTriggers(long noLaterThan, int maxCount, long timeWindow)
                throws JobPersistenceException {
            final List<OperableTrigger> triggers = super.acquireNextTriggers(noLaterThan, maxCount, timeWindow);
            if (!triggers.isEmpty() && acquired != null) {
                acquired.countDown();
                try {
                    // until the scheduler halts its thread, which interrupts it
                    Thread.sleep(10_000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return triggers;
        }
    }

    private Thread getThreadByName(String threadName) {
        for (Thread t : Thread.getAllStackTraces().keySet()) {
            if (t.getName().equals(threadName)) {
                return t;
            }
        }
        return null;
    }


    @DisallowConcurrentExecution
    public static class SchedulerIDCheckingJob extends DataJob {
        @Override
        public void execute(JobExecutionContext context) throws JobExecutionException {
            jobThreadName = Thread.currentThread().getName();
            try {
                final String schedulerID = context.getScheduler().getSchedulerInstanceId();
                try (Jedis jedis = jedisPool.getResource()) {
                    if (jedis.setnx(KEY_ID, schedulerID) == 0) {
                        // we already have an ID stored
                        final String storedID = jedis.get(KEY_ID);
                        if (storedID.equals(schedulerID)) {
                            fail("The same schedule executed the job twice.");
                        } else {
                            jedis.set(KEY_ID, schedulerID);
                        }
                    }
                }
                if (log.isDebugEnabled()) {
                    log.debug("Completed job on behalf of scheduler {} at {}", schedulerID, System.currentTimeMillis());
                }
                if (jobStarted != null) {
                    jobStarted.countDown();
                }
                JobDataMap dataMap = context.getMergedJobDataMap();
                if (dataMap.containsKey("sleep")) {
                    try {
                        Thread.sleep(dataMap.getLong("sleep"));
                    } catch (InterruptedException e) {
                        if (log.isDebugEnabled()) {
                            log.debug("Job interrupted while sleeping.", e);
                        }
                    }
                }
            } catch (SchedulerException e) {
                log.error("Unable to obtain scheduler instance ID.", e);
                fail("Failed to obtain scheduler instance ID.");
            }
        }
    }
}
