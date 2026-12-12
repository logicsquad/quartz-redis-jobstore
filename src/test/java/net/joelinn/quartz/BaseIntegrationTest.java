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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import org.quartz.*;
import org.quartz.impl.StdSchedulerFactory;
import org.quartz.simpl.PropertySettingJobFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.util.Pool;

import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * @author Joe Linn
 *         12/4/2016
 *
 * <p>Each test class runs once for each {@link TestRedisServer.Mode}: against a single node, through a sentinel and
 * against a cluster.</p>
 */
@ParameterizedClass(name = "{0}")
@MethodSource("modes")
public abstract class BaseIntegrationTest {
    private static final Logger log = LoggerFactory.getLogger(BaseIntegrationTest.class);

    /**
     * Gives the modes a test class runs in: all of them, unless the test class hides this with a method of its own.
     */
    static Stream<TestRedisServer.Mode> modes() {
        return Stream.of(TestRedisServer.Mode.values());
    }

    /** How the scheduler's store reaches Redis in this run of the test class */
    @Parameter
    protected TestRedisServer.Mode mode;

    /** The server for {@link #mode} */
    protected TestRedisServer server;

    protected Scheduler scheduler;
    protected Pool<Jedis> jedisPool;


    @BeforeEach
    public void setUp() throws Exception {
        server = TestRedisServer.get(mode);
        server.flushAll();

        jedisPool = new JedisPool(server.host(), server.port());


        scheduler = new StdSchedulerFactory(schedulerConfig()).getScheduler();
        scheduler.start();
    }


    protected Properties schedulerConfig() {
        Properties config = new Properties();
        config.setProperty(StdSchedulerFactory.PROP_JOB_STORE_CLASS, RedisJobStore.class.getName());
        server.configure(config);
        config.setProperty("org.quartz.threadPool.threadCount", "1");
        config.setProperty("org.quartz.jobStore.misfireThreshold", "500");
        return config;
    }


    @AfterEach
    public void tearDown() throws Exception {
        scheduler.shutdown(true);
        if (jedisPool != null) {
            jedisPool.close();
        }
    }


    public static class DataJob implements Job {
        protected Pool<Jedis> jedisPool;

        public void setJedisPool(Pool<Jedis> jedisPool) {
            this.jedisPool = jedisPool;
        }

        @Override
        public void execute(JobExecutionContext context) throws JobExecutionException {
            String foo = context.getTrigger().getJobDataMap().getString("foo");
            if (foo != null && !foo.isEmpty()) {
                try (Jedis jedis = jedisPool.getResource()) {
                    jedis.set("foo", foo);
                }
            } else {
                log.error("Null or empty string retrieved from Redis.");
            }
        }
    }


    public static class SleepJob implements Job {
        @Override
        public void execute(JobExecutionContext context) throws JobExecutionException {
            try {
                Thread.sleep(1500);
            } catch (InterruptedException e) {
                throw new JobExecutionException("Interrupted while sleeping.", e);
            }
        }
    }


    @DisallowConcurrentExecution
    public static class SingletonSleepJob extends SleepJob {
        public static final AtomicInteger currentlyExecuting = new AtomicInteger(0);
        public static final AtomicInteger concurrentExecutions = new AtomicInteger(0);

        @Override
        public void execute(JobExecutionContext context) throws JobExecutionException {
            log.info("Starting job: " + context.getJobDetail().getKey() + " due to trigger " + context.getTrigger().getKey());
            if (currentlyExecuting.incrementAndGet() > 1) {
                log.error("Concurrent execution detected!!");
                concurrentExecutions.incrementAndGet();
                throw new JobExecutionException("Concurrent execution not allowed!");
            }
            try {
                Thread.sleep(1000);     // add some extra sleep time to ensure that concurrent execution will be attempted
            } catch (InterruptedException e) {
                throw new JobExecutionException("Interrupted while sleeping.", e);
            }
            super.execute(context);
            currentlyExecuting.decrementAndGet();
        }
    }


    /**
     * Waits for the latch to count down, failing the test if it doesn't within the time given.
     */
    protected static void await(final CountDownLatch latch, final long timeoutMillis) throws InterruptedException {
        assertTrue(latch.await(timeoutMillis, TimeUnit.MILLISECONDS),
                () -> latch.getCount() + " count-downs still awaited after " + timeoutMillis + " ms");
    }


    /**
     * Counts down a latch each time the trigger it listens to completes.
     */
    protected class CompleteListener implements TriggerListener {
        private final CountDownLatch completed;

        protected CompleteListener(CountDownLatch completed) {
            this.completed = completed;
        }

        @Override
        public String getName() {
            return "Inigo Montoya";
        }

        @Override
        public void triggerFired(Trigger trigger, JobExecutionContext context) {

        }

        @Override
        public boolean vetoJobExecution(Trigger trigger, JobExecutionContext context) {
            return false;
        }

        @Override
        public void triggerMisfired(Trigger trigger) {

        }

        @Override
        public void triggerComplete(Trigger trigger, JobExecutionContext context, Trigger.CompletedExecutionInstruction triggerInstructionCode) {
            completed.countDown();
        }
    }


    /**
     * Counts down a latch each time the trigger it listens to misfires.
     */
    protected class MisfireListener implements TriggerListener {
        private final CountDownLatch misfired;

        protected MisfireListener(CountDownLatch misfired) {
            this.misfired = misfired;
        }

        @Override
        public String getName() {
            return "Rugen";
        }

        @Override
        public void triggerFired(Trigger trigger, JobExecutionContext context) {

        }

        @Override
        public boolean vetoJobExecution(Trigger trigger, JobExecutionContext context) {
            return false;
        }

        @Override
        public void triggerMisfired(Trigger trigger) {
            misfired.countDown();
        }

        @Override
        public void triggerComplete(Trigger trigger, JobExecutionContext context, Trigger.CompletedExecutionInstruction triggerInstructionCode) {

        }
    }


    protected class RedisJobFactory extends PropertySettingJobFactory {
        @Override
        protected void setBeanProps(Object obj, JobDataMap data) throws SchedulerException {
            data.put("jedisPool", jedisPool);
            super.setBeanProps(obj, data);
        }
    }
}
