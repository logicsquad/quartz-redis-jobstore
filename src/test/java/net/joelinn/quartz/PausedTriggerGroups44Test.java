// Modifications copyright (C) 2026 Logic Squad.
package net.joelinn.quartz;

import net.joelinn.quartz.jobstore.RedisJobStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.quartz.JobBuilder;
import org.quartz.JobDetail;
import org.quartz.JobKey;
import org.quartz.SchedulerConfigException;
import org.quartz.SchedulerException;
import org.quartz.Trigger;
import org.quartz.TriggerBuilder;
import org.quartz.TriggerKey;
import org.quartz.impl.calendar.WeeklyCalendar;
import org.quartz.impl.matchers.GroupMatcher;
import org.quartz.impl.triggers.CronTriggerImpl;
import org.quartz.spi.SchedulerSignaler;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.not;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.Mockito.mock;

/**
 * The paused trigger groups of a store, against a Redis server on the local machine. The test skips itself when there
 * is none, so a machine without Docker can still run it; CI runs the same two cases through {@link StoreTriggerTest}.
 */
public class PausedTriggerGroups44Test {
    private RedisJobStore jobStore;
    private JedisPool jedisPool;

    @BeforeEach
    public void setUp() throws SchedulerConfigException {
        jedisPool = new JedisPool("localhost", 6379);
        try (Jedis jedis = jedisPool.getResource()) {
            jedis.ping();
        } catch (RuntimeException noServerHere) {
            // The container-driven tests in StoreTriggerTest cover this against a server they start themselves.
            assumeTrue(false, "no Redis server on localhost:6379");
        }
        try (Jedis jedis = jedisPool.getResource()) {
            jedis.select(9);
            jedis.flushDB();
        }
        jobStore = new RedisJobStore();
        jobStore.setHost("localhost");
        jobStore.setPort(6379);
        jobStore.setDatabase(9);
        jobStore.setLockTimeout(2000);
        jobStore.setInstanceId("testJobStore1");
        jobStore.initialize(null, mock(SchedulerSignaler.class));
    }

    @AfterEach
    public void tearDown() {
        jobStore.shutdown();
        jedisPool.destroy();
    }

    @Test
    public void resumeTriggersEqualsClearsThePausedTriggerGroup() throws SchedulerException {
        JobDetail job = JobBuilder.newJob(TestJob.class).withIdentity("testJob", "testGroup").build();
        jobStore.storeTrigger(cronTrigger("trigger1", "group1", job.getKey()), false);

        jobStore.pauseTriggers(GroupMatcher.triggerGroupEquals("group1"));
        assertEquals(Trigger.TriggerState.PAUSED, jobStore.getTriggerState(new TriggerKey("trigger1", "group1")));

        jobStore.resumeTriggers(GroupMatcher.triggerGroupEquals("group1"));

        assertEquals(Trigger.TriggerState.NORMAL, jobStore.getTriggerState(new TriggerKey("trigger1", "group1")));
        assertThat(jobStore.getPausedTriggerGroups(), not(contains("group1")));
    }

    @Test
    public void pauseTriggersStartsWithMarksTheTriggerGroupsPaused() throws SchedulerException {
        JobDetail job = JobBuilder.newJob(TestJob.class).withIdentity("testJob", "testGroup").build();
        jobStore.storeTrigger(cronTrigger("trigger1", "group1", job.getKey()), false);
        jobStore.storeTrigger(cronTrigger("trigger1", "group2", job.getKey()), false);

        jobStore.pauseTriggers(GroupMatcher.triggerGroupStartsWith("group"));

        assertThat(jobStore.getPausedTriggerGroups(), containsInAnyOrder("group1", "group2"));
    }

    private CronTriggerImpl cronTrigger(String name, String group, JobKey jobKey) {
        CronTriggerImpl trigger = (CronTriggerImpl) TriggerBuilder.newTrigger()
                .forJob(jobKey)
                .withIdentity(name, group)
                .withSchedule(org.quartz.CronScheduleBuilder.cronSchedule("0 * * * * ?"))
                .build();
        WeeklyCalendar calendar = new WeeklyCalendar();
        calendar.setDaysExcluded(new boolean[]{false, false, false, false, false, false, false, false, false});
        trigger.computeFirstFireTime(calendar);
        return trigger;
    }
}
