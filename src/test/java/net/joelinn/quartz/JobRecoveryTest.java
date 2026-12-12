/**
 * Copyright (C) 2026 Logic Squad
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
package net.joelinn.quartz;

import net.joelinn.quartz.jobstore.RedisJobStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.quartz.*;
import org.quartz.impl.JobExecutionContextImpl;
import org.quartz.impl.triggers.CronTriggerImpl;
import org.quartz.spi.OperableTrigger;
import org.quartz.spi.SchedulerSignaler;
import org.quartz.spi.TriggerFiredBundle;
import org.quartz.spi.TriggerFiredResult;

import java.util.List;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * How a job that requests recovery, and was running when its scheduler stopped, is run again once the scheduler's
 * check-in lapses, as in Quartz's JDBC store.
 */
public class JobRecoveryTest extends BaseTest {
    /** The instance id of the store that {@link BaseTest} makes */
    private static final String FIRST = "testJobStore1";

    /** Long enough without checking in for a scheduler to be taken as dead */
    private static final long LAPSED = 5 * 60_000;

    /** How long the store goes between release passes when no scheduler has lapsed: its TRIGGER_LOCK_TIMEOUT */
    private static final long TRIGGER_LOCK_TIMEOUT = 10 * 60_000;

    /** Another scheduler sharing the first's Redis */
    private RedisJobStore other;

    @BeforeEach
    public void setUpOther() throws SchedulerConfigException {
        other = new RedisJobStore();
        server.configure(other);
        other.setLockTimeout(2000);
        other.setInstanceId("other");
        other.setDatabase(server.database(1));
        other.initialize(null, mock(SchedulerSignaler.class));
    }

    @AfterEach
    public void shutDownOther() {
        other.shutdown();
    }

    @Test
    public void aLapsedSchedulersJobThatRequestsRecoveryIsRunAgain() throws Exception {
        final TriggerFiredBundle fired = fire(jobStore, storeJobAndTrigger("job", true));
        assertEquals(1, jedis.hlen(schema.firedTriggersHashKey()));
        lapse(FIRST);

        final List<OperableTrigger> recovering = recoveryTriggers(acquire(other));

        assertThat(recovering, hasSize(1));
        final OperableTrigger recovery = recovering.get(0);
        assertEquals(fired.getJobDetail().getKey(), recovery.getJobKey());
        assertEquals(fired.getScheduledFireTime(), recovery.getNextFireTime());
        assertEquals(Trigger.MISFIRE_INSTRUCTION_IGNORE_MISFIRE_POLICY, recovery.getMisfireInstruction());
        final JobDataMap data = recovery.getJobDataMap();
        assertEquals("5", data.getString("timeout"));
        assertEquals(String.valueOf(fired.getFireTime().getTime()),
                data.getString(Scheduler.FAILED_JOB_ORIGINAL_TRIGGER_FIRETIME_IN_MILLISECONDS));
        assertEquals(String.valueOf(fired.getScheduledFireTime().getTime()),
                data.getString(Scheduler.FAILED_JOB_ORIGINAL_TRIGGER_SCHEDULED_FIRETIME_IN_MILLISECONDS));
        assertFalse(jedis.exists(schema.firedTriggersHashKey()));

        final List<TriggerFiredResult> results = other.triggersFired(recovering);
        assertThat(results, hasSize(1));
        final JobExecutionContext context =
                new JobExecutionContextImpl(null, results.get(0).getTriggerFiredBundle(), null);
        assertTrue(context.isRecovering());
        assertEquals(fired.getTrigger().getKey(), context.getRecoveringTriggerKey());
    }

    @Test
    public void aLapsedSchedulersJobThatDoesntRequestRecoveryIsntRunAgain() throws Exception {
        fire(jobStore, storeJobAndTrigger("job", false));
        assertFalse(jedis.exists(schema.firedTriggersHashKey()));
        lapse(FIRST);

        assertThat(recoveryTriggers(acquire(other)), empty());
    }

    @Test
    public void aJobThatCompletedIsntRunAgain() throws Exception {
        final TriggerFiredBundle fired = fire(jobStore, storeJobAndTrigger("job", true));
        jobStore.triggeredJobComplete(fired.getTrigger(), fired.getJobDetail(),
                Trigger.CompletedExecutionInstruction.NOOP);
        assertFalse(jedis.exists(schema.firedTriggersHashKey()));
        lapse(FIRST);

        assertThat(recoveryTriggers(acquire(other)), empty());
    }

    @Test
    public void eachFiringOfAJobStillRunningIsRunAgain() throws Exception {
        final CronTriggerImpl trigger = storeJobAndTrigger("job", true);
        final TriggerFiredBundle first = fire(jobStore, trigger);
        final TriggerFiredBundle second = fire(jobStore, trigger);
        assertThat(second.getTrigger().getFireInstanceId(), not(first.getTrigger().getFireInstanceId()));
        lapse(FIRST);

        final List<OperableTrigger> recovering = recoveryTriggers(acquire(other));

        assertThat(recovering.stream().map(Trigger::getNextFireTime).toList(),
                containsInAnyOrder(first.getScheduledFireTime(), second.getScheduledFireTime()));
    }

    @Test
    public void aNonConcurrentJobThatRequestsRecoveryIsRunAgain() throws Exception {
        final TriggerFiredBundle fired = fire(jobStore, storeJobAndTrigger("job", true, true));
        lapse(FIRST);

        final List<OperableTrigger> recovering = recoveryTriggers(acquire(other));

        assertThat(recovering, hasSize(1));
        assertEquals(fired.getJobDetail().getKey(), recovering.get(0).getJobKey());
    }

    @Test
    public void aRemovedJobIsntRunAgain() throws Exception {
        final TriggerFiredBundle fired = fire(jobStore, storeJobAndTrigger("job", true));
        jobStore.removeJob(fired.getJobDetail().getKey());
        lapse(FIRST);

        assertThat(recoveryTriggers(acquire(other)), empty());
        assertFalse(jedis.exists(schema.firedTriggersHashKey()));
    }

    @Test
    public void aSchedulerThatChecksInKeepsTheJobsItsRunning() throws Exception {
        fire(jobStore, storeJobAndTrigger("job", true));

        assertThat(recoveryTriggers(acquire(other)), empty());
        assertEquals(1, jedis.hlen(schema.firedTriggersHashKey()));
    }

    @Test
    public void aJobWhoseSchedulersCheckInIsGoneIsRunAgain() throws Exception {
        final TriggerFiredBundle fired = fire(jobStore, storeJobAndTrigger("job", true));
        for (String checkIn : jedis.hkeys(schema.lastInstanceActiveTime())) {
            if (checkIn.startsWith(FIRST + ":")) {
                jedis.hdel(schema.lastInstanceActiveTime(), checkIn);
            }
        }
        jedis.set(schema.lastTriggerReleaseTime(),
                Long.toString(System.currentTimeMillis() - TRIGGER_LOCK_TIMEOUT - 1000));

        final List<OperableTrigger> recovering = recoveryTriggers(acquire(other));

        assertThat(recovering, hasSize(1));
        assertEquals(fired.getJobDetail().getKey(), recovering.get(0).getJobKey());
    }

    /**
     * Stores a job, and a trigger for it that fires every second.
     */
    private CronTriggerImpl storeJobAndTrigger(final String jobName, final boolean requestsRecovery)
            throws Exception {
        return storeJobAndTrigger(jobName, requestsRecovery, false);
    }

    private CronTriggerImpl storeJobAndTrigger(final String jobName, final boolean requestsRecovery,
            final boolean nonConcurrent) throws Exception {
        final JobDetail job = getJobDetail(jobName, "group").getJobBuilder()
                .ofType(nonConcurrent ? TestJobNonConcurrent.class : TestJob.class)
                .requestRecovery(requestsRecovery)
                .build();
        final CronTriggerImpl trigger = getCronTrigger("trigger", "group", job.getKey(), "* * * * * ?");
        trigger.setCalendarName(null);
        storeJobAndTriggers(job, trigger);
        return trigger;
    }

    /**
     * Has the given store acquire and fire the given trigger.
     */
    private static TriggerFiredBundle fire(final RedisJobStore store, final Trigger trigger) throws Exception {
        final List<OperableTrigger> acquired = store.acquireNextTriggers(System.currentTimeMillis() + 5000, 1, 0);
        assertThat(acquired, hasSize(1));
        assertEquals(trigger.getKey(), acquired.get(0).getKey());
        final List<TriggerFiredResult> results = store.triggersFired(acquired);
        assertThat(results, hasSize(1));
        return results.get(0).getTriggerFiredBundle();
    }

    private static List<OperableTrigger> acquire(final RedisJobStore store) throws Exception {
        return store.acquireNextTriggers(System.currentTimeMillis() + 5000, 10, 0);
    }

    private static List<OperableTrigger> recoveryTriggers(final List<OperableTrigger> triggers) {
        return triggers.stream()
                .filter(trigger -> Scheduler.DEFAULT_RECOVERY_GROUP.equals(trigger.getKey().getGroup()))
                .toList();
    }

    /**
     * Makes it as if the scheduler with the given instance id hasn't checked in for {@link #LAPSED}.
     */
    private void lapse(final String instanceId) {
        for (String checkIn : jedis.hkeys(schema.lastInstanceActiveTime())) {
            if (checkIn.startsWith(instanceId + ":")) {
                jedis.hset(schema.lastInstanceActiveTime(), checkIn,
                        Long.toString(System.currentTimeMillis() - LAPSED));
            }
        }
    }
}
