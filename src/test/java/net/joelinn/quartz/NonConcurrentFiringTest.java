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

import org.junit.jupiter.api.Test;
import org.quartz.JobBuilder;
import org.quartz.JobDetail;
import org.quartz.SimpleScheduleBuilder;
import org.quartz.Trigger;
import org.quartz.Trigger.CompletedExecutionInstruction;
import org.quartz.TriggerBuilder;
import org.quartz.spi.OperableTrigger;
import org.quartz.spi.TriggerFiredResult;

import java.util.Date;
import java.util.List;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.hasSize;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Checks that firing a trigger of a job that disallows concurrent execution blocks every trigger of the job, the fired
 * one included, until the job completes, so that no scheduler can fire the job again while it runs.
 */
public class NonConcurrentFiringTest extends BaseTest {
    private static final long INTERVAL = 10_000L;

    @Test
    public void firingBlocksTheJobsTriggersUntilItCompletes() throws Exception {
        final Date start = new Date(System.currentTimeMillis() + 1_000L);
        final JobDetail job = nonConcurrentJob();
        final OperableTrigger fired = trigger("fired", job, start);
        final OperableTrigger other = trigger("other", job, new Date(start.getTime() + INTERVAL / 2));
        storeJobAndTriggers(job, fired, other);

        final List<OperableTrigger> acquired = jobStore.acquireNextTriggers(start.getTime(), 1, 0);
        assertThat(acquired, hasSize(1));
        assertEquals(fired.getKey(), acquired.get(0).getKey());
        final List<TriggerFiredResult> results = jobStore.triggersFired(acquired);
        assertThat(results, hasSize(1));

        assertEquals(Trigger.TriggerState.BLOCKED, jobStore.getTriggerState(fired.getKey()));
        assertEquals(Trigger.TriggerState.BLOCKED, jobStore.getTriggerState(other.getKey()));
        assertThat("no trigger of the job can be acquired while it runs",
                jobStore.acquireNextTriggers(start.getTime() + INTERVAL, 2, 0), empty());

        jobStore.triggeredJobComplete(acquired.get(0), results.get(0).getTriggerFiredBundle().getJobDetail(),
                CompletedExecutionInstruction.NOOP);

        assertEquals(Trigger.TriggerState.NORMAL, jobStore.getTriggerState(fired.getKey()));
        assertEquals(Trigger.TriggerState.NORMAL, jobStore.getTriggerState(other.getKey()));
        final List<OperableTrigger> next = jobStore.acquireNextTriggers(start.getTime() + INTERVAL, 1, 0);
        assertThat(next.stream().map(Trigger::getKey).toList(), contains(other.getKey()));
    }

    @Test
    public void aTriggerStoredWhileTheJobRunsIsBlockedUntilItCompletes() throws Exception {
        final Date start = new Date(System.currentTimeMillis() + 1_000L);
        final JobDetail job = nonConcurrentJob();
        storeJobAndTriggers(job, trigger("fired", job, start));
        final List<OperableTrigger> acquired = jobStore.acquireNextTriggers(start.getTime(), 1, 0);
        assertThat(acquired, hasSize(1));
        final List<TriggerFiredResult> results = jobStore.triggersFired(acquired);
        assertThat(results, hasSize(1));

        final OperableTrigger stored = trigger("stored", job, start);
        jobStore.storeTrigger(stored, false);

        assertEquals(Trigger.TriggerState.BLOCKED, jobStore.getTriggerState(stored.getKey()));
        assertThat("no trigger of the job can be acquired while it runs",
                jobStore.acquireNextTriggers(start.getTime() + INTERVAL, 2, 0), empty());

        jobStore.triggeredJobComplete(acquired.get(0), results.get(0).getTriggerFiredBundle().getJobDetail(),
                CompletedExecutionInstruction.NOOP);

        assertEquals(Trigger.TriggerState.NORMAL, jobStore.getTriggerState(stored.getKey()));
        final List<OperableTrigger> next = jobStore.acquireNextTriggers(start.getTime() + INTERVAL, 1, 0);
        assertThat(next.stream().map(Trigger::getKey).toList(), contains(stored.getKey()));
    }

    private static JobDetail nonConcurrentJob() {
        return JobBuilder.newJob(TestJobNonConcurrent.class)
                .withIdentity("nonConcurrentJob", "nonConcurrentGroup")
                .storeDurably()
                .build();
    }

    /**
     * Gives a trigger for the job that first fires at the given time, and then every {@link #INTERVAL}.
     */
    private static OperableTrigger trigger(final String name, final JobDetail job, final Date start) {
        final OperableTrigger trigger = (OperableTrigger) TriggerBuilder.newTrigger()
                .withIdentity(name, "nonConcurrentTriggers")
                .forJob(job)
                .startAt(start)
                .withSchedule(SimpleScheduleBuilder.simpleSchedule()
                        .withIntervalInMilliseconds(INTERVAL)
                        .repeatForever())
                .build();
        trigger.computeFirstFireTime(null);
        return trigger;
    }
}
