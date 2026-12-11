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
import org.quartz.JobDetail;
import org.quartz.SimpleScheduleBuilder;
import org.quartz.Trigger.CompletedExecutionInstruction;
import org.quartz.TriggerBuilder;
import org.quartz.spi.OperableTrigger;
import org.quartz.spi.TriggerFiredBundle;
import org.quartz.spi.TriggerFiredResult;

import java.util.Date;
import java.util.List;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.nullValue;

/**
 * Checks that a trigger's previous fire time is the time its last firing was scheduled for, as in Quartz's own stores,
 * and not the time the store handled that firing. The trigger here is due 20 seconds before it fires, within the
 * misfire threshold, so the two differ.
 */
public class PreviousFireTimeTest extends BaseTest {
    private static final long INTERVAL = 10_000L;

    @Test
    public void previousFireTimeIsTheScheduledTime() throws Exception {
        final Date start = new Date(System.currentTimeMillis() - 2 * INTERVAL);
        final JobDetail job = getJobDetail();
        final OperableTrigger trigger = (OperableTrigger) TriggerBuilder.newTrigger()
                .withIdentity("lateTrigger", "lateGroup")
                .forJob(job)
                .startAt(start)
                .withSchedule(SimpleScheduleBuilder.simpleSchedule()
                        .withIntervalInMilliseconds(INTERVAL)
                        .withRepeatCount(2))
                .build();
        trigger.computeFirstFireTime(null);
        storeJobAndTriggers(job, trigger);

        final TriggerFiredBundle first = fire();
        assertThat(first.getPrevFireTime(), nullValue());
        assertThat(jobStore.retrieveTrigger(trigger.getKey()).getPreviousFireTime(), equalTo(start));
        // In the form that storeTrigger() uses, which 1.2.0 reads
        assertThat(jedis.hget(schema.triggerHashKey(trigger.getKey()), "previousFireTime"), equalTo(Long.toString(start.getTime())));

        // What the job's JobExecutionContext.getPreviousFireTime() gives
        final TriggerFiredBundle second = fire();
        assertThat(second.getPrevFireTime(), equalTo(start));
        assertThat(jobStore.retrieveTrigger(trigger.getKey()).getPreviousFireTime(), equalTo(new Date(start.getTime() + INTERVAL)));
    }

    /**
     * Acquires, fires and completes the one trigger that is due now.
     *
     * @return the firing's bundle
     */
    private TriggerFiredBundle fire() throws Exception {
        final List<OperableTrigger> acquired = jobStore.acquireNextTriggers(System.currentTimeMillis(), 1, 0);
        assertThat(acquired, hasSize(1));
        final List<TriggerFiredResult> fired = jobStore.triggersFired(acquired);
        assertThat(fired, hasSize(1));
        final TriggerFiredBundle bundle = fired.get(0).getTriggerFiredBundle();
        jobStore.triggeredJobComplete(acquired.get(0), bundle.getJobDetail(), CompletedExecutionInstruction.NOOP);
        return bundle;
    }
}
