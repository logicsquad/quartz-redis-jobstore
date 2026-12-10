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
import org.quartz.SimpleTrigger;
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

/**
 * Checks that the store keeps a trigger's count of its firings, which a simple trigger's misfire instructions use to
 * work out how many repeats it has left.
 */
public class TimesTriggeredTest extends BaseTest {
    private static final long INTERVAL = 10_000L;

    @Test
    public void eachFiringIsCounted() throws Exception {
        final Date start = new Date(System.currentTimeMillis() + 1_000L);
        final JobDetail job = getJobDetail();
        final OperableTrigger trigger = (OperableTrigger) TriggerBuilder.newTrigger()
                .withIdentity("countedTrigger", "countedGroup")
                .forJob(job)
                .startAt(start)
                .withSchedule(SimpleScheduleBuilder.simpleSchedule()
                        .withIntervalInMilliseconds(INTERVAL)
                        .withRepeatCount(2))
                .build();
        trigger.computeFirstFireTime(null);
        storeJobAndTriggers(job, trigger);

        fire(start.getTime());
        assertThat(((SimpleTrigger) jobStore.retrieveTrigger(trigger.getKey())).getTimesTriggered(), equalTo(1));
        fire(start.getTime() + INTERVAL);
        assertThat(((SimpleTrigger) jobStore.retrieveTrigger(trigger.getKey())).getTimesTriggered(), equalTo(2));
    }

    /**
     * Acquires, fires and completes the one trigger due by the given time.
     */
    private void fire(final long noLaterThan) throws Exception {
        final List<OperableTrigger> acquired = jobStore.acquireNextTriggers(noLaterThan, 1, 0);
        assertThat(acquired, hasSize(1));
        final List<TriggerFiredResult> fired = jobStore.triggersFired(acquired);
        assertThat(fired, hasSize(1));
        final TriggerFiredBundle bundle = fired.get(0).getTriggerFiredBundle();
        jobStore.triggeredJobComplete(acquired.get(0), bundle.getJobDetail(), CompletedExecutionInstruction.NOOP);
    }
}
