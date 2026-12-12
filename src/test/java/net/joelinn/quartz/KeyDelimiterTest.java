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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.quartz.JobDetail;
import org.quartz.SimpleScheduleBuilder;
import org.quartz.Trigger;
import org.quartz.TriggerBuilder;
import org.quartz.impl.matchers.GroupMatcher;
import org.quartz.spi.OperableTrigger;
import org.quartz.spi.SchedulerSignaler;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * Checks that a store whose {@code keyDelimiter} means something in a regular expression reads its keys.
 */
public class KeyDelimiterTest extends BaseTest {
    @ParameterizedTest(name = "\"{0}\"")
    @ValueSource(strings = {"|", ".", "*"})
    public void aStoreReadsItsKeys(final String delimiter) throws Exception {
        final RedisJobStore store = new RedisJobStore();
        server.configure(store);
        store.setInstanceId("delimiterTest");
        store.setDatabase(server.database(1));
        store.setKeyDelimiter(delimiter);
        store.initialize(null, mock(SchedulerSignaler.class));
        try {
            final JobDetail job = getJobDetail("job1", "jobGroup");
            store.storeJob(job, false);
            store.storeCalendar("calendar1", getCalendar(), false, false);
            final OperableTrigger trigger = (OperableTrigger) TriggerBuilder.newTrigger()
                    .withIdentity("trigger1", "triggerGroup")
                    .forJob(job)
                    .withSchedule(SimpleScheduleBuilder.repeatHourlyForever())
                    .modifiedByCalendar("calendar1")
                    .build();
            trigger.computeFirstFireTime(getCalendar());
            store.storeTrigger(trigger, false);

            assertTrue(jedis.exists("job" + delimiter + "jobGroup" + delimiter + "job1"));
            assertEquals(Set.of(job.getKey()), store.getJobKeys(GroupMatcher.anyJobGroup()));
            assertEquals(Set.of(trigger.getKey()), store.getTriggerKeys(GroupMatcher.anyTriggerGroup()));
            assertEquals(List.of("jobGroup"), store.getJobGroupNames());
            assertEquals(List.of("triggerGroup"), store.getTriggerGroupNames());
            assertEquals(List.of("calendar1"), store.getCalendarNames());

            final List<OperableTrigger> acquired = store.acquireNextTriggers(trigger.getNextFireTime().getTime(), 1, 0);
            assertEquals(List.of(trigger.getKey()), acquired.stream().map(Trigger::getKey).toList());
            assertEquals(1, store.triggersFired(acquired).size());
        } finally {
            store.shutdown();
        }
    }
}
