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
import org.junit.jupiter.api.Test;
import org.quartz.JobDetail;
import org.quartz.SchedulerConfigException;
import org.quartz.Trigger;
import org.quartz.TriggerKey;
import org.quartz.impl.triggers.CronTriggerImpl;
import org.quartz.spi.SchedulerSignaler;

import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;

/**
 * How the triggers that a scheduler holds are kept while it checks in.
 */
public class TriggerRecoveryTest extends BaseTest {
    private final List<RedisJobStore> stores = new ArrayList<>();

    @AfterEach
    public void shutDownStores() {
        stores.forEach(RedisJobStore::shutdown);
    }

    @Test
    public void anotherSchedulersAcquiredTriggerIsKeptWhileItChecksIn() throws Exception {
        final CronTriggerImpl trigger = storeJobAndTrigger("job", false, "trigger");
        assertThat(acquire(jobStore), contains(trigger.getKey()));

        final RedisJobStore other = newStore("other");

        assertThat(acquire(other), empty());
        assertThat(acquire(jobStore), empty());
        assertEquals(Trigger.TriggerState.NORMAL, jobStore.getTriggerState(trigger.getKey()));
    }

    /**
     * Makes a second store, as another scheduler sharing the first's Redis would have.
     */
    private RedisJobStore newStore(final String instanceId) throws SchedulerConfigException {
        final RedisJobStore store = new RedisJobStore();
        server.configure(store);
        store.setLockTimeout(2000);
        store.setInstanceId(instanceId);
        store.setDatabase(server.database(1));
        store.initialize(null, mock(SchedulerSignaler.class));
        stores.add(store);
        return store;
    }

    private static List<TriggerKey> acquire(final RedisJobStore store) throws Exception {
        return store.acquireNextTriggers(System.currentTimeMillis() + 5000, 10, 0).stream()
                .map(Trigger::getKey).toList();
    }

    /**
     * Stores a job, and a trigger for it that fires every second.
     */
    private CronTriggerImpl storeJobAndTrigger(final String jobName, final boolean nonConcurrent,
            final String... triggerNames) throws Exception {
        JobDetail job = getJobDetail(jobName, "group");
        if (nonConcurrent) {
            job = job.getJobBuilder().ofType(TestJobNonConcurrent.class).build();
        }
        final List<CronTriggerImpl> triggers = new ArrayList<>();
        for (String triggerName : triggerNames) {
            final CronTriggerImpl trigger = getCronTrigger(triggerName, "group", job.getKey(), "* * * * * ?");
            trigger.setCalendarName(null);
            triggers.add(trigger);
        }
        storeJobAndTriggers(job, triggers.toArray(new Trigger[0]));
        return triggers.get(0);
    }
}
