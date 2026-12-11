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
import org.junit.jupiter.api.Test;
import org.quartz.JobDetail;
import org.quartz.JobPersistenceException;
import org.quartz.Trigger;
import org.quartz.spi.SchedulerSignaler;
import org.quartz.impl.triggers.CronTriggerImpl;
import org.testcontainers.containers.GenericContainer;
import redis.clients.jedis.Jedis;

import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;

/**
 * Checks that a trigger whose change of state fails part of the way through keeps the state it had. A trigger in no
 * state is never acquired, so it never fires again.
 */
public class TriggerStateChangeTest extends BaseTest {
    /**
     * Runs against a single node only: the test makes its own server.
     */
    static Stream<TestRedisServer.Mode> modes() {
        return Stream.of(TestRedisServer.Mode.SINGLE);
    }

    @Test
    public void aFailedChangeOfStateKeepsTheOldState() throws Exception {
        try (GenericContainer<?> redis = TestRedisServer.newContainer()) {
            redis.start();
            final String redisHost = redis.getHost();
            final int redisPort = redis.getMappedPort(TestRedisServer.REDIS_PORT);
            final RedisJobStore store = new RedisJobStore();
            store.setHost(redisHost);
            store.setPort(redisPort);
            store.setInstanceId("triggerStateChangeTest");
            store.initialize(null, mock(SchedulerSignaler.class));

            final JobDetail job = getJobDetail();
            final CronTriggerImpl trigger = getCronTrigger("stateTrigger", "stateGroup", job.getKey());
            trigger.setCalendarName(null);
            store.storeJobAndTrigger(job, trigger);
            assertEquals(Trigger.TriggerState.NORMAL, store.getTriggerState(trigger.getKey()));

            // Pausing takes the trigger out of the waiting state, then puts it in the paused state. Refusing the
            // second step stands for a connection lost between the two.
            try (Jedis admin = new Jedis(redisHost, redisPort)) {
                admin.aclSetUser("default", "-zadd");
            }
            assertThrows(JobPersistenceException.class, () -> store.pauseTrigger(trigger.getKey()));
            assertEquals(Trigger.TriggerState.NORMAL, store.getTriggerState(trigger.getKey()));
            store.shutdown();
        }
    }
}
