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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.quartz.JobDetail;
import org.quartz.JobKey;
import org.quartz.Trigger;
import org.quartz.impl.calendar.HolidayCalendar;
import org.quartz.impl.matchers.GroupMatcher;
import org.quartz.impl.triggers.CronTriggerImpl;
import org.quartz.impl.triggers.SimpleTriggerImpl;
import org.quartz.spi.OperableTrigger;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Checks the store against what 1.2.0 stored under Quartz 2.4.1: that it reads that data, and that it stores the same
 * objects in exactly the same keys and fields, but for a job's {@code requestsRecovery()}, which 1.2.0 didn't store.
 * {@link GoldenData} says how the golden data was made.
 */
public class GoldenDataTest extends BaseTest {
    private static final String GOLDEN_DATA = "/golden/stored-by-1.2.0.json";

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    public void storesWhatVersion120Stored() throws Exception {
        jobStore.storeJob(GoldenData.job(), false);
        jobStore.storeCalendar(GoldenData.CALENDAR_NAME, GoldenData.calendar(), false, false);
        jobStore.storeTrigger(GoldenData.cronTrigger(), false);
        jobStore.storeTrigger(GoldenData.simpleTrigger(), false);

        final JsonNode expected = goldenData();
        // 1.2.0 didn't store requestsRecovery(), which has no bean getter, and the store does
        ((ObjectNode) expected.get(schema.jobHashKey(GoldenData.job().getKey())).get("value"))
                .put("requestsRecovery", "true");
        final JsonNode actual = MAPPER.valueToTree(Keyspace.dump(jedis));
        assertEquals(keys(expected), keys(actual));
        List<Executable> checks = new ArrayList<>();
        for (String key : keys(expected)) {
            checks.add(() -> assertEquals(expected.get(key), actual.get(key), key));
        }
        assertAll(checks);
    }

    @Test
    public void readsWhatVersion120Stored() throws Exception {
        load(goldenData());

        final JobDetail expectedJob = GoldenData.job();
        final JobDetail job = jobStore.retrieveJob(expectedJob.getKey());
        assertEquals(expectedJob.getKey(), job.getKey());
        assertEquals(TestJob.class, job.getJobClass());
        assertEquals(expectedJob.getDescription(), job.getDescription());
        assertTrue(job.isDurable());
        // 1.2.0 didn't store requestsRecovery(), so a job it stored reads back without it
        assertFalse(job.requestsRecovery());
        // A data map comes back with its values as strings
        assertEquals(Map.of("colour", "blue", "timeout", "42"), job.getJobDataMap().getWrappedMap());

        final HolidayCalendar expectedCalendar = GoldenData.calendar();
        final HolidayCalendar calendar = (HolidayCalendar) jobStore.retrieveCalendar(GoldenData.CALENDAR_NAME);
        assertEquals(expectedCalendar.getDescription(), calendar.getDescription());
        assertEquals(expectedCalendar.getTimeZone(), calendar.getTimeZone());
        assertEquals(expectedCalendar.getExcludedDates(), calendar.getExcludedDates());

        final CronTriggerImpl expectedCron = GoldenData.cronTrigger();
        final CronTriggerImpl cron = (CronTriggerImpl) jobStore.retrieveTrigger(expectedCron.getKey());
        assertTriggerRead(expectedCron, cron, Map.of("source", "cron"));
        assertEquals(expectedCron.getCronExpression(), cron.getCronExpression());
        assertEquals(expectedCron.getTimeZone(), cron.getTimeZone());

        final SimpleTriggerImpl expectedSimple = GoldenData.simpleTrigger();
        final SimpleTriggerImpl simple = (SimpleTriggerImpl) jobStore.retrieveTrigger(expectedSimple.getKey());
        assertTriggerRead(expectedSimple, simple, Map.of("source", "simple"));
        assertEquals(expectedSimple.getRepeatCount(), simple.getRepeatCount());
        assertEquals(expectedSimple.getRepeatInterval(), simple.getRepeatInterval());
        assertEquals(expectedSimple.getTimesTriggered(), simple.getTimesTriggered());

        assertEquals(Set.of(expectedJob.getKey()), jobStore.getJobKeys(GroupMatcher.anyJobGroup()));
        assertEquals(Set.of(expectedCron.getKey(), expectedSimple.getKey()),
                Set.copyOf(jobStore.getTriggersForJob(expectedJob.getKey()).stream().map(Trigger::getKey).toList()));
        assertEquals(List.of(GoldenData.CALENDAR_NAME), jobStore.getCalendarNames());
        assertEquals(Trigger.TriggerState.NORMAL, jobStore.getTriggerState(expectedCron.getKey()));
        assertEquals(Trigger.TriggerState.NORMAL, jobStore.getTriggerState(expectedSimple.getKey()));
    }

    private static void assertTriggerRead(OperableTrigger expected, OperableTrigger actual, Map<String, Object> dataMap) {
        assertEquals(expected.getKey(), actual.getKey());
        assertEquals(expected.getJobKey(), actual.getJobKey());
        assertEquals(expected.getDescription(), actual.getDescription());
        assertEquals(expected.getPriority(), actual.getPriority());
        assertEquals(expected.getCalendarName(), actual.getCalendarName());
        assertEquals(expected.getMisfireInstruction(), actual.getMisfireInstruction());
        assertEquals(expected.getStartTime(), actual.getStartTime());
        assertEquals(expected.getEndTime(), actual.getEndTime());
        assertEquals(expected.getNextFireTime(), actual.getNextFireTime());
        assertNull(actual.getPreviousFireTime());
        assertEquals(dataMap, actual.getJobDataMap().getWrappedMap());
    }

    private static JsonNode goldenData() throws IOException {
        try (InputStream stream = GoldenDataTest.class.getResourceAsStream(GOLDEN_DATA)) {
            return MAPPER.readTree(stream);
        }
    }

    private static Set<String> keys(JsonNode keyspace) {
        Set<String> keys = new TreeSet<>();
        keyspace.fieldNames().forEachRemaining(keys::add);
        return keys;
    }

    /**
     * Writes a keyspace that {@link Keyspace#dump} read into the test's database.
     */
    private void load(JsonNode keyspace) {
        for (String key : keys(keyspace)) {
            final JsonNode value = keyspace.get(key).get("value");
            switch (keyspace.get(key).get("type").asText()) {
                case "hash" -> value.properties().forEach(field -> jedis.hset(key, field.getKey(), field.getValue().asText()));
                case "set" -> value.forEach(member -> jedis.sadd(key, member.asText()));
                case "zset" -> value.properties().forEach(member -> jedis.zadd(key, member.getValue().asDouble(), member.getKey()));
                case "string" -> jedis.set(key, value.asText());
                default -> throw new IllegalStateException("Key " + key + " has an unknown type");
            }
        }
    }
}
