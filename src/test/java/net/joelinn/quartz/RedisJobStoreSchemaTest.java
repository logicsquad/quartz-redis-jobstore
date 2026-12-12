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

import net.joelinn.quartz.jobstore.RedisJobStoreSchema;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.quartz.JobKey;
import org.quartz.TriggerKey;

import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Checks that the schema reads back the names it puts in keys, whatever their delimiter.
 */
public class RedisJobStoreSchemaTest {
    /**
     * Gives delimiters that mean nothing in a regular expression, and some that do.
     */
    static Stream<String> delimiters() {
        return Stream.of(":", "::", "-", "|", ".", "*", "+", "?", "$", "^", "\\", "[", "(", "{", ".*");
    }

    @ParameterizedTest(name = "\"{0}\"")
    @MethodSource("delimiters")
    public void namesAreReadBackFromKeys(final String delimiter) {
        final JobKey jobKey = JobKey.jobKey("job1", "jobGroup");
        final TriggerKey triggerKey = TriggerKey.triggerKey("trigger1", "triggerGroup");
        for (final String prefix : List.of("", "myapp" + delimiter)) {
            final RedisJobStoreSchema schema = new RedisJobStoreSchema(prefix, delimiter);

            assertEquals(jobKey, schema.jobKey(schema.jobHashKey(jobKey)));
            assertEquals("jobGroup", schema.jobGroup(schema.jobGroupSetKey(jobKey)));
            assertEquals(triggerKey, schema.triggerKey(schema.triggerHashKey(triggerKey)));
            assertEquals("triggerGroup", schema.triggerGroup(schema.triggerGroupSetKey(triggerKey)));
            assertEquals("calendar1", schema.calendarName(schema.calendarHashKey("calendar1")));
        }
    }
}
