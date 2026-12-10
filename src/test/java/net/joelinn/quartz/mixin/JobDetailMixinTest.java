/**
 * Copyright (C) 2014 Joe Linn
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
// Modifications copyright (C) 2026 Logic Squad.
package net.joelinn.quartz.mixin;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import net.joelinn.quartz.TestJob;
import net.joelinn.quartz.jobstore.mixin.JobDetailMixin;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.quartz.JobBuilder;
import org.quartz.JobDetail;
import org.quartz.impl.JobDetailImpl;

import java.util.HashMap;
import java.util.Map;

import static org.hamcrest.CoreMatchers.not;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.collection.IsMapContaining.hasKey;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Joe Linn
 * 7/15/2014
 */
public class JobDetailMixinTest {
    protected ObjectMapper mapper;

    @BeforeEach
    public void setUp(){
        mapper = new ObjectMapper();
        mapper.addMixIn(JobDetail.class, JobDetailMixin.class);
    }

    @Test
    public void serializeJobDetail() throws Exception {
        JobDetail testJob = JobBuilder.newJob(TestJob.class)
                .withIdentity("testJob", "testGroup")
                .usingJobData("timeout", 42)
                .withDescription("I am describing a job!")
                .build();

        String json = mapper.writeValueAsString(testJob);
        Map<String, Object> jsonMap = mapper.readValue(json, new TypeReference<HashMap<String, Object>>() {});

        assertThat(jsonMap, hasKey("name"));
        assertEquals(testJob.getKey().getName(), jsonMap.get("name"));
        assertThat(jsonMap, hasKey("group"));
        assertEquals(testJob.getKey().getGroup(), jsonMap.get("group"));
        assertThat(jsonMap, hasKey("jobClass"));
        assertEquals(testJob.getJobClass().getName(), jsonMap.get("jobClass"));

        JobDetailImpl jobDetail = mapper.readValue(json, JobDetailImpl.class);

        assertEquals(testJob.getKey().getName(), jobDetail.getKey().getName());
        assertEquals(testJob.getKey().getGroup(), jobDetail.getKey().getGroup());
        assertEquals(testJob.getJobClass(), jobDetail.getJobClass());
    }

    @Test
    public void serializedJobHasNoRenamedField() {
        JobDetail testJob = JobBuilder.newJob(TestJob.class).withIdentity("testJob", "testGroup").build();

        Map<String, Object> jsonMap = mapper.convertValue(testJob, new TypeReference<HashMap<String, Object>>() {});

        assertThat(jsonMap, not(hasKey("concurrentExecutionDisallowed")));
    }

    @Test
    public void jobWithRenamedFieldCanBeRead() throws Exception {
        String json = "{\"name\":\"testJob\",\"group\":\"testGroup\",\"jobClass\":\"" + TestJob.class.getName()
                + "\",\"durable\":false,\"concurrentExecutionDisallowed\":false}";

        JobDetailImpl jobDetail = mapper.readValue(json, JobDetailImpl.class);

        assertEquals(TestJob.class, jobDetail.getJobClass());
        assertEquals("testJob", jobDetail.getKey().getName());
    }
}
