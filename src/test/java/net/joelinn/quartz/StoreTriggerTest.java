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
package net.joelinn.quartz;

import com.fasterxml.jackson.databind.ObjectMapper;
import net.joelinn.quartz.jobstore.RedisJobStoreSchema;
import net.joelinn.quartz.jobstore.RedisStorage;
import net.joelinn.quartz.jobstore.RedisTriggerState;
import org.hamcrest.MatcherAssert;
import org.junit.jupiter.api.Test;
import org.quartz.*;
import org.quartz.impl.calendar.WeeklyCalendar;
import org.quartz.impl.matchers.GroupMatcher;
import org.quartz.impl.triggers.CronTriggerImpl;
import org.quartz.spi.OperableTrigger;
import org.quartz.spi.SchedulerSignaler;
import org.quartz.spi.TriggerFiredResult;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.RedisClusterClient;

import java.util.*;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.CoreMatchers.not;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.collection.IsCollectionWithSize.hasSize;
import static org.hamcrest.collection.IsMapContaining.hasKey;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

/**
 * Joe Linn
 * 7/15/2014
 */
public class StoreTriggerTest extends BaseTest{

    @Test
    public void storeTrigger() throws Exception {
        CronTriggerImpl trigger = getCronTrigger();
        trigger.getJobDataMap().put("foo", "bar");

        jobStore.storeTrigger(trigger, false);

        final String triggerHashKey = schema.triggerHashKey(trigger.getKey());
        Map<String, String> triggerMap = jedis.hgetAll(triggerHashKey);
        assertThat(triggerMap, hasKey("description"));
        assertEquals(trigger.getDescription(), triggerMap.get("description"));
        assertThat(triggerMap, hasKey("trigger_class"));
        assertEquals(trigger.getClass().getName(), triggerMap.get("trigger_class"));

        assertTrue(jedis.sismember(schema.triggersSet(), triggerHashKey), "The trigger hash key is not a member of the triggers set.");
        assertTrue(jedis.sismember(schema.triggerGroupsSet(), schema.triggerGroupSetKey(trigger.getKey())), "The trigger group set key is not a member of the trigger group set.");
        assertTrue(jedis.sismember(schema.triggerGroupSetKey(trigger.getKey()), triggerHashKey));
        assertTrue(jedis.sismember(schema.jobTriggersSetKey(trigger.getJobKey()), triggerHashKey));
        String triggerDataMapHashKey = schema.triggerDataMapHashKey(trigger.getKey());
        MatcherAssert.assertThat(jedis.exists(triggerDataMapHashKey), equalTo(true));
        MatcherAssert.assertThat(jedis.hget(triggerDataMapHashKey, "foo"), equalTo("bar"));
    }

    @Test
    public void retrieveTriggerWhoseClassIsMissing() throws Exception {
        CronTriggerImpl trigger = getCronTrigger();
        jobStore.storeTrigger(trigger, false);
        jedis.hset(schema.triggerHashKey(trigger.getKey()), "trigger_class", "net.joelinn.quartz.NoSuchTrigger");

        JobPersistenceException e = assertThrows(JobPersistenceException.class,
                () -> jobStore.retrieveTrigger(trigger.getKey()));
        assertThat(e.getCause().getMessage(), containsString("net.joelinn.quartz.NoSuchTrigger"));
    }

    @Test
    public void storeTriggerNoReplace() throws Exception {
        jobStore.storeTrigger(getCronTrigger(), false);
        assertThrows(JobPersistenceException.class, () -> jobStore.storeTrigger(getCronTrigger(), false));
    }

    @Test
    public void storeTriggerWithReplace() throws Exception {
        jobStore.storeTrigger(getCronTrigger(), true);
        jobStore.storeTrigger(getCronTrigger(), true);
    }

    @Test
    public void retrieveTrigger() throws Exception {
        CronTriggerImpl cronTrigger = getCronTrigger();
        jobStore.storeJob(getJobDetail(), false);
        jobStore.storeTrigger(cronTrigger, false);

        OperableTrigger operableTrigger = jobStore.retrieveTrigger(cronTrigger.getKey());

        assertThat(operableTrigger, instanceOf(CronTriggerImpl.class));
        assertThat(operableTrigger.getFireInstanceId(), notNullValue());
        CronTriggerImpl retrievedTrigger = (CronTriggerImpl) operableTrigger;

        assertEquals(cronTrigger.getCronExpression(), retrievedTrigger.getCronExpression());
        assertEquals(cronTrigger.getTimeZone(), retrievedTrigger.getTimeZone());
        assertEquals(cronTrigger.getStartTime(), retrievedTrigger.getStartTime());
    }

    @Test
    public void removeTrigger() throws Exception {
        JobDetail job = getJobDetail();
        CronTriggerImpl trigger1 = getCronTrigger("trigger1", "triggerGroup", job.getKey());
        trigger1.getJobDataMap().put("foo", "bar");
        CronTriggerImpl trigger2 = getCronTrigger("trigger2", "triggerGroup", job.getKey());

        jobStore.storeJob(job, false);
        jobStore.storeTrigger(trigger1, false);
        jobStore.storeTrigger(trigger2, false);

        jobStore.removeTrigger(trigger1.getKey());

        // ensure that the trigger was removed, but the job was not
        assertThat(jobStore.retrieveTrigger(trigger1.getKey()), nullValue());
        assertThat(jobStore.retrieveJob(job.getKey()), not(nullValue()));

        // remove the second trigger
        jobStore.removeTrigger(trigger2.getKey());

        //  ensure that both the trigger and job were removed
        assertThat(jobStore.retrieveTrigger(trigger2.getKey()), nullValue());
        assertThat(jobStore.retrieveJob(job.getKey()), nullValue());
        MatcherAssert.assertThat(jedis.exists(schema.triggerDataMapHashKey(trigger1.getKey())), equalTo(false));
    }

    @Test
    public void aReplacedTriggerKeepsNoneOfTheOldTriggersData() throws Exception {
        JobDetail job = getJobDetail();
        CronTriggerImpl oldTrigger = getCronTrigger("trigger1", "triggerGroup", job.getKey());
        oldTrigger.getJobDataMap().put("old", "value");
        storeJobAndTriggers(job, oldTrigger);

        // Quartz's rescheduleJob() replaces a trigger, often with one of the same key
        CronTriggerImpl newTrigger = getCronTrigger("trigger1", "triggerGroup", job.getKey());
        newTrigger.getJobDataMap().put("new", "value");
        assertTrue(jobStore.replaceTrigger(oldTrigger.getKey(), newTrigger));

        assertEquals(Set.copyOf(newTrigger.getJobDataMap().keySet()), Set.copyOf(jobStore.retrieveTrigger(newTrigger.getKey()).getJobDataMap().keySet()));
    }

    @Test
    public void aStoredReplacementKeepsNoneOfTheOldTriggersData() throws Exception {
        JobDetail job = getJobDetail();
        CronTriggerImpl oldTrigger = getCronTrigger("trigger1", "triggerGroup", job.getKey());
        oldTrigger.getJobDataMap().put("old", "value");
        storeJobAndTriggers(job, oldTrigger);

        CronTriggerImpl newTrigger = getCronTrigger("trigger1", "triggerGroup", job.getKey());
        newTrigger.getJobDataMap().put("new", "value");
        jobStore.storeTrigger(newTrigger, true);

        assertEquals(Set.copyOf(newTrigger.getJobDataMap().keySet()), Set.copyOf(jobStore.retrieveTrigger(newTrigger.getKey()).getJobDataMap().keySet()));
    }

    @Test
    public void aStoredReplacementKeepsNoneOfTheOldTriggersFields() throws Exception {
        JobDetail job = getJobDetail();
        CronTriggerImpl oldTrigger = getCronTrigger("trigger1", "triggerGroup", job.getKey());
        oldTrigger.setEndTime(new Date(System.currentTimeMillis() + 86_400_000L));
        assertThat(oldTrigger.getCalendarName(), notNullValue());
        assertThat(oldTrigger.getDescription(), notNullValue());
        storeJobAndTriggers(job, oldTrigger);

        CronTriggerImpl newTrigger = getCronTrigger("trigger1", "triggerGroup", job.getKey());
        newTrigger.setCalendarName(null);
        newTrigger.setDescription(null);
        jobStore.storeTrigger(newTrigger, true);

        OperableTrigger stored = jobStore.retrieveTrigger(newTrigger.getKey());
        assertThat(stored.getCalendarName(), nullValue());
        assertThat(stored.getEndTime(), nullValue());
        assertThat(stored.getDescription(), nullValue());
        assertThat(jobStore.getTriggerGroupNames(), containsInAnyOrder("triggerGroup"));
    }

    @Test
    public void aStoredReplacementForAnotherJobLeavesTheOldJob() throws Exception {
        JobDetail oldJob = getJobDetail("oldJob", "jobGroup");
        JobDetail newJob = getJobDetail("newJob", "jobGroup");
        CronTriggerImpl oldTrigger = getCronTrigger("trigger1", "triggerGroup", oldJob.getKey());
        storeJobAndTriggers(oldJob, oldTrigger);
        jobStore.storeJob(newJob, false);

        CronTriggerImpl newTrigger = getCronTrigger("trigger1", "triggerGroup", newJob.getKey());
        jobStore.storeTrigger(newTrigger, true);

        assertThat(jobStore.getTriggersForJob(oldJob.getKey()), hasSize(0));
        assertThat(jobStore.getTriggersForJob(newJob.getKey()), hasSize(1));
        // as in Quartz's own stores, the old job stays, though it isn't durable and has no triggers left
        assertThat(jobStore.retrieveJob(oldJob.getKey()), notNullValue());
        assertTrue(jobStore.removeJob(oldJob.getKey()));
        assertThat(jobStore.retrieveTrigger(newTrigger.getKey()).getJobKey(), equalTo(newJob.getKey()));
    }

    @Test
    public void aStoredReplacementInAPausedGroupIsPaused() throws Exception {
        JobDetail job = getJobDetail();
        CronTriggerImpl oldTrigger = getCronTrigger("trigger1", "triggerGroup", job.getKey());
        storeJobAndTriggers(job, oldTrigger);
        jobStore.pauseTriggers(GroupMatcher.triggerGroupEquals("triggerGroup"));

        jobStore.storeTrigger(getCronTrigger("trigger1", "triggerGroup", job.getKey()), true);

        assertThat(jobStore.getTriggerState(oldTrigger.getKey()), equalTo(Trigger.TriggerState.PAUSED));
        assertThat(jobStore.getPausedTriggerGroups(), containsInAnyOrder("triggerGroup"));
    }

    @Test
    public void aStoredReplacementWithoutDataDropsTheOldTriggersData() throws Exception {
        JobDetail job = getJobDetail();
        CronTriggerImpl oldTrigger = getCronTrigger("trigger1", "triggerGroup", job.getKey());
        storeJobAndTriggers(job, oldTrigger);

        // As Scheduler.scheduleJob(job, triggers, true) does
        CronTriggerImpl newTrigger = getCronTrigger("trigger1", "triggerGroup", job.getKey());
        newTrigger.setJobDataMap(new JobDataMap());
        jobStore.storeJobsAndTriggers(Map.of(job, Set.of(newTrigger)), true);

        assertTrue(jobStore.retrieveTrigger(newTrigger.getKey()).getJobDataMap().isEmpty());
        assertThat(jedis.exists(schema.triggerDataMapHashKey(newTrigger.getKey())), equalTo(false));
    }

    @Test
    public void getTriggersForJob() throws Exception {
        JobDetail job = getJobDetail();
        CronTriggerImpl trigger1 = getCronTrigger("trigger1", "triggerGroup", job.getKey());
        CronTriggerImpl trigger2 = getCronTrigger("trigger2", "triggerGroup", job.getKey());

        jobStore.storeJob(job, false);
        jobStore.storeTrigger(trigger1, false);
        jobStore.storeTrigger(trigger2, false);

        List<OperableTrigger> triggers = jobStore.getTriggersForJob(job.getKey());
        assertThat(triggers, hasSize(2));
    }

    @Test
    public void getNumberOfTriggers() throws Exception {
        JobDetail job = getJobDetail();
        jobStore.storeTrigger(getCronTrigger("trigger1", "group1", job.getKey()), false);
        jobStore.storeTrigger(getCronTrigger("trigger2", "group1", job.getKey()), false);
        jobStore.storeTrigger(getCronTrigger("trigger3", "group2", job.getKey()), false);
        jobStore.storeTrigger(getCronTrigger("trigger4", "group3", job.getKey()), false);

        int numberOfTriggers = jobStore.getNumberOfTriggers();

        assertEquals(4, numberOfTriggers);
    }

    @Test
    public void getTriggerKeys() throws Exception {
        JobDetail job = getJobDetail();
        jobStore.storeTrigger(getCronTrigger("trigger1", "group1", job.getKey()), false);
        jobStore.storeTrigger(getCronTrigger("trigger2", "group1", job.getKey()), false);
        jobStore.storeTrigger(getCronTrigger("trigger3", "group2", job.getKey()), false);
        jobStore.storeTrigger(getCronTrigger("trigger4", "group3", job.getKey()), false);

        Set<TriggerKey> triggerKeys = jobStore.getTriggerKeys(GroupMatcher.triggerGroupEquals("group1"));

        assertThat(triggerKeys, hasSize(2));
        assertThat(triggerKeys, containsInAnyOrder(new TriggerKey("trigger2", "group1"), new TriggerKey("trigger1", "group1")));

        jobStore.storeTrigger(getCronTrigger("trigger4", "triggergroup1", job.getKey()), false);

        triggerKeys = jobStore.getTriggerKeys(GroupMatcher.triggerGroupContains("group"));

        assertThat(triggerKeys, hasSize(5));

        triggerKeys = jobStore.getTriggerKeys(GroupMatcher.triggerGroupEndsWith("1"));

        assertThat(triggerKeys, hasSize(3));
        assertThat(triggerKeys, containsInAnyOrder(new TriggerKey("trigger2", "group1"),
                new TriggerKey("trigger1", "group1"), new TriggerKey("trigger4", "triggergroup1")));

        triggerKeys = jobStore.getTriggerKeys(GroupMatcher.triggerGroupStartsWith("trig"));

        assertThat(triggerKeys, hasSize(1));
        assertThat(triggerKeys, containsInAnyOrder(new TriggerKey("trigger4", "triggergroup1")));
    }

    @Test
    public void getTriggerGroupNames() throws Exception {
        List<String> triggerGroupNames = jobStore.getTriggerGroupNames();

        assertThat(triggerGroupNames, not(nullValue()));
        assertThat(triggerGroupNames, hasSize(0));

        JobDetail job = getJobDetail();
        jobStore.storeTrigger(getCronTrigger("trigger1", "group1", job.getKey()), false);
        jobStore.storeTrigger(getCronTrigger("trigger2", "group1", job.getKey()), false);
        jobStore.storeTrigger(getCronTrigger("trigger3", "group2", job.getKey()), false);
        jobStore.storeTrigger(getCronTrigger("trigger4", "group3", job.getKey()), false);

        triggerGroupNames = jobStore.getTriggerGroupNames();

        assertThat(triggerGroupNames, hasSize(3));
        assertThat(triggerGroupNames, containsInAnyOrder("group3", "group2", "group1"));
    }

    @Test
    public void getTriggerState() throws Exception {
        // attempt to retrieve the state of a non-existent trigger
        Trigger.TriggerState state = jobStore.getTriggerState(new TriggerKey("foobar"));
        assertEquals(Trigger.TriggerState.NONE, state);

        // store a trigger
        JobDetail job = getJobDetail();
        CronTriggerImpl cronTrigger = getCronTrigger("trigger1", "group1", job.getKey());
        jobStore.storeTrigger(cronTrigger, false);

        // the newly-stored trigger's state should be NONE
        state = jobStore.getTriggerState(cronTrigger.getKey());
        assertEquals(Trigger.TriggerState.NORMAL, state);

        // set the trigger's state
        setTriggerState(RedisTriggerState.WAITING, 500, cronTrigger.getKey());

        // the trigger's state should now be NORMAL
        state = jobStore.getTriggerState(cronTrigger.getKey());
        assertEquals(Trigger.TriggerState.NORMAL, state);
    }

    @Test
    public void pauseTrigger() throws Exception {
        // store a trigger
        JobDetail job = getJobDetail();
        CronTriggerImpl cronTrigger = getCronTrigger("trigger1", "group1", job.getKey());
        cronTrigger.setNextFireTime(new Date(System.currentTimeMillis()));
        jobStore.storeTrigger(cronTrigger, false);

        // set the trigger's state to COMPLETED
        setTriggerState(RedisTriggerState.COMPLETED, 500, cronTrigger.getKey());
        jobStore.pauseTrigger(cronTrigger.getKey());

        // trigger's state should not have changed
        assertEquals(Trigger.TriggerState.COMPLETE, jobStore.getTriggerState(cronTrigger.getKey()));

        // set the trigger's state to BLOCKED
        setTriggerState(RedisTriggerState.BLOCKED, 500, cronTrigger.getKey());
        jobStore.pauseTrigger(cronTrigger.getKey());

        // trigger's state should be PAUSED
        assertEquals(Trigger.TriggerState.PAUSED, jobStore.getTriggerState(cronTrigger.getKey()));

        // set the trigger's state to ACQUIRED
        setTriggerState(RedisTriggerState.ACQUIRED, 500, cronTrigger.getKey());
        jobStore.pauseTrigger(cronTrigger.getKey());

        // trigger's state should be PAUSED
        assertEquals(Trigger.TriggerState.PAUSED, jobStore.getTriggerState(cronTrigger.getKey()));
    }

    @Test
    public void pauseTriggersEquals() throws Exception {
        // store triggers
        JobDetail job = getJobDetail();
        jobStore.storeTrigger(getCronTrigger("trigger1", "group1", job.getKey()), false);
        jobStore.storeTrigger(getCronTrigger("trigger2", "group1", job.getKey()), false);
        jobStore.storeTrigger(getCronTrigger("trigger3", "group2", job.getKey()), false);
        jobStore.storeTrigger(getCronTrigger("trigger4", "group3", job.getKey()), false);

        // pause triggers
        Collection<String> pausedGroups = jobStore.pauseTriggers(GroupMatcher.triggerGroupEquals("group1"));

        assertThat(pausedGroups, hasSize(1));
        assertThat(pausedGroups, containsInAnyOrder("group1"));

        // ensure that the triggers were actually paused
        assertEquals(Trigger.TriggerState.PAUSED, jobStore.getTriggerState(new TriggerKey("trigger1", "group1")));
        assertEquals(Trigger.TriggerState.PAUSED, jobStore.getTriggerState(new TriggerKey("trigger2", "group1")));
    }

    @Test
    public void pauseTriggersStartsWith() throws Exception {
        JobDetail job = getJobDetail();
        CronTriggerImpl trigger1 = getCronTrigger("trigger1", "group1", job.getKey());
        CronTriggerImpl trigger2 = getCronTrigger("trigger1", "group2", job.getKey());
        CronTriggerImpl trigger3 = getCronTrigger("trigger1", "foogroup1", job.getKey());
        storeJobAndTriggers(job, trigger1, trigger2, trigger3);

        Collection<String> pausedTriggerGroups = jobStore.pauseTriggers(GroupMatcher.triggerGroupStartsWith("group"));

        assertThat(pausedTriggerGroups, hasSize(2));
        assertThat(pausedTriggerGroups, containsInAnyOrder("group1", "group2"));
        assertThat(jobStore.getPausedTriggerGroups(), containsInAnyOrder("group1", "group2"));

        assertEquals(Trigger.TriggerState.PAUSED, jobStore.getTriggerState(trigger1.getKey()));
        assertEquals(Trigger.TriggerState.PAUSED, jobStore.getTriggerState(trigger2.getKey()));
        assertEquals(Trigger.TriggerState.NORMAL, jobStore.getTriggerState(trigger3.getKey()));
    }

    @Test
    public void pauseTriggersEndsWith() throws Exception {
        JobDetail job = getJobDetail();
        CronTriggerImpl trigger1 = getCronTrigger("trigger1", "group1", job.getKey());
        CronTriggerImpl trigger2 = getCronTrigger("trigger1", "group2", job.getKey());
        CronTriggerImpl trigger3 = getCronTrigger("trigger1", "foogroup1", job.getKey());
        storeJobAndTriggers(job, trigger1, trigger2, trigger3);

        Collection<String> pausedGroups = jobStore.pauseTriggers(GroupMatcher.triggerGroupEndsWith("oup1"));

        assertThat(pausedGroups, hasSize(2));
        assertThat(pausedGroups, containsInAnyOrder("group1", "foogroup1"));
        assertThat(jobStore.getPausedTriggerGroups(), containsInAnyOrder("group1", "foogroup1"));

        assertEquals(Trigger.TriggerState.PAUSED, jobStore.getTriggerState(trigger1.getKey()));
        assertEquals(Trigger.TriggerState.NORMAL, jobStore.getTriggerState(trigger2.getKey()));
        assertEquals(Trigger.TriggerState.PAUSED, jobStore.getTriggerState(trigger3.getKey()));
    }

    @Test
    public void resumeTrigger() throws Exception {
        // create and store a job and trigger
        JobDetail job = getJobDetail();
        jobStore.storeJob(job, false);
        CronTriggerImpl trigger = getCronTrigger("trigger1", "group1", job.getKey());
        trigger.computeFirstFireTime(new WeeklyCalendar());
        jobStore.storeTrigger(trigger, false);

        // pause the trigger
        jobStore.pauseTrigger(trigger.getKey());
        assertEquals(Trigger.TriggerState.PAUSED, jobStore.getTriggerState(trigger.getKey()));

        // resume the trigger
        jobStore.resumeTrigger(trigger.getKey());
        // the trigger state should now be NORMAL
        assertEquals(Trigger.TriggerState.NORMAL, jobStore.getTriggerState(trigger.getKey()));

        // attempt to resume the trigger, again
        jobStore.resumeTrigger(trigger.getKey());
        // the trigger state should not have changed
        assertEquals(Trigger.TriggerState.NORMAL, jobStore.getTriggerState(trigger.getKey()));
    }

    @Test
    public void resumeTriggersEquals() throws Exception {
        // store triggers and job
        JobDetail job = getJobDetail();
        CronTriggerImpl trigger1 = getCronTrigger("trigger1", "group1", job.getKey());
        CronTriggerImpl trigger2 = getCronTrigger("trigger2", "group1", job.getKey());
        CronTriggerImpl trigger3 = getCronTrigger("trigger3", "group2", job.getKey());
        CronTriggerImpl trigger4 = getCronTrigger("trigger4", "group3", job.getKey());
        storeJobAndTriggers(job, trigger1, trigger2, trigger3, trigger4);

        // pause triggers
        Collection<String> pausedGroups = jobStore.pauseTriggers(GroupMatcher.triggerGroupEquals("group1"));

        assertThat(pausedGroups, hasSize(1));
        assertThat(pausedGroups, containsInAnyOrder("group1"));

        // ensure that the triggers were actually paused
        assertEquals(Trigger.TriggerState.PAUSED, jobStore.getTriggerState(new TriggerKey("trigger1", "group1")));
        assertEquals(Trigger.TriggerState.PAUSED, jobStore.getTriggerState(new TriggerKey("trigger2", "group1")));

        // resume triggers
        Collection<String> resumedGroups = jobStore.resumeTriggers(GroupMatcher.triggerGroupEquals("group1"));

        assertThat(resumedGroups, hasSize(1));
        assertThat(resumedGroups, containsInAnyOrder("group1"));
        assertThat(jobStore.getPausedTriggerGroups(), empty());

        // ensure that the triggers were resumed
        assertEquals(Trigger.TriggerState.NORMAL, jobStore.getTriggerState(new TriggerKey("trigger1", "group1")));
        assertEquals(Trigger.TriggerState.NORMAL, jobStore.getTriggerState(new TriggerKey("trigger2", "group1")));
    }

    @Test
    public void resumeTriggersEndsWith() throws Exception {
        JobDetail job = getJobDetail();
        CronTriggerImpl trigger1 = getCronTrigger("trigger1", "group1", job.getKey());
        CronTriggerImpl trigger2 = getCronTrigger("trigger2", "group1", job.getKey());
        CronTriggerImpl trigger3 = getCronTrigger("trigger3", "group2", job.getKey());
        CronTriggerImpl trigger4 = getCronTrigger("trigger4", "group3", job.getKey());
        storeJobAndTriggers(job, trigger1, trigger2, trigger3, trigger4);

        Collection<String> pausedGroups = jobStore.pauseTriggers(GroupMatcher.triggerGroupEndsWith("1"));

        assertThat(pausedGroups, hasSize(1));
        assertThat(pausedGroups, containsInAnyOrder("group1"));
        assertThat(jobStore.getPausedTriggerGroups(), containsInAnyOrder("group1"));

        // ensure that the triggers were actually paused
        assertEquals(Trigger.TriggerState.PAUSED, jobStore.getTriggerState(trigger1.getKey()));
        assertEquals(Trigger.TriggerState.PAUSED, jobStore.getTriggerState(trigger2.getKey()));

        // resume triggers
        Collection<String> resumedGroups = jobStore.resumeTriggers(GroupMatcher.triggerGroupEndsWith("1"));

        assertThat(resumedGroups, hasSize(1));
        assertThat(resumedGroups, containsInAnyOrder("group1"));
        assertThat(jobStore.getPausedTriggerGroups(), empty());

        // ensure that the triggers were actually resumed
        assertEquals(Trigger.TriggerState.NORMAL, jobStore.getTriggerState(trigger1.getKey()));
        assertEquals(Trigger.TriggerState.NORMAL, jobStore.getTriggerState(trigger2.getKey()));
    }

    @Test
    public void resumeTriggersStartsWith() throws Exception {
        JobDetail job = getJobDetail();
        CronTriggerImpl trigger1 = getCronTrigger("trigger1", "mygroup1", job.getKey());
        CronTriggerImpl trigger2 = getCronTrigger("trigger2", "group1", job.getKey());
        CronTriggerImpl trigger3 = getCronTrigger("trigger3", "group2", job.getKey());
        CronTriggerImpl trigger4 = getCronTrigger("trigger4", "group3", job.getKey());
        storeJobAndTriggers(job, trigger1, trigger2, trigger3, trigger4);

        Collection<String> pausedGroups = jobStore.pauseTriggers(GroupMatcher.triggerGroupStartsWith("my"));

        assertThat(pausedGroups, hasSize(1));
        assertThat(pausedGroups, containsInAnyOrder("mygroup1"));
        assertThat(jobStore.getPausedTriggerGroups(), containsInAnyOrder("mygroup1"));

        // ensure that the triggers were actually paused
        assertEquals(Trigger.TriggerState.PAUSED, jobStore.getTriggerState(trigger1.getKey()));

        // resume triggers
        Collection<String> resumedGroups = jobStore.resumeTriggers(GroupMatcher.triggerGroupStartsWith("my"));

        assertThat(resumedGroups, hasSize(1));
        assertThat(resumedGroups, containsInAnyOrder("mygroup1"));
        assertThat(jobStore.getPausedTriggerGroups(), empty());

        // ensure that the triggers were actually resumed
        assertEquals(Trigger.TriggerState.NORMAL, jobStore.getTriggerState(trigger1.getKey()));
    }

    /**
     * A trigger stored in a group that was paused and then resumed isn't paused.
     */
    @Test
    public void aTriggerStoredInAResumedGroupIsntPaused() throws Exception {
        JobDetail job = getJobDetail();
        storeJobAndTriggers(job, getCronTrigger("trigger1", "group1", job.getKey()));
        jobStore.pauseTriggers(GroupMatcher.triggerGroupEquals("group1"));
        jobStore.resumeTriggers(GroupMatcher.triggerGroupEquals("group1"));

        CronTriggerImpl trigger2 = getCronTrigger("trigger2", "group1", job.getKey());
        jobStore.storeTrigger(trigger2, false);

        assertEquals(Trigger.TriggerState.NORMAL, jobStore.getTriggerState(trigger2.getKey()));
    }

    /**
     * A group paused by a matcher other than equals is paused, so a trigger stored in it later is paused too.
     */
    @Test
    public void aTriggerStoredInAGroupPausedByAMatcherIsPaused() throws Exception {
        JobDetail job = getJobDetail();
        storeJobAndTriggers(job, getCronTrigger("trigger1", "group1", job.getKey()));
        jobStore.pauseTriggers(GroupMatcher.triggerGroupStartsWith("group"));

        CronTriggerImpl trigger2 = getCronTrigger("trigger2", "group1", job.getKey());
        jobStore.storeTrigger(trigger2, false);

        assertEquals(Trigger.TriggerState.PAUSED, jobStore.getTriggerState(trigger2.getKey()));
    }

    /**
     * A group paused while it has no triggers is resumed by a matcher other than equals that matches it.
     */
    @Test
    public void aGroupPausedWhileEmptyIsResumedByAMatcher() throws Exception {
        jobStore.pauseTriggers(GroupMatcher.triggerGroupEquals("emptyGroup"));
        assertThat(jobStore.getPausedTriggerGroups(), containsInAnyOrder("emptyGroup"));

        jobStore.resumeTriggers(GroupMatcher.triggerGroupStartsWith("empty"));

        assertThat(jobStore.getPausedTriggerGroups(), empty());
        JobDetail job = getJobDetail();
        CronTriggerImpl trigger = getCronTrigger("trigger1", "emptyGroup", job.getKey());
        storeJobAndTriggers(job, trigger);
        assertEquals(Trigger.TriggerState.NORMAL, jobStore.getTriggerState(trigger.getKey()));
    }

    /**
     * resumeAll() leaves no group paused, even one paused while it had no triggers.
     */
    @Test
    public void resumeAllResumesAGroupPausedWhileEmpty() throws Exception {
        JobDetail job = getJobDetail();
        storeJobAndTriggers(job, getCronTrigger("trigger1", "group1", job.getKey()));
        jobStore.pauseTriggers(GroupMatcher.triggerGroupEquals("group1"));
        jobStore.pauseTriggers(GroupMatcher.triggerGroupEquals("emptyGroup"));
        assertThat(jobStore.getPausedTriggerGroups(), containsInAnyOrder("group1", "emptyGroup"));

        jobStore.resumeAll();

        assertThat(jobStore.getPausedTriggerGroups(), empty());
    }

    @Test
    public void getPausedTriggerGroups() throws Exception {
        // store triggers
        JobDetail job = getJobDetail();
        jobStore.storeTrigger(getCronTrigger("trigger1", "group1", job.getKey()), false);
        jobStore.storeTrigger(getCronTrigger("trigger2", "group1", job.getKey()), false);
        jobStore.storeTrigger(getCronTrigger("trigger3", "group2", job.getKey()), false);
        jobStore.storeTrigger(getCronTrigger("trigger4", "group3", job.getKey()), false);

        // pause triggers
        Collection<String> pausedGroups = jobStore.pauseTriggers(GroupMatcher.triggerGroupEquals("group1"));
        pausedGroups.addAll(jobStore.pauseTriggers(GroupMatcher.triggerGroupEquals("group3")));

        assertThat(pausedGroups, hasSize(2));
        assertThat(pausedGroups, containsInAnyOrder("group3", "group1"));

        // retrieve paused trigger groups
        Set<String> pausedTriggerGroups = jobStore.getPausedTriggerGroups();
        assertThat(pausedTriggerGroups, hasSize(2));
        assertThat(pausedTriggerGroups, containsInAnyOrder("group1", "group3"));
    }

    @Test
    public void pauseAndResumeAll() throws Exception {
        // store some jobs with triggers
        Map<JobDetail, Set<? extends Trigger>> jobsAndTriggers = getJobsAndTriggers(2, 2, 2, 2);
        jobStore.storeJobsAndTriggers(jobsAndTriggers, false);

        // ensure that all triggers are in the NORMAL state
        for (Map.Entry<JobDetail, Set<? extends Trigger>> jobDetailSetEntry : jobsAndTriggers.entrySet()) {
            for (Trigger trigger : jobDetailSetEntry.getValue()) {
                assertEquals(Trigger.TriggerState.NORMAL, jobStore.getTriggerState(trigger.getKey()));
            }
        }

        jobStore.pauseAll();

        // ensure that all triggers were paused
        for (Map.Entry<JobDetail, Set<? extends Trigger>> jobDetailSetEntry : jobsAndTriggers.entrySet()) {
            for (Trigger trigger : jobDetailSetEntry.getValue()) {
                assertEquals(Trigger.TriggerState.PAUSED, jobStore.getTriggerState(trigger.getKey()));
            }
        }

        // resume all triggers
        jobStore.resumeAll();
        assertThat(jobStore.getPausedTriggerGroups(), empty());

        // ensure that all triggers are again in the NORMAL state
        for (Map.Entry<JobDetail, Set<? extends Trigger>> jobDetailSetEntry : jobsAndTriggers.entrySet()) {
            for (Trigger trigger : jobDetailSetEntry.getValue()) {
                assertEquals(Trigger.TriggerState.NORMAL, jobStore.getTriggerState(trigger.getKey()));
            }
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void triggersFired() throws Exception {
        // store some jobs with triggers
        Map<JobDetail, Set<? extends Trigger>> jobsAndTriggers = getJobsAndTriggers(2, 2, 2, 2, "* * * * * ?");

        // disallow concurrent execution for one of the jobs
        Map.Entry<JobDetail, Set<? extends Trigger>> firstEntry = jobsAndTriggers.entrySet().iterator().next();
        JobDetail nonConcurrentKey = firstEntry.getKey().getJobBuilder().ofType(TestJobNonConcurrent.class).build();
        Set<? extends Trigger> nonConcurrentTriggers = firstEntry.getValue();
        jobsAndTriggers.remove(firstEntry.getKey());
        jobsAndTriggers.put(nonConcurrentKey, nonConcurrentTriggers);

        jobStore.storeCalendar("testCalendar", new WeeklyCalendar(), false, true);
        jobStore.storeJobsAndTriggers(jobsAndTriggers, false);

        List<OperableTrigger> acquiredTriggers = jobStore.acquireNextTriggers(System.currentTimeMillis() - 1000, 500, 4000);
        assertThat(acquiredTriggers, hasSize(13));

        int lockedTriggers = 0;
        // ensure that all triggers are in the NORMAL state and have been ACQUIRED
        for (Map.Entry<JobDetail, Set<? extends Trigger>> jobDetailSetEntry : jobsAndTriggers.entrySet()) {
            for (Trigger trigger : jobDetailSetEntry.getValue()) {
                assertEquals(Trigger.TriggerState.NORMAL, jobStore.getTriggerState(trigger.getKey()));
                String triggerHashKey = schema.triggerHashKey(trigger.getKey());
                if (jobDetailSetEntry.getKey().isConcurrentExecutionDisallowed()) {
                    if (jedis.zscore(schema.triggerStateKey(RedisTriggerState.ACQUIRED), triggerHashKey) != null) {
                        assertThat("acquired trigger should be locked", jedis.get(schema.triggerLockKey(schema.triggerKey(triggerHashKey))), notNullValue());
                        lockedTriggers++;
                    } else {
                        assertThat("non-acquired trigger should not be locked", jedis.get(schema.triggerLockKey(schema.triggerKey(triggerHashKey))), nullValue());
                    }
                } else {
                    assertThat(jedis.zscore(schema.triggerStateKey(RedisTriggerState.ACQUIRED), triggerHashKey), not(nullValue()));
                }
            }
        }

        assertThat(lockedTriggers, equalTo(1));

        Set<? extends OperableTrigger> triggers = (Set<? extends  OperableTrigger>) new ArrayList<>(jobsAndTriggers.entrySet()).get(0).getValue();
        List<TriggerFiredResult> triggerFiredResults = jobStore.triggersFired(new ArrayList<>(triggers));
        assertThat("exactly one trigger fired for job with concurrent execution disallowed", triggerFiredResults, hasSize(1));

        triggers = (Set<? extends  OperableTrigger>) new ArrayList<>(jobsAndTriggers.entrySet()).get(1).getValue();
        triggerFiredResults = jobStore.triggersFired(new ArrayList<>(triggers));
        assertThat("all triggers fired for job with concurrent execution allowed", triggerFiredResults, hasSize(4));
    }

    @Test
    public void replaceTrigger() throws Exception {
        assertFalse(jobStore.replaceTrigger(TriggerKey.triggerKey("foo", "bar"), getCronTrigger()));

        // store triggers and job
        JobDetail job = getJobDetail();
        CronTriggerImpl trigger1 = getCronTrigger("trigger1", "group1", job.getKey());
        CronTriggerImpl trigger2 = getCronTrigger("trigger2", "group1", job.getKey());
        storeJobAndTriggers(job, trigger1, trigger2);

        CronTriggerImpl newTrigger = getCronTrigger("newTrigger", "group1", job.getKey());

        assertTrue(jobStore.replaceTrigger(trigger1.getKey(), newTrigger));

        // ensure that the proper trigger was replaced
        assertThat(jobStore.retrieveTrigger(trigger1.getKey()), nullValue());

        List<OperableTrigger> jobTriggers = jobStore.getTriggersForJob(job.getKey());

        assertThat(jobTriggers, hasSize(2));
        List<TriggerKey> jobTriggerKeys = new ArrayList<>(jobTriggers.size());
        for (OperableTrigger jobTrigger : jobTriggers) {
            jobTriggerKeys.add(jobTrigger.getKey());
        }

        assertThat(jobTriggerKeys, containsInAnyOrder(trigger2.getKey(), newTrigger.getKey()));
    }

    @Test
    public void replaceTriggerSingleTriggerNonDurableJob() throws Exception {
        // store trigger and job
        JobDetail job = getJobDetail();
        CronTriggerImpl trigger1 = getCronTrigger("trigger1", "group1", job.getKey());
        storeJobAndTriggers(job, trigger1);

        CronTriggerImpl newTrigger = getCronTrigger("newTrigger", "group1", job.getKey());

        assertTrue(jobStore.replaceTrigger(trigger1.getKey(), newTrigger));

        // ensure that the proper trigger was replaced
        assertThat(jobStore.retrieveTrigger(trigger1.getKey()), nullValue());

        List<OperableTrigger> jobTriggers = jobStore.getTriggersForJob(job.getKey());

        assertThat(jobTriggers, hasSize(1));

        // ensure that the job still exists
        assertThat(jobStore.retrieveJob(job.getKey()), not(nullValue()));
    }

    @Test
    public void replaceTriggerWithDifferentJob() throws Exception {
        // store triggers and job
        JobDetail job = getJobDetail();
        jobStore.storeJob(job, false);
        CronTriggerImpl trigger1 = getCronTrigger("trigger1", "group1", job.getKey());
        jobStore.storeTrigger(trigger1, false);
        CronTriggerImpl trigger2 = getCronTrigger("trigger2", "group1", job.getKey());
        jobStore.storeTrigger(trigger2, false);

        CronTriggerImpl newTrigger = getCronTrigger("newTrigger", "group1", JobKey.jobKey("foo", "bar"));

        assertThrows(JobPersistenceException.class, () -> jobStore.replaceTrigger(trigger1.getKey(), newTrigger));
    }

    @Test
    public void getTriggersByJobAndTriggerGroup() throws Exception {
        JobDetail job1 = getJobDetail("job1", "jobGroup1");
        JobDetail job2 = getJobDetail("job2", "jobGroup2");
        storeJobAndTriggers(job1, getCronTrigger("trigger1", "triggerGroup1", job1.getKey()),
                getCronTrigger("trigger2", "triggerGroup2", job1.getKey()));
        storeJobAndTriggers(job2, getCronTrigger("trigger3", "triggerGroup1", job2.getKey()));

        assertThat(triggerKeys(jobStore.getTriggersByJobAndTriggerGroup(GroupMatcher.jobGroupEquals("jobGroup1"),
                        GroupMatcher.triggerGroupEquals("triggerGroup1"))),
                containsInAnyOrder(TriggerKey.triggerKey("trigger1", "triggerGroup1")));
        assertThat(triggerKeys(jobStore.getTriggersByJobGroup(GroupMatcher.jobGroupEquals("jobGroup1"))),
                containsInAnyOrder(TriggerKey.triggerKey("trigger1", "triggerGroup1"), TriggerKey.triggerKey("trigger2", "triggerGroup2")));
        assertThat(triggerKeys(jobStore.getTriggersByTriggerGroup(GroupMatcher.triggerGroupEquals("triggerGroup1"))),
                containsInAnyOrder(TriggerKey.triggerKey("trigger1", "triggerGroup1"), TriggerKey.triggerKey("trigger3", "triggerGroup1")));
        assertThat(jobStore.getTriggersByJobAndTriggerGroup(GroupMatcher.jobGroupEquals("jobGroup2"),
                GroupMatcher.triggerGroupEquals("triggerGroup2")), hasSize(0));
    }

    @Test
    public void resetTriggerFromErrorState() throws Exception {
        JobDetail job = getJobDetail();
        CronTriggerImpl trigger = getCronTrigger("trigger1", "group1", job.getKey());
        storeJobAndTriggers(job, trigger);
        jobStore.triggeredJobComplete(trigger, job, Trigger.CompletedExecutionInstruction.SET_TRIGGER_ERROR);
        assertEquals(Trigger.TriggerState.ERROR, jobStore.getTriggerState(trigger.getKey()));

        jobStore.resetTriggerFromErrorState(trigger.getKey());

        assertEquals(Trigger.TriggerState.NORMAL, jobStore.getTriggerState(trigger.getKey()));
    }

    @Test
    public void resetTriggerFromErrorStateInPausedGroup() throws Exception {
        JobDetail job = getJobDetail();
        CronTriggerImpl trigger = getCronTrigger("trigger1", "group1", job.getKey());
        storeJobAndTriggers(job, trigger);
        jobStore.pauseTriggers(GroupMatcher.triggerGroupEquals("group1"));
        jobStore.triggeredJobComplete(trigger, job, Trigger.CompletedExecutionInstruction.SET_TRIGGER_ERROR);
        assertEquals(Trigger.TriggerState.ERROR, jobStore.getTriggerState(trigger.getKey()));

        jobStore.resetTriggerFromErrorState(trigger.getKey());

        assertEquals(Trigger.TriggerState.PAUSED, jobStore.getTriggerState(trigger.getKey()));
    }

    @Test
    public void resetTriggerFromErrorStateLeavesOtherStates() throws Exception {
        JobDetail job = getJobDetail();
        CronTriggerImpl trigger = getCronTrigger("trigger1", "group1", job.getKey());
        storeJobAndTriggers(job, trigger);
        jobStore.pauseTrigger(trigger.getKey());

        jobStore.resetTriggerFromErrorState(trigger.getKey());
        jobStore.resetTriggerFromErrorState(TriggerKey.triggerKey("noSuchTrigger", "group1"));

        assertEquals(Trigger.TriggerState.PAUSED, jobStore.getTriggerState(trigger.getKey()));
    }

    @Test
    public void aTriggerWhoseJobCantBeReadIsPutInErrorAndTheRestAcquired() throws Exception {
        JobDetail brokenJob = getJobDetail("brokenJob", "group1");
        CronTriggerImpl brokenTrigger = getCronTrigger("brokenTrigger", "group1", brokenJob.getKey(), "* * * * * ?");
        JobDetail job = getJobDetail("job", "group1");
        CronTriggerImpl trigger = getCronTrigger("trigger", "group1", job.getKey(), "* * * * * ?");
        storeJobAndTriggers(brokenJob, brokenTrigger);
        storeJobAndTriggers(job, trigger);
        jedis.hset(schema.jobHashKey(brokenJob.getKey()), "jobClass", "net.joelinn.quartz.NoSuchJob");

        List<OperableTrigger> acquired = jobStore.acquireNextTriggers(System.currentTimeMillis() + 5000, 10, 0);

        assertThat(triggerKeys(acquired), contains(trigger.getKey()));
        assertEquals(Trigger.TriggerState.ERROR, jobStore.getTriggerState(brokenTrigger.getKey()));
    }

    @Test
    public void aTriggerThatCantBeReadIsPutInErrorAndTheRestAcquired() throws Exception {
        JobDetail job = getJobDetail();
        CronTriggerImpl brokenTrigger = getCronTrigger("brokenTrigger", "group1", job.getKey(), "* * * * * ?");
        CronTriggerImpl trigger = getCronTrigger("trigger", "group1", job.getKey(), "* * * * * ?");
        storeJobAndTriggers(job, brokenTrigger, trigger);
        jedis.hset(schema.triggerHashKey(brokenTrigger.getKey()), "trigger_class", "net.joelinn.quartz.NoSuchTrigger");

        List<OperableTrigger> acquired = jobStore.acquireNextTriggers(System.currentTimeMillis() + 5000, 10, 0);

        assertThat(triggerKeys(acquired), contains(trigger.getKey()));
        assertEquals(Trigger.TriggerState.ERROR, jobStore.getTriggerState(brokenTrigger.getKey()));
    }

    @Test
    public void aTriggerPutInErrorIsAcquiredOnceItsJobIsFixedAndItIsReset() throws Exception {
        JobDetail job = getJobDetail();
        CronTriggerImpl trigger = getCronTrigger("trigger", "group1", job.getKey(), "* * * * * ?");
        storeJobAndTriggers(job, trigger);
        final String jobHashKey = schema.jobHashKey(job.getKey());
        final String jobClass = jedis.hget(jobHashKey, "jobClass");
        jedis.hset(jobHashKey, "jobClass", "net.joelinn.quartz.NoSuchJob");
        assertThat(jobStore.acquireNextTriggers(System.currentTimeMillis() + 5000, 10, 0), hasSize(0));

        jedis.hset(jobHashKey, "jobClass", jobClass);
        jobStore.resetTriggerFromErrorState(trigger.getKey());

        List<OperableTrigger> acquired = jobStore.acquireNextTriggers(System.currentTimeMillis() + 5000, 10, 0);
        assertThat(triggerKeys(acquired), contains(trigger.getKey()));
    }

    private static List<TriggerKey> triggerKeys(List<OperableTrigger> triggers) {
        return triggers.stream().map(Trigger::getKey).toList();
    }

    /**
     * Sets a trigger's state as the store's own storage does for the server in use.
     */
    private void setTriggerState(final RedisTriggerState state, final double score, final TriggerKey triggerKey) throws JobPersistenceException {
        final RedisStorage storage = new RedisStorage(new RedisJobStoreSchema(), new ObjectMapper(),
                mock(SchedulerSignaler.class), "scheduler1", 2000);
        final String triggerHashKey = schema.triggerHashKey(triggerKey);
        if (mode == TestRedisServer.Mode.CLUSTER) {
            try (RedisClusterClient cluster = RedisClusterClient.builder()
                    .nodes(Set.of(new HostAndPort(host, port))).build()) {
                storage.setTriggerState(state, score, triggerHashKey, cluster);
            }
        } else {
            storage.setTriggerState(state, score, triggerHashKey, jedis);
        }
    }
}
