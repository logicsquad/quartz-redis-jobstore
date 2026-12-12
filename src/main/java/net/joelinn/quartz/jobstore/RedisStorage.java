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
package net.joelinn.quartz.jobstore;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.quartz.Calendar;
import org.quartz.*;
import org.quartz.impl.matchers.GroupMatcher;
import org.quartz.impl.matchers.StringMatcher;
import org.quartz.spi.OperableTrigger;
import org.quartz.spi.SchedulerSignaler;
import org.quartz.spi.TriggerFiredBundle;
import org.quartz.spi.TriggerFiredResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.AbstractPipeline;
import redis.clients.jedis.AbstractTransaction;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisCluster;
import redis.clients.jedis.RedisClusterClient;
import redis.clients.jedis.Response;
import redis.clients.jedis.UnifiedJedis;
import redis.clients.jedis.commands.JedisCommands;

import java.util.*;

/**
 * Keeps the store's jobs, triggers and calendars in Redis: in a single node, reached directly or through Sentinel, or
 * in a cluster. On a single node, commands that don't wait on each other's replies are sent together in a pipeline, and
 * a trigger's state is set in a transaction. A cluster's client sends each command on its own, and can't run a
 * transaction across the keys of a trigger's states, which are in different slots.
 * <p>
 * Joe Linn
 * 8/22/2015
 */
public class RedisStorage extends AbstractRedisStorage<JedisCommands> {
    private static final Logger logger = LoggerFactory.getLogger(RedisStorage.class);

    /**
     * Creates storage that keeps the store's jobs, triggers and calendars in Redis: in a single node, reached directly
     * or through Sentinel, or in a cluster.
     * @param redisSchema the schema, which gives the store's keys
     * @param mapper converts jobs, triggers and calendars to and from their stored form
     * @param signaler tells the scheduler of misfires, and of triggers that will fire no more
     * @param schedulerInstanceId the scheduler's instance id
     * @param lockTimeout how long, in milliseconds, the store's lock lasts if it isn't released
     */
    public RedisStorage(RedisJobStoreSchema redisSchema, ObjectMapper mapper, SchedulerSignaler signaler, String schedulerInstanceId, int lockTimeout) {
        super(redisSchema, mapper, signaler, schedulerInstanceId, lockTimeout);
    }

    /**
     * Starts a batch of commands: a pipeline on a single node, and on a cluster, commands sent as they're given. A
     * cluster's pipeline doesn't follow a slot that moves, as its client does for a command sent on its own, and reads
     * from several nodes on threads that it starts for each pipeline.
     * @param jedis a connection, or a client that lends one for each command
     * @return the batch, which sends its commands and reads their replies when it's closed
     */
    private static Batch batch(JedisCommands jedis) {
        if (jedis instanceof Jedis) {
            return new PipelinedBatch(((Jedis) jedis).pipelined());
        }
        if (jedis instanceof UnifiedJedis && !isCluster(jedis)) {
            return new PipelinedBatch(((UnifiedJedis) jedis).pipelined());
        }
        return new DirectBatch(jedis);
    }

    // jedis deprecates JedisCluster in favour of RedisClusterClient, and the store still takes one until 3.0
    @SuppressWarnings("deprecation")
    private static boolean isCluster(JedisCommands jedis) {
        return jedis instanceof RedisClusterClient || jedis instanceof JedisCluster;
    }


    /**
     * Remove the given job from Redis
     * @param jobKey the job to be removed
     * @param jedis a thread-safe Redis connection
     * @return true if the job was removed; false if it did not exist
     */
    @Override
    public boolean removeJob(JobKey jobKey, JedisCommands jedis) throws JobPersistenceException {
        final String jobHashKey = redisSchema.jobHashKey(jobKey);
        final String jobBlockedKey = redisSchema.jobBlockedKey(jobKey);
        final String jobDataMapHashKey = redisSchema.jobDataMapHashKey(jobKey);
        final String jobGroupSetKey = redisSchema.jobGroupSetKey(jobKey);
        final String jobTriggerSetKey = redisSchema.jobTriggersSetKey(jobKey);

        final Response<Long> delJobHashKeyResponse;
        final Response<Set<String>> jobTriggerSetResponse;
        final Response<Long> jobGroupSetSizeResponse;
        try (Batch pipe = batch(jedis)) {
            // remove the job and any associated data
            delJobHashKeyResponse = pipe.del(jobHashKey);
            // remove the blocked job key
            pipe.del(jobBlockedKey);
            // remove the job's data map
            pipe.del(jobDataMapHashKey);
            // remove the job from the set of all jobs
            pipe.srem(redisSchema.jobsSet(), jobHashKey);
            // remove the job from the set of blocked jobs
            pipe.srem(redisSchema.blockedJobsSet(), jobHashKey);
            // remove the job from its group
            pipe.srem(jobGroupSetKey, jobHashKey);
            // retrieve the keys for all triggers associated with this job, then delete that set
            jobTriggerSetResponse = pipe.smembers(jobTriggerSetKey);
            pipe.del(jobTriggerSetKey);
            jobGroupSetSizeResponse = pipe.scard(jobGroupSetKey);
        }
        if(jobGroupSetSizeResponse.get() == 0){
            // The group now contains no jobs. Remove it from the set of all job groups.
            jedis.srem(redisSchema.jobGroupsSet(), jobGroupSetKey);
        }

        // remove all triggers associated with this job
        removeTriggersOfJob(jobKey, jobTriggerSetResponse.get(), jedis);

        return delJobHashKeyResponse.get() == 1;
    }

    /**
     * Remove (delete) the <code>{@link org.quartz.Trigger}</code> with the given key.
     * @param triggerKey the key of the trigger to be removed
     * @param removeNonDurableJob if true, the job associated with the given trigger will be removed if it is non-durable
     *                            and has no other triggers
     * @param jedis a thread-safe Redis connection
     * @return true if the trigger was found and removed
     */
    @Override
    protected boolean removeTrigger(TriggerKey triggerKey, boolean removeNonDurableJob, JedisCommands jedis) throws JobPersistenceException {
        final String triggerHashKey = redisSchema.triggerHashKey(triggerKey);
        final String triggerGroupSetKey = redisSchema.triggerGroupSetKey(triggerKey);

        if(!jedis.exists(triggerHashKey)){
            return false;
        }

        OperableTrigger trigger = retrieveTrigger(triggerKey, jedis);

        final String jobHashKey = redisSchema.jobHashKey(trigger.getJobKey());
        final String jobTriggerSetKey = redisSchema.jobTriggersSetKey(trigger.getJobKey());

        try (Batch pipe = batch(jedis)) {
            // remove the trigger from the set of all triggers
            pipe.srem(redisSchema.triggersSet(), triggerHashKey);
            // remove the trigger from its trigger group set
            pipe.srem(triggerGroupSetKey, triggerHashKey);
            // remove the trigger from the associated job's trigger set
            pipe.srem(jobTriggerSetKey, triggerHashKey);
        }

        if(jedis.scard(triggerGroupSetKey) == 0){
            // The trigger group set is empty. Remove the trigger group from the set of trigger groups.
            jedis.srem(redisSchema.triggerGroupsSet(), triggerGroupSetKey);
        }

        if(removeNonDurableJob){
            final Response<Long> jobTriggerSetKeySizeResponse;
            final Response<Boolean> jobExistsResponse;
            try (Batch pipe = batch(jedis)) {
                jobTriggerSetKeySizeResponse = pipe.scard(jobTriggerSetKey);
                jobExistsResponse = pipe.exists(jobHashKey);
            }
            if(jobTriggerSetKeySizeResponse.get() == 0 && jobExistsResponse.get()){
                JobDetail job = retrieveJob(trigger.getJobKey(), jedis);
                if(!job.isDurable()){
                    // Job is not durable and has no remaining triggers. Delete it.
                    removeJob(job.getKey(), jedis);
                    signaler.notifySchedulerListenersJobDeleted(job.getKey());
                }
            }
        }

        leaveCalendar(triggerHashKey, jedis);
        unsetTriggerState(triggerHashKey, jedis);
        jedis.del(triggerHashKey);
        jedis.del(redisSchema.triggerDataMapHashKey(triggerKey));
        return true;
    }

    /**
     * Store a job in Redis
     * @param jobDetail the {@link org.quartz.JobDetail} object to be stored
     * @param replaceExisting if true, any existing job with the same group and name as the given job will be overwritten
     * @param jedis a thread-safe Redis connection
     * @throws org.quartz.ObjectAlreadyExistsException if the job exists, and isn't to be replaced
     */
    @Override
    public void storeJob(JobDetail jobDetail, boolean replaceExisting, JedisCommands jedis) throws ObjectAlreadyExistsException {
        final String jobHashKey = redisSchema.jobHashKey(jobDetail.getKey());
        final String jobDataMapHashKey = redisSchema.jobDataMapHashKey(jobDetail.getKey());
        final String jobGroupSetKey = redisSchema.jobGroupSetKey(jobDetail.getKey());

        if(!replaceExisting && jedis.exists(jobHashKey)){
            throw new ObjectAlreadyExistsException(jobDetail);
        }

        final Map<String, String> jobMap =
                mapper.convertValue(jobDetail, new TypeReference<HashMap<String, String>>() {});
        try (Batch pipe = batch(jedis)) {
            // the job replaced goes entirely, so that a field the new job leaves out, such as its description, isn't
            // kept
            pipe.del(jobHashKey);
            pipe.hset(jobHashKey, jobMap);
            pipe.del(jobDataMapHashKey);
            if(jobDetail.getJobDataMap() != null && !jobDetail.getJobDataMap().isEmpty()){
                pipe.hset(jobDataMapHashKey, getStringDataMap(jobDetail.getJobDataMap()));
            }

            pipe.sadd(redisSchema.jobsSet(), jobHashKey);
            pipe.sadd(redisSchema.jobGroupsSet(), jobGroupSetKey);
            pipe.sadd(jobGroupSetKey, jobHashKey);
        }
    }

    /**
     * Store a trigger in redis
     * @param trigger the trigger to be stored
     * @param replaceExisting true if an existing trigger with the same identity should be replaced
     * @param jedis a thread-safe Redis connection
     * @throws JobPersistenceException if the trigger replaced couldn't be removed
     * @throws ObjectAlreadyExistsException if the trigger exists, and isn't to be replaced
     */
    @Override
    public void storeTrigger(OperableTrigger trigger, boolean replaceExisting, JedisCommands jedis) throws JobPersistenceException {
        final String triggerHashKey = redisSchema.triggerHashKey(trigger.getKey());
        final String triggerGroupSetKey = redisSchema.triggerGroupSetKey(trigger.getKey());
        final String jobTriggerSetKey = redisSchema.jobTriggersSetKey(trigger.getJobKey());

        if(!(trigger instanceof SimpleTrigger) && !(trigger instanceof CronTrigger)){
            throw new UnsupportedOperationException("Only SimpleTrigger and CronTrigger are supported.");
        }
        final boolean exists = jedis.exists(triggerHashKey);
        if(exists && !replaceExisting){
            throw new ObjectAlreadyExistsException(trigger);
        }
        if(exists){
            // The trigger replaced goes entirely, as in Quartz's own stores: its fields, its place in its job's and its
            // calendar's sets of triggers, its state and its job data. Its job stays, though it may not be durable.
            removeTriggerLeavingJob(trigger.getKey(), jedis);
        }

        Map<String, String> triggerMap = mapper.convertValue(trigger, new TypeReference<HashMap<String, String>>() {});
        triggerMap.put(TRIGGER_CLASS, trigger.getClass().getName());

        try (Batch pipe = batch(jedis)) {
            pipe.hset(triggerHashKey, triggerMap);
            pipe.sadd(redisSchema.triggersSet(), triggerHashKey);
            pipe.sadd(redisSchema.triggerGroupsSet(), triggerGroupSetKey);
            pipe.sadd(triggerGroupSetKey, triggerHashKey);
            pipe.sadd(jobTriggerSetKey, triggerHashKey);
            if(trigger.getCalendarName() != null && !trigger.getCalendarName().isEmpty()){
                final String calendarTriggersSetKey = redisSchema.calendarTriggersSetKey(trigger.getCalendarName());
                pipe.sadd(calendarTriggersSetKey, triggerHashKey);
            }
            // job data left under the key by a trigger removed with its job (#33) isn't the new trigger's
            final String triggerDataMapHashKey = redisSchema.triggerDataMapHashKey(trigger.getKey());
            pipe.del(triggerDataMapHashKey);
            if (trigger.getJobDataMap() != null && !trigger.getJobDataMap().isEmpty()) {
                pipe.hset(triggerDataMapHashKey, getStringDataMap(trigger.getJobDataMap()));
            }
        }

        final Response<Boolean> triggerPausedResponse;
        final Response<Boolean> jobPausedResponse;
        try (Batch pipe = batch(jedis)) {
            triggerPausedResponse = pipe.sismember(redisSchema.pausedTriggerGroupsSet(), triggerGroupSetKey);
            jobPausedResponse = pipe.sismember(redisSchema.pausedJobGroupsSet(),
                    redisSchema.jobGroupSetKey(trigger.getJobKey()));
        }
        final String jobHashKey = redisSchema.jobHashKey(trigger.getJobKey());
        final long nextFireTime = trigger.getNextFireTime() != null ? trigger.getNextFireTime().getTime() : -1;
        if (triggerPausedResponse.get() || jobPausedResponse.get()){
            if (isBlockedJob(jobHashKey, jedis)) {
                setTriggerState(RedisTriggerState.PAUSED_BLOCKED, (double) nextFireTime, triggerHashKey, jedis);
            } else {
                setTriggerState(RedisTriggerState.PAUSED, (double) nextFireTime, triggerHashKey, jedis);
            }
        } else if(trigger.getNextFireTime() != null){
            if (isBlockedJob(jobHashKey, jedis)) {
                setTriggerState(RedisTriggerState.BLOCKED, nextFireTime, triggerHashKey, jedis);
            } else {
                setTriggerState(RedisTriggerState.WAITING, (double) trigger.getNextFireTime().getTime(), triggerHashKey, jedis);
            }
        }
    }

    /**
     * Set a trigger's state in one transaction: remove the trigger from every state set and its lock, and add it to
     * the given state's set. Done in two steps, as {@link AbstractRedisStorage#setTriggerState} does it, a connection
     * lost between them left the trigger in no state, so it never fired again. A cluster can't run the transaction, as
     * the state sets' keys are in different slots, so there it's still done in two steps.
     * @param state the new state to be set
     * @param score the trigger's next fire time
     * @param triggerHashKey the trigger hash key
     * @param jedis a thread-safe Redis connection
     * @return true if set, false if no state was given
     * @throws JobPersistenceException if the set operation fails
     */
    @Override
    public boolean setTriggerState(final RedisTriggerState state, final double score, final String triggerHashKey, JedisCommands jedis) throws JobPersistenceException {
        if (state == null) {
            return false;
        }
        final Response<Long> added;
        try (AbstractTransaction transaction = multi(jedis)) {
            if (transaction == null) {
                return super.setTriggerState(state, score, triggerHashKey, jedis);
            }
            for (RedisTriggerState oldState : RedisTriggerState.values()) {
                transaction.zrem(redisSchema.triggerStateKey(oldState), triggerHashKey);
            }
            transaction.del(redisSchema.triggerLockKey(redisSchema.triggerKey(triggerHashKey)));
            added = transaction.zadd(redisSchema.triggerStateKey(state), score, triggerHashKey);
            transaction.exec();
        }
        return added.get() == 1;
    }

    /**
     * Starts a transaction, on the connection or on one the client lends for it.
     * @param jedis a connection, or a client that lends one for each command
     * @return the transaction, or {@code null} on a cluster, which can't run one across the keys of a trigger's states
     */
    private static AbstractTransaction multi(JedisCommands jedis) {
        if (jedis instanceof Jedis) {
            return ((Jedis) jedis).multi();
        }
        if (jedis instanceof UnifiedJedis && !isCluster(jedis)) {
            return ((UnifiedJedis) jedis).multi();
        }
        return null;
    }

    /**
     * Unsets the state of the given trigger key by removing the trigger from all trigger state sets.
     * @param triggerHashKey the redis key of the desired trigger hash
     * @param jedis a thread-safe Redis connection
     * @return true if the trigger was removed, false if the trigger was stateless
     * @throws org.quartz.JobPersistenceException if the unset operation failed
     */
    @Override
    public boolean unsetTriggerState(final String triggerHashKey, JedisCommands jedis) throws JobPersistenceException {
        boolean removed = false;
        List<Response<Long>> responses = new ArrayList<>(RedisTriggerState.values().length);
        try (Batch pipe = batch(jedis)) {
            for (RedisTriggerState state : RedisTriggerState.values()) {
                responses.add(pipe.zrem(redisSchema.triggerStateKey(state), triggerHashKey));
            }
        }
        for (Response<Long> response : responses) {
            removed = response.get() == 1;
            if(removed){
                jedis.del(redisSchema.triggerLockKey(redisSchema.triggerKey(triggerHashKey)));
                break;
            }
        }
        return removed;
    }

    /**
     * Store a {@link org.quartz.Calendar}
     * @param name the name of the calendar
     * @param calendar the calendar object to be stored
     * @param replaceExisting if true, any existing calendar with the same name will be overwritten
     * @param updateTriggers if true, any existing triggers associated with the calendar will be updated
     * @param jedis a thread-safe Redis connection
     * @throws JobPersistenceException if the calendar exists and isn't to be replaced, can't be
     * converted to JSON and read back, or a trigger on it couldn't be read
     */
    @Override
    public void storeCalendar(String name, Calendar calendar, boolean replaceExisting, boolean updateTriggers, JedisCommands jedis) throws JobPersistenceException{
        final String calendarHashKey = redisSchema.calendarHashKey(name);
        if(!replaceExisting && jedis.exists(calendarHashKey)){
            throw new ObjectAlreadyExistsException(String.format("Calendar with key %s already exists.", calendarHashKey));
        }
        Map<String, String> calendarMap = new HashMap<>();
        calendarMap.put(CALENDAR_CLASS, calendar.getClass().getName());
        try {
            calendarMap.put(CALENDAR_JSON, mapper.writeValueAsString(calendar));
        } catch (JsonProcessingException e) {
            throw new JobPersistenceException("Unable to serialize calendar.", e);
        }
        // refuse a calendar that can't be read back, rather than fail when a trigger on it fires
        try {
            mapper.readValue(calendarMap.get(CALENDAR_JSON), calendar.getClass());
        } catch (JsonProcessingException e) {
            throw new JobPersistenceException(String.format("Calendar %s of class %s can't be read back once stored.",
                    name, calendar.getClass().getName()), e);
        }

        try (Batch pipe = batch(jedis)) {
            pipe.hset(calendarHashKey, calendarMap);
            pipe.sadd(redisSchema.calendarsSet(), calendarHashKey);
        }

        if(updateTriggers){
            updateTriggersOnCalendar(name, calendar, jedis);
        }
    }

    /**
     * Remove (delete) the <code>{@link org.quartz.Calendar}</code> with the given name.
     * @param calendarName the name of the calendar to be removed
     * @param jedis a thread-safe Redis connection
     * @return true if a calendar with the given name was found and removed
     */
    @Override
    public boolean removeCalendar(String calendarName, JedisCommands jedis) throws JobPersistenceException {
        if(!triggersOnCalendar(calendarName, jedis).isEmpty()){
            throw new JobPersistenceException(String.format("There are triggers pointing to calendar %s, so it cannot be removed.", calendarName));
        }
        final String calendarHashKey = redisSchema.calendarHashKey(calendarName);
        final Response<Long> deleteResponse;
        try (Batch pipe = batch(jedis)) {
            deleteResponse = pipe.del(calendarHashKey);
            pipe.srem(redisSchema.calendarsSet(), calendarHashKey);
        }

        return deleteResponse.get() == 1;
    }

    /**
     * Get the keys of all of the <code>{@link org.quartz.Job}</code> s that have the given group name.
     * @param matcher the matcher with which to compare group names
     * @param jedis a thread-safe Redis connection
     * @return the set of all JobKeys which have the given group name
     */
    @Override
    public Set<JobKey> getJobKeys(GroupMatcher<JobKey> matcher, JedisCommands jedis){
        Set<JobKey> jobKeys = new HashSet<>();
        if(matcher.getCompareWithOperator() == StringMatcher.StringOperatorName.EQUALS){
            final String jobGroupSetKey = redisSchema.jobGroupSetKey(new JobKey("", matcher.getCompareToValue()));
            final Set<String> jobs = jedis.smembers(jobGroupSetKey);
            if(jobs != null){
                for (final String job : jobs) {
                    jobKeys.add(redisSchema.jobKey(job));
                }
            }
        }
        else{
            List<Response<Set<String>>> jobGroups = new ArrayList<>();
            final Set<String> jobGroupSetKeys = jedis.smembers(redisSchema.jobGroupsSet());
            try (Batch pipe = batch(jedis)) {
                for (final String jobGroupSetKey : jobGroupSetKeys) {
                    if(matcher.getCompareWithOperator().evaluate(redisSchema.jobGroup(jobGroupSetKey),
                            matcher.getCompareToValue())){
                        jobGroups.add(pipe.smembers(jobGroupSetKey));
                    }
                }
            }
            for (Response<Set<String>> jobGroup : jobGroups) {
                if(jobGroup.get() != null){
                    for (final String job : jobGroup.get()) {
                        jobKeys.add(redisSchema.jobKey(job));
                    }
                }
            }
        }
        return jobKeys;
    }

    /**
     * Get the names of all of the <code>{@link org.quartz.Trigger}</code> s that have the given group name.
     * @param matcher the matcher with which to compare group names
     * @param jedis a thread-safe Redis connection
     * @return the set of all TriggerKeys which have the given group name
     */
    @Override
    public Set<TriggerKey> getTriggerKeys(GroupMatcher<TriggerKey> matcher, JedisCommands jedis){
        Set<TriggerKey> triggerKeys = new HashSet<>();
        if(matcher.getCompareWithOperator() == StringMatcher.StringOperatorName.EQUALS){
            final String triggerGroupSetKey = redisSchema.triggerGroupSetKey(new TriggerKey("", matcher.getCompareToValue()));
            final Set<String> triggers = jedis.smembers(triggerGroupSetKey);
            if(triggers != null){
                for (final String trigger : triggers) {
                    triggerKeys.add(redisSchema.triggerKey(trigger));
                }
            }
        }
        else{
            List<Response<Set<String>>> triggerGroups = new ArrayList<>();
            final Set<String> triggerGroupSetKeys = jedis.smembers(redisSchema.triggerGroupsSet());
            try (Batch pipe = batch(jedis)) {
                for (final String triggerGroupSetKey : triggerGroupSetKeys) {
                    if(matcher.getCompareWithOperator().evaluate(redisSchema.triggerGroup(triggerGroupSetKey),
                            matcher.getCompareToValue())){
                        triggerGroups.add(pipe.smembers(triggerGroupSetKey));
                    }
                }
            }
            for (Response<Set<String>> triggerGroup : triggerGroups) {
                if(triggerGroup.get() != null){
                    for (final String trigger : triggerGroup.get()) {
                        triggerKeys.add(redisSchema.triggerKey(trigger));
                    }
                }
            }
        }
        return triggerKeys;
    }

    /**
     * Get the current state of the identified <code>{@link org.quartz.Trigger}</code>.
     * @param triggerKey the key of the desired trigger
     * @param jedis a thread-safe Redis connection
     * @return the state of the trigger
     */
    @Override
    public Trigger.TriggerState getTriggerState(TriggerKey triggerKey, JedisCommands jedis){
        final String triggerHashKey = redisSchema.triggerHashKey(triggerKey);
        Map<RedisTriggerState, Response<Double>> scores = new HashMap<>(RedisTriggerState.values().length);
        try (Batch pipe = batch(jedis)) {
            for (RedisTriggerState redisTriggerState : RedisTriggerState.values()) {
                scores.put(redisTriggerState,
                        pipe.zscore(redisSchema.triggerStateKey(redisTriggerState), triggerHashKey));
            }
        }
        for (Map.Entry<RedisTriggerState, Response<Double>> entry : scores.entrySet()) {
            if(entry.getValue().get() != null){
                return entry.getKey().getTriggerState();
            }
        }
        return Trigger.TriggerState.NONE;
    }

    /**
     * Pause the trigger with the given key
     * @param triggerKey the key of the trigger to be paused
     * @param jedis a thread-safe Redis connection
     * @throws JobPersistenceException if the desired trigger does not exist
     */
    @Override
    public void pauseTrigger(TriggerKey triggerKey, JedisCommands jedis) throws JobPersistenceException {
        final String triggerHashKey = redisSchema.triggerHashKey(triggerKey);
        final Response<Boolean> exists;
        final Response<Double> completedScore;
        final Response<String> nextFireTimeResponse;
        final Response<Double> blockedScore;
        try (Batch pipe = batch(jedis)) {
            exists = pipe.exists(triggerHashKey);
            completedScore = pipe.zscore(redisSchema.triggerStateKey(RedisTriggerState.COMPLETED), triggerHashKey);
            nextFireTimeResponse = pipe.hget(triggerHashKey, TRIGGER_NEXT_FIRE_TIME);
            blockedScore = pipe.zscore(redisSchema.triggerStateKey(RedisTriggerState.BLOCKED), triggerHashKey);
        }

        if(!exists.get()){
            return;
        }
        if(completedScore.get() != null){
            // doesn't make sense to pause a completed trigger
            return;
        }

        final long nextFireTime = nextFireTimeResponse.get() == null
                || nextFireTimeResponse.get().isEmpty() ? -1 : Long.parseLong(nextFireTimeResponse.get());
        if(blockedScore.get() != null){
            setTriggerState(RedisTriggerState.PAUSED_BLOCKED, (double) nextFireTime, triggerHashKey, jedis);
        }
        else{
            setTriggerState(RedisTriggerState.PAUSED, (double) nextFireTime, triggerHashKey, jedis);
        }
    }

    /**
     * Pause all of the <code>{@link org.quartz.Trigger}s</code> in the given group.
     * @param matcher matcher for the trigger groups to be paused
     * @param jedis a thread-safe Redis connection
     * @return a collection of names of trigger groups which were matched and paused
     * @throws JobPersistenceException if a trigger's state couldn't be changed
     */
    @Override
    public Collection<String> pauseTriggers(GroupMatcher<TriggerKey> matcher, JedisCommands jedis) throws JobPersistenceException {
        Set<String> pausedTriggerGroups = new HashSet<>();
        if(matcher.getCompareWithOperator() == StringMatcher.StringOperatorName.EQUALS){
            final String triggerGroupSetKey = redisSchema.triggerGroupSetKey(new TriggerKey("", matcher.getCompareToValue()));
            final long addResult = jedis.sadd(redisSchema.pausedTriggerGroupsSet(), triggerGroupSetKey);
            if(addResult > 0){
                for (final String trigger : jedis.smembers(triggerGroupSetKey)) {
                    pauseTrigger(redisSchema.triggerKey(trigger), jedis);
                }
                pausedTriggerGroups.add(redisSchema.triggerGroup(triggerGroupSetKey));
            }
        }
        else{
            Map<String, Response<Set<String>>> triggerGroups = new HashMap<>();
            final Set<String> triggerGroupSetKeys = jedis.smembers(redisSchema.triggerGroupsSet());
            try (Batch pipe = batch(jedis)) {
                for (final String triggerGroupSetKey : triggerGroupSetKeys) {
                    if(matcher.getCompareWithOperator().evaluate(redisSchema.triggerGroup(triggerGroupSetKey),
                            matcher.getCompareToValue())){
                        triggerGroups.put(triggerGroupSetKey, pipe.smembers(triggerGroupSetKey));
                    }
                }
            }
            for (final Map.Entry<String, Response<Set<String>>> entry : triggerGroups.entrySet()) {
                if(jedis.sadd(redisSchema.pausedTriggerGroupsSet(), entry.getKey()) > 0){
                    // This trigger group was not paused. Pause it now.
                    pausedTriggerGroups.add(redisSchema.triggerGroup(entry.getKey()));
                    for (final String triggerHashKey : entry.getValue().get()) {
                        pauseTrigger(redisSchema.triggerKey(triggerHashKey), jedis);
                    }
                }
            }
        }
        return pausedTriggerGroups;
    }

    /**
     * Pause all of the <code>{@link org.quartz.Job}s</code> in the given group - by pausing all of their
     * <code>Trigger</code>s.
     * @param groupMatcher the mather which will determine which job group should be paused
     * @param jedis a thread-safe Redis connection
     * @return a collection of names of job groups which have been paused
     * @throws JobPersistenceException if a trigger couldn't be read, or its state changed
     */
    @Override
    public Collection<String> pauseJobs(GroupMatcher<JobKey> groupMatcher, JedisCommands jedis) throws JobPersistenceException {
        Set<String> pausedJobGroups = new HashSet<>();
        if(groupMatcher.getCompareWithOperator() == StringMatcher.StringOperatorName.EQUALS){
            final String jobGroupSetKey = redisSchema.jobGroupSetKey(new JobKey("", groupMatcher.getCompareToValue()));
            if(jedis.sadd(redisSchema.pausedJobGroupsSet(), jobGroupSetKey) > 0){
                pausedJobGroups.add(redisSchema.jobGroup(jobGroupSetKey));
                for (String job : jedis.smembers(jobGroupSetKey)) {
                    pauseJob(redisSchema.jobKey(job), jedis);
                }
            }
        }
        else{
            Map<String, Response<Set<String>>> jobGroups = new HashMap<>();
            final Set<String> jobGroupSetKeys = jedis.smembers(redisSchema.jobGroupsSet());
            try (Batch pipe = batch(jedis)) {
                for (final String jobGroupSetKey : jobGroupSetKeys) {
                    if(groupMatcher.getCompareWithOperator().evaluate(redisSchema.jobGroup(jobGroupSetKey),
                            groupMatcher.getCompareToValue())){
                        jobGroups.put(jobGroupSetKey, pipe.smembers(jobGroupSetKey));
                    }
                }
            }
            for (final Map.Entry<String, Response<Set<String>>> entry : jobGroups.entrySet()) {
                if(jedis.sadd(redisSchema.pausedJobGroupsSet(), entry.getKey()) > 0){
                    // This job group was not already paused. Pause it now.
                    pausedJobGroups.add(redisSchema.jobGroup(entry.getKey()));
                    for (final String jobHashKey : entry.getValue().get()) {
                        pauseJob(redisSchema.jobKey(jobHashKey), jedis);
                    }
                }
            }
        }
        return pausedJobGroups;
    }

    /**
     * Resume (un-pause) a {@link org.quartz.Trigger}
     * @param triggerKey the key of the trigger to be resumed
     * @param jedis a thread-safe Redis connection
     */
    @Override
    public void resumeTrigger(TriggerKey triggerKey, JedisCommands jedis) throws JobPersistenceException {
        final String triggerHashKey = redisSchema.triggerHashKey(triggerKey);
        final Response<Boolean> exists;
        final Response<Double> isPaused;
        final Response<Double> isPausedBlocked;
        try (Batch pipe = batch(jedis)) {
            exists = pipe.sismember(redisSchema.triggersSet(), triggerHashKey);
            isPaused = pipe.zscore(redisSchema.triggerStateKey(RedisTriggerState.PAUSED), triggerHashKey);
            isPausedBlocked =
                    pipe.zscore(redisSchema.triggerStateKey(RedisTriggerState.PAUSED_BLOCKED), triggerHashKey);
        }

        if(!exists.get()){
            // Trigger does not exist.  Nothing to do.
            return;
        }
        if(isPaused.get() == null && isPausedBlocked.get() == null){
            // Trigger is not paused. Nothing to do.
            return;
        }
        OperableTrigger trigger = retrieveTrigger(triggerKey, jedis);
        final String jobHashKey = redisSchema.jobHashKey(trigger.getJobKey());
        final Date nextFireTime = trigger.getNextFireTime();

        if(nextFireTime != null){
            if(isBlockedJob(jobHashKey, jedis)){
                setTriggerState(RedisTriggerState.BLOCKED, (double) nextFireTime.getTime(), triggerHashKey, jedis);
            }
            else{
                setTriggerState(RedisTriggerState.WAITING, (double) nextFireTime.getTime(), triggerHashKey, jedis);
            }
        }
        applyMisfire(trigger, jedis);
    }

    /**
     * Resume (un-pause) all of the <code>{@link org.quartz.Trigger}s</code> in the given group. A paused group that
     * the matcher matches is no longer paused, even one paused while it had no triggers.
     * @param matcher matcher for the trigger groups to be resumed
     * @param jedis a thread-safe Redis connection
     * @return the names of trigger groups which were resumed
     */
    @Override
    public Collection<String> resumeTriggers(GroupMatcher<TriggerKey> matcher, JedisCommands jedis) throws JobPersistenceException {
        Set<String> resumedTriggerGroups = new HashSet<>();
        if (matcher.getCompareWithOperator() == StringMatcher.StringOperatorName.EQUALS) {
            final String triggerGroupSetKey = redisSchema.triggerGroupSetKey(new TriggerKey("", matcher.getCompareToValue()));
            final Response<Set<String>> triggerHashKeysResponse;
            try (Batch pipe = batch(jedis)) {
                pipe.srem(redisSchema.pausedTriggerGroupsSet(), triggerGroupSetKey);
                triggerHashKeysResponse = pipe.smembers(triggerGroupSetKey);
            }
            for (String triggerHashKey : triggerHashKeysResponse.get()) {
                OperableTrigger trigger = retrieveTrigger(redisSchema.triggerKey(triggerHashKey), jedis);
                resumeTrigger(trigger.getKey(), jedis);
                resumedTriggerGroups.add(trigger.getKey().getGroup());
            }
        }
        else {
            // A group paused while it had no triggers isn't among the trigger groups, but is resumed too
            final Set<String> triggerGroupSetKeys = new HashSet<>(jedis.smembers(redisSchema.triggerGroupsSet()));
            triggerGroupSetKeys.addAll(jedis.smembers(redisSchema.pausedTriggerGroupsSet()));
            for (final String triggerGroupSetKey : triggerGroupSetKeys) {
                if(matcher.getCompareWithOperator().evaluate(redisSchema.triggerGroup(triggerGroupSetKey), matcher.getCompareToValue())){
                    resumedTriggerGroups.addAll(resumeTriggers(GroupMatcher.triggerGroupEquals(redisSchema.triggerGroup(triggerGroupSetKey)), jedis));
                }
            }
        }
        return resumedTriggerGroups;
    }

    /**
     * Resume (un-pause) all of the <code>{@link org.quartz.Job}s</code> in the given group.
     * @param matcher the matcher with which to compare job group names
     * @param jedis a thread-safe Redis connection
     * @return the set of job groups which were matched and resumed
     */
    @Override
    public Collection<String> resumeJobs(GroupMatcher<JobKey> matcher, JedisCommands jedis) throws JobPersistenceException {
        Set<String> resumedJobGroups = new HashSet<>();
        if (matcher.getCompareWithOperator() == StringMatcher.StringOperatorName.EQUALS) {
            final String jobGroupSetKey = redisSchema.jobGroupSetKey(new JobKey("", matcher.getCompareToValue()));
            final Response<Long> unpauseResponse;
            final Response<Set<String>> jobsResponse;
            try (Batch pipe = batch(jedis)) {
                unpauseResponse = pipe.srem(redisSchema.pausedJobGroupsSet(), jobGroupSetKey);
                jobsResponse = pipe.smembers(jobGroupSetKey);
            }
            if(unpauseResponse.get() > 0){
                resumedJobGroups.add(redisSchema.jobGroup(jobGroupSetKey));
            }
            for (String job : jobsResponse.get()) {
                resumeJob(redisSchema.jobKey(job), jedis);
            }
        }
        else{
            for (final String jobGroupSetKey : jedis.smembers(redisSchema.jobGroupsSet())) {
                if(matcher.getCompareWithOperator().evaluate(redisSchema.jobGroup(jobGroupSetKey), matcher.getCompareToValue())){
                    resumedJobGroups.addAll(resumeJobs(GroupMatcher.jobGroupEquals(redisSchema.jobGroup(jobGroupSetKey)), jedis));
                }
            }
        }
        return resumedJobGroups;
    }

    /**
     * Inform the <code>JobStore</code> that the scheduler is now firing the
     * given <code>Trigger</code> (executing its associated <code>Job</code>),
     * that it had previously acquired (reserved).
     * @param triggers a list of triggers
     * @param jedis a thread-safe Redis connection
     * @return may return null if all the triggers or their calendars no longer exist, or
     * if the trigger was not successfully put into the 'executing'
     * state.  Preference is to return an empty list if none of the triggers
     * could be fired.
     */
    @Override
    public List<TriggerFiredResult> triggersFired(List<OperableTrigger> triggers, JedisCommands jedis) throws JobPersistenceException {
        List<TriggerFiredResult> results = new ArrayList<>();
        for (OperableTrigger trigger : triggers) {
            final String triggerHashKey = redisSchema.triggerHashKey(trigger.getKey());
            logger.debug(String.format("Trigger %s fired.", triggerHashKey));
            final Response<Boolean> triggerExistsResponse;
            final Response<Double> triggerAcquiredResponse;
            try (Batch pipe = batch(jedis)) {
                triggerExistsResponse = pipe.exists(triggerHashKey);
                triggerAcquiredResponse =
                        pipe.zscore(redisSchema.triggerStateKey(RedisTriggerState.ACQUIRED), triggerHashKey);
            }
            if(!triggerExistsResponse.get() || triggerAcquiredResponse.get() == null){
                // the trigger does not exist or the trigger is not acquired
                if(!triggerExistsResponse.get()){
                    logger.debug(String.format("Trigger %s does not exist.", triggerHashKey));
                }
                else{
                    logger.debug(String.format("Trigger %s was not acquired.", triggerHashKey));
                }
                continue;
            }
            if (!holdsTrigger(trigger.getKey(), jedis)) {
                // another scheduler took this run as stopped, and released the trigger
                logger.debug(String.format("Trigger %s was released from this scheduler.", triggerHashKey));
                continue;
            }
            Calendar calendar = null;
            final String calendarName = trigger.getCalendarName();
            if(calendarName != null){
                calendar = retrieveCalendar(calendarName, jedis);
                if(calendar == null){
                    continue;
                }
            }

            final Date previousFireTime = trigger.getPreviousFireTime();
            trigger.triggered(calendar);
            storeTriggered(trigger, triggerHashKey, jedis);

            // release the fired trigger first, so that a job which disallows concurrent execution blocks it below with
            // the job's other triggers
            final Date nextFireDate = trigger.getNextFireTime();
            if (nextFireDate != null) {
                final long nextFireTime = nextFireDate.getTime();
                jedis.hset(triggerHashKey, TRIGGER_NEXT_FIRE_TIME, Long.toString(nextFireTime));
                logger.debug(String.format("Releasing trigger %s with next fire time %s. Setting state to WAITING.",
                        triggerHashKey, nextFireTime));
                setTriggerState(RedisTriggerState.WAITING, (double) nextFireTime, triggerHashKey, jedis);
            } else {
                jedis.hset(triggerHashKey, TRIGGER_NEXT_FIRE_TIME, "");
                unsetTriggerState(triggerHashKey, jedis);
            }

            JobDetail job = retrieveJob(trigger.getJobKey(), jedis);
            TriggerFiredBundle triggerFiredBundle = new TriggerFiredBundle(job, trigger, calendar,
                    Scheduler.DEFAULT_RECOVERY_GROUP.equals(trigger.getKey().getGroup()), new Date(),
                    trigger.getPreviousFireTime(), previousFireTime, nextFireDate);
            recordFiring(triggerFiredBundle, jedis);

            // handling jobs for which concurrent execution is disallowed
            if (isJobConcurrentExecutionDisallowed(job.getJobClass())){
                if (logger.isTraceEnabled()) {
                    logger.trace("Firing trigger " + trigger.getKey() + " for job " + job.getKey() + " for which concurrent execution is disallowed. Adding job to blocked jobs set.");
                }
                final String jobHashKey = redisSchema.jobHashKey(trigger.getJobKey());
                final String jobTriggerSetKey = redisSchema.jobTriggersSetKey(job.getKey());
                for (String nonConcurrentTriggerHashKey : jedis.smembers(jobTriggerSetKey)) {
                    Double score = jedis.zscore(redisSchema.triggerStateKey(RedisTriggerState.WAITING), nonConcurrentTriggerHashKey);
                    if(score != null){
                        if (logger.isTraceEnabled()) {
                            logger.trace("Setting state of trigger " + trigger.getKey() + " for non-concurrent job " + job.getKey() + " to BLOCKED.");
                        }
                        setTriggerState(RedisTriggerState.BLOCKED, score, nonConcurrentTriggerHashKey, jedis);
                    }
                    else{
                        score = jedis.zscore(redisSchema.triggerStateKey(RedisTriggerState.PAUSED), nonConcurrentTriggerHashKey);
                        if(score != null){
                            if (logger.isTraceEnabled()) {
                                logger.trace("Setting state of trigger " + trigger.getKey() + " for non-concurrent job " + job.getKey() + " to PAUSED_BLOCKED.");
                            }
                            setTriggerState(RedisTriggerState.PAUSED_BLOCKED, score, nonConcurrentTriggerHashKey, jedis);
                        }
                    }
                }
                try (Batch pipe = batch(jedis)) {
                    pipe.set(redisSchema.jobBlockedKey(job.getKey()), runId);
                    pipe.sadd(redisSchema.blockedJobsSet(), jobHashKey);
                }
            }

            results.add(new TriggerFiredResult(triggerFiredBundle));
        }
        return results;
    }

    /**
     * Inform the <code>JobStore</code> that the scheduler has completed the
     * firing of the given <code>Trigger</code> (and the execution of its
     * associated <code>Job</code> completed, threw an exception, or was vetoed),
     * and that the <code>{@link org.quartz.JobDataMap}</code>
     * in the given <code>JobDetail</code> should be updated if the <code>Job</code>
     * is stateful.
     * @param trigger the trigger which was completed
     * @param jobDetail the job which was completed
     * @param triggerInstCode the status of the completed job
     * @param jedis a thread-safe Redis connection
     */
    @Override
    public void triggeredJobComplete(OperableTrigger trigger, JobDetail jobDetail, Trigger.CompletedExecutionInstruction triggerInstCode, JedisCommands jedis) throws JobPersistenceException {
        final String jobHashKey = redisSchema.jobHashKey(jobDetail.getKey());
        final String jobDataMapHashKey = redisSchema.jobDataMapHashKey(jobDetail.getKey());
        final String triggerHashKey = redisSchema.triggerHashKey(trigger.getKey());
        logger.debug(String.format("Job %s completed.", jobHashKey));
        removeFiring(trigger, jobDetail, jedis);
        if(jedis.exists(jobHashKey)) {
            // job was not deleted during execution
            if (isPersistJobDataAfterExecution(jobDetail.getJobClass())) {
                // update the job data map
                JobDataMap jobDataMap = jobDetail.getJobDataMap();
                try (Batch pipe = batch(jedis)) {
                    pipe.del(jobDataMapHashKey);
                    if (jobDataMap != null && !jobDataMap.isEmpty()) {
                        pipe.hset(jobDataMapHashKey, getStringDataMap(jobDataMap));
                    }
                }
            }
            if (isJobConcurrentExecutionDisallowed(jobDetail.getJobClass())) {
                // unblock the job
                try (Batch pipe = batch(jedis)) {
                    pipe.srem(redisSchema.blockedJobsSet(), jobHashKey);
                    pipe.del(redisSchema.jobBlockedKey(jobDetail.getKey()));
                }

                final String jobTriggersSetKey = redisSchema.jobTriggersSetKey(jobDetail.getKey());
                for (String nonConcurrentTriggerHashKey : jedis.smembers(jobTriggersSetKey)) {
                    Double score = jedis.zscore(redisSchema.triggerStateKey(RedisTriggerState.BLOCKED), nonConcurrentTriggerHashKey);
                    if (score != null) {
                        setTriggerState(RedisTriggerState.WAITING, score, nonConcurrentTriggerHashKey, jedis);
                    }
                    else {
                        score = jedis.zscore(redisSchema.triggerStateKey(RedisTriggerState.PAUSED_BLOCKED), nonConcurrentTriggerHashKey);
                        if (score != null) {
                            setTriggerState(RedisTriggerState.PAUSED, score, nonConcurrentTriggerHashKey, jedis);
                        }
                    }
                }
                signaler.signalSchedulingChange(0L);
            }
        }
        else{
            // unblock the job, even if it has been deleted
            jedis.srem(redisSchema.blockedJobsSet(), jobHashKey);
        }

        if(jedis.exists(triggerHashKey)){
            // trigger was not deleted during job execution
            if(triggerInstCode == Trigger.CompletedExecutionInstruction.DELETE_TRIGGER){
                if(trigger.getNextFireTime() == null){
                    // double-check for possible reschedule within job execution, which would cancel the need to delete
                    if(isNullOrEmpty(jedis.hget(triggerHashKey, TRIGGER_NEXT_FIRE_TIME))){
                        removeTrigger(trigger.getKey(), jedis);
                    }
                }
                else{
                    removeTrigger(trigger.getKey(), jedis);
                    signaler.signalSchedulingChange(0L);
                }
            }
            else if(triggerInstCode == Trigger.CompletedExecutionInstruction.SET_TRIGGER_COMPLETE){
                setTriggerState(RedisTriggerState.COMPLETED, (double) System.currentTimeMillis(), triggerHashKey, jedis);
                signaler.signalSchedulingChange(0L);
            }
            else if(triggerInstCode == Trigger.CompletedExecutionInstruction.SET_TRIGGER_ERROR){
                logger.debug(String.format("Trigger %s set to ERROR state.", triggerHashKey));
                final double score = trigger.getNextFireTime() != null ? (double) trigger.getNextFireTime().getTime() : 0;
                setTriggerState(RedisTriggerState.ERROR, score, triggerHashKey, jedis);
                signaler.signalSchedulingChange(0L);
            }
            else if(triggerInstCode == Trigger.CompletedExecutionInstruction.SET_ALL_JOB_TRIGGERS_ERROR){
                final String jobTriggersSetKey = redisSchema.jobTriggersSetKey(jobDetail.getKey());
                for (String errorTriggerHashKey : jedis.smembers(jobTriggersSetKey)) {
                    final String nextFireTime = jedis.hget(errorTriggerHashKey, TRIGGER_NEXT_FIRE_TIME);
                    final double score = isNullOrEmpty(nextFireTime) ? 0 : Double.parseDouble(nextFireTime);
                    setTriggerState(RedisTriggerState.ERROR, score, errorTriggerHashKey, jedis);
                }
                signaler.signalSchedulingChange(0L);
            }
            else if(triggerInstCode == Trigger.CompletedExecutionInstruction.SET_ALL_JOB_TRIGGERS_COMPLETE){
                final String jobTriggerSetKey = redisSchema.jobTriggersSetKey(jobDetail.getKey());
                for (String completedTriggerHashKey : jedis.smembers(jobTriggerSetKey)) {
                    setTriggerState(RedisTriggerState.COMPLETED, (double) System.currentTimeMillis(), completedTriggerHashKey, jedis);
                }
                signaler.signalSchedulingChange(0L);
            }
        }
    }

    /**
     * Commands sent together, whose replies can be read once the batch is closed
     */
    private interface Batch extends AutoCloseable {
        Response<Long> del(String key);

        Response<Boolean> exists(String key);

        Response<String> hget(String key, String field);

        Response<Long> hset(String key, Map<String, String> hash);

        Response<Long> sadd(String key, String member);

        Response<Long> scard(String key);

        Response<Boolean> sismember(String key, String member);

        Response<Set<String>> smembers(String key);

        Response<Long> srem(String key, String member);

        Response<String> set(String key, String value);

        Response<Double> zscore(String key, String member);

        Response<Long> zrem(String key, String member);

        /**
         * Sends the commands not yet sent, reads their replies, and gives back any connection the batch borrowed.
         */
        @Override
        void close();
    }

    /**
     * A batch sent in a pipeline
     */
    private static final class PipelinedBatch implements Batch {
        private final AbstractPipeline pipeline;

        PipelinedBatch(AbstractPipeline pipeline) {
            this.pipeline = pipeline;
        }

        @Override
        public Response<Long> del(String key) {
            return pipeline.del(key);
        }

        @Override
        public Response<Boolean> exists(String key) {
            return pipeline.exists(key);
        }

        @Override
        public Response<String> hget(String key, String field) {
            return pipeline.hget(key, field);
        }

        @Override
        public Response<Long> hset(String key, Map<String, String> hash) {
            return pipeline.hset(key, hash);
        }

        @Override
        public Response<Long> sadd(String key, String member) {
            return pipeline.sadd(key, member);
        }

        @Override
        public Response<Long> scard(String key) {
            return pipeline.scard(key);
        }

        @Override
        public Response<Boolean> sismember(String key, String member) {
            return pipeline.sismember(key, member);
        }

        @Override
        public Response<Set<String>> smembers(String key) {
            return pipeline.smembers(key);
        }

        @Override
        public Response<Long> srem(String key, String member) {
            return pipeline.srem(key, member);
        }

        @Override
        public Response<String> set(String key, String value) {
            return pipeline.set(key, value);
        }

        @Override
        public Response<Double> zscore(String key, String member) {
            return pipeline.zscore(key, member);
        }

        @Override
        public Response<Long> zrem(String key, String member) {
            return pipeline.zrem(key, member);
        }

        @Override
        public void close() {
            pipeline.close();
        }
    }

    /**
     * A batch whose commands are each sent as they're given
     */
    private static final class DirectBatch implements Batch {
        private final JedisCommands jedis;

        DirectBatch(JedisCommands jedis) {
            this.jedis = jedis;
        }

        @Override
        public Response<Long> del(String key) {
            return Response.of(jedis.del(key));
        }

        @Override
        public Response<Boolean> exists(String key) {
            return Response.of(jedis.exists(key));
        }

        @Override
        public Response<String> hget(String key, String field) {
            return Response.of(jedis.hget(key, field));
        }

        @Override
        public Response<Long> hset(String key, Map<String, String> hash) {
            return Response.of(jedis.hset(key, hash));
        }

        @Override
        public Response<Long> sadd(String key, String member) {
            return Response.of(jedis.sadd(key, member));
        }

        @Override
        public Response<Long> scard(String key) {
            return Response.of(jedis.scard(key));
        }

        @Override
        public Response<Boolean> sismember(String key, String member) {
            return Response.of(jedis.sismember(key, member));
        }

        @Override
        public Response<Set<String>> smembers(String key) {
            return Response.of(jedis.smembers(key));
        }

        @Override
        public Response<Long> srem(String key, String member) {
            return Response.of(jedis.srem(key, member));
        }

        @Override
        public Response<String> set(String key, String value) {
            return Response.of(jedis.set(key, value));
        }

        @Override
        public Response<Double> zscore(String key, String member) {
            return Response.of(jedis.zscore(key, member));
        }

        @Override
        public Response<Long> zrem(String key, String member) {
            return Response.of(jedis.zrem(key, member));
        }

        @Override
        public void close() {
        }
    }
}
