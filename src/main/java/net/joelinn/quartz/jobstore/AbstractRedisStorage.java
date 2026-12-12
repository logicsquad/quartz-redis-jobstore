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
import org.quartz.impl.JobDetailImpl;
import org.quartz.impl.matchers.GroupMatcher;
import org.quartz.impl.triggers.SimpleTriggerImpl;
import org.quartz.spi.OperableTrigger;
import org.quartz.spi.SchedulerSignaler;
import org.quartz.spi.TriggerFiredBundle;
import org.quartz.spi.TriggerFiredResult;
import org.quartz.utils.ClassUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.commands.JedisCommands;
import redis.clients.jedis.params.SetParams;
import redis.clients.jedis.resps.Tuple;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

/**
 * Joe Linn
 * 7/16/2014
 * @param <T> the commands of the Redis client that the storage uses: a single node's or a cluster's
 */
public abstract class AbstractRedisStorage<T extends JedisCommands> {
    private static final Logger logger = LoggerFactory.getLogger(AbstractRedisStorage.class);

    /**
     * Name of the trigger hash property which stores the trigger's class
     */
    protected static final String TRIGGER_CLASS = "trigger_class";
    /**
     * Name of the calendar hash property which stores the calendar's class
     */
    protected static final String CALENDAR_CLASS = "calendar_class";
    /**
     * Name of the calendar hash property which stores the calendar, as JSON
     */
    protected static final String CALENDAR_JSON = "calendar_json";

    /**
     * The name of the trigger hash property which stores the trigger's next fire time
     */
    protected static final String TRIGGER_NEXT_FIRE_TIME = "nextFireTime";
    /**
     * Name of trigger hash property which stores the trigger's last fire time
     */
    protected static final String TRIGGER_PREVIOUS_FIRE_TIME = "previousFireTime";
    /**
     * Name of trigger hash property which stores the number of times a trigger has fired, for the triggers that count
     */
    protected static final String TRIGGER_TIMES_TRIGGERED = "timesTriggered";
    /**
     * Name of trigger hash property which stores the name of the trigger's calendar, for a trigger that has one
     */
    protected static final String TRIGGER_CALENDAR_NAME = "calendarName";
    /**
     * Name of the trigger hash property which stores the name of the trigger's job
     */
    protected static final String TRIGGER_JOB_NAME = "jobName";
    /**
     * Name of the trigger hash property which stores the group of the trigger's job
     */
    protected static final String TRIGGER_JOB_GROUP = "jobGroup";

    /**
     * The states in which a trigger waits for its next fire time, which is its score
     */
    private static final List<RedisTriggerState> SCHEDULED_STATES = List.of(RedisTriggerState.WAITING,
            RedisTriggerState.PAUSED, RedisTriggerState.BLOCKED, RedisTriggerState.PAUSED_BLOCKED);

    /**
     * The schema, which gives the store's keys
     */
    protected final RedisJobStoreSchema redisSchema;

    /**
     * Converts jobs, triggers and calendars to and from their stored form
     */
    protected final ObjectMapper mapper;

    /**
     * Tells the scheduler of misfires, and of triggers that will fire no more
     */
    protected final SchedulerSignaler signaler;

    /**
     * The scheduler's instance id
     */
    protected final String schedulerInstanceId;

    /**
     * Identifies this run of the scheduler, the store's life from its start to its shutdown: the instance id, and a
     * UUID. The run checks in, locks the triggers it acquires and blocks the non-concurrent jobs it runs under this
     * id, so that a scheduler restarted, or another given the same instance id, is another run, and what a run held
     * is released once it stops checking in.
     */
    protected final String runId;

    /** How many triggers this run has acquired, from which each firing gets a fire instance id of its own */
    private final AtomicLong firings = new AtomicLong();

    /** The fields of a firing's record in {@link RedisJobStoreSchema#firedTriggersHashKey()} */
    private static final String FIRING_RUN = "run";
    private static final String FIRING_TRIGGER_NAME = "triggerName";
    private static final String FIRING_TRIGGER_GROUP = "triggerGroup";
    private static final String FIRING_JOB_NAME = "jobName";
    private static final String FIRING_JOB_GROUP = "jobGroup";
    private static final String FIRING_FIRE_TIME = "fireTime";
    private static final String FIRING_SCHEDULED_FIRE_TIME = "scheduledFireTime";
    private static final String FIRING_PRIORITY = "priority";

    /**
     * How long, in milliseconds, the store's lock lasts if the scheduler holding it doesn't release it
     */
    protected final int lockTimeout;

    /**
     * How long, in milliseconds, a scheduler's lock on a trigger it acquired lasts, and so how often triggers whose
     * locks have expired are released, besides whenever a scheduler stops checking in
     */
    protected final int TRIGGER_LOCK_TIMEOUT = 10 * 60 * 1000;  // 10 minutes in milliseconds

    /**
     * How late, in milliseconds, a trigger may be to fire before it has misfired
     */
    protected int misfireThreshold = 60_000;

    /**
     * How long, in milliseconds, a scheduler may go without checking in before it's taken as dead
     */
    protected long clusterCheckInterval = 4 * 60 * 1000;

    /**
     * The value of the currently held Redis lock (if any)
     */
    protected UUID lockValue;

    /**
     * Creates storage that keeps the store's jobs, triggers and calendars in Redis.
     * @param redisSchema the schema, which gives the store's keys
     * @param mapper converts jobs, triggers and calendars to and from their stored form
     * @param signaler tells the scheduler of misfires, and of triggers that will fire no more
     * @param schedulerInstanceId the scheduler's instance id
     * @param lockTimeout how long, in milliseconds, the store's lock lasts if it isn't released
     */
    public AbstractRedisStorage(RedisJobStoreSchema redisSchema, ObjectMapper mapper, SchedulerSignaler signaler, String schedulerInstanceId, int lockTimeout) {
        this.signaler = signaler;
        this.schedulerInstanceId = schedulerInstanceId;
        this.runId = schedulerInstanceId + ":" + UUID.randomUUID();
        this.redisSchema = redisSchema;
        this.mapper = mapper;
        this.lockTimeout = lockTimeout;
    }

    /**
     * Sets how late a trigger may be to fire before it has misfired.
     * @param misfireThreshold the threshold in milliseconds
     * @return this storage
     */
    public AbstractRedisStorage setMisfireThreshold(int misfireThreshold) {
        this.misfireThreshold = misfireThreshold;
        return this;
    }

    /**
     * Sets how long a scheduler may go without checking in before it's taken as dead.
     * @param clusterCheckInterval the interval in milliseconds
     * @return this storage
     */
    public AbstractRedisStorage setClusterCheckInterval(long clusterCheckInterval) {
        this.clusterCheckInterval = clusterCheckInterval;
        return this;
    }

    /**
     * Attempt to acquire a lock
     * @param jedis a thread-safe Redis connection
     * @return true if lock was successfully acquired; false otherwise
     */
    public boolean lock(T jedis){
        UUID lockId = UUID.randomUUID();
        final String setResponse = jedis.set(redisSchema.lockKey(), lockId.toString(), SetParams.setParams().nx().px(lockTimeout));
        boolean lockAcquired = !isNullOrEmpty(setResponse) && setResponse.equals("OK");
        if(lockAcquired){
            // save the random value used to lock so that we can successfully unlock later
            lockValue = lockId;
        }
        return lockAcquired;
    }

    /**
     * Attempt to acquire lock. If lock cannot be acquired, wait until lock is successfully acquired.
     * @param jedis a thread-safe Redis connection
     */
    public void waitForLock(T jedis){
        waitForLock(jedis, () -> false);
    }

    /**
     * Attempt to acquire lock, waiting until it is acquired, or until the given condition holds.
     * @param jedis a thread-safe Redis connection
     * @param giveUp checked before each wait for the lock: once it holds, waiting stops
     * @return true if the lock was acquired; false if waiting stopped first
     */
    public boolean waitForLock(T jedis, BooleanSupplier giveUp){
        while(!lock(jedis)){
            if (giveUp.getAsBoolean()) {
                return false;
            }
            try {
                logger.debug("Waiting for Redis lock.");
                Thread.sleep(randomInt(75, 125));
            } catch (InterruptedException e) {
                logger.error("Interrupted while waiting for lock.", e);
            }
        }
        return true;
    }

    /**
     * Attempt to remove lock
     * @param jedis a thread-safe Redis connection
     * @return true if lock was successfully removed; false otherwise
     */
    public boolean unlock(T jedis){
        final String currentLock = jedis.get(redisSchema.lockKey());
        if(!isNullOrEmpty(currentLock) && UUID.fromString(currentLock).equals(lockValue)){
            // This is our lock.  We can remove it.
            jedis.del(redisSchema.lockKey());
            return true;
        }
        return false;
    }

    /**
     * Get a random integer within the specified bounds
     * @param min the minimum possible value
     * @param max the maximum possible value
     * @return a random integer between min and max, inclusive
     */
    protected int randomInt(final int min, final int max){
        return new Random().nextInt((max - min) + 1) + min;
    }

    /**
     * Clear (delete!) all scheduling data - all {@link Job}s, {@link Trigger}s {@link Calendar}s.
     * @param jedis a thread-safe Redis connection
     * @throws JobPersistenceException if a job or trigger couldn't be removed
     */
    public void clearAllSchedulingData(T jedis) throws JobPersistenceException {
        // delete triggers
        for (String jobHashKey : jedis.smembers(redisSchema.jobsSet())) {
            removeJob(redisSchema.jobKey(jobHashKey), jedis);
        }

        // delete remaining jobs
        for (String triggerHashKey : jedis.smembers(redisSchema.triggersSet())) {
            removeTrigger(redisSchema.triggerKey(triggerHashKey), jedis);
        }

        // remove calendars
        for (String calendarHashKey : jedis.smembers(redisSchema.calendarsSet())) {
            removeCalendar(redisSchema.calendarName(calendarHashKey), jedis);
        }
    }

    /**
     * Store a job in Redis
     * @param jobDetail the {@link org.quartz.JobDetail} object to be stored
     * @param replaceExisting if true, any existing job with the same group and name as the given job will be overwritten
     * @param jedis a thread-safe Redis connection
     * @throws org.quartz.ObjectAlreadyExistsException if the job exists, and isn't to be replaced
     */
    public abstract void storeJob(JobDetail jobDetail, boolean replaceExisting, T jedis) throws ObjectAlreadyExistsException;

    /**
     * Convert a {@link org.quartz.JobDataMap} to a {@link java.util.HashMap} with String keys and values
     * @param jobDataMap the job data map to be converted
     * @return a map with string keys and values
     */
    protected Map<String, String> getStringDataMap(final JobDataMap jobDataMap){
        Map<String, String> stringMap = new HashMap<>();
        for (Map.Entry<String, Object> entry : jobDataMap.entrySet()) {
            if(entry.getValue() != null){
                stringMap.put(entry.getKey(), entry.getValue().toString());
            }
        }
        return stringMap;
    }

    /**
     * Retrieve a job from redis
     * @param jobKey the job key detailing the identity of the job to be retrieved
     * @param jedis a thread-safe Redis connection
     * @return the {@link org.quartz.JobDetail} of the desired job
     * @throws JobPersistenceException if the job can't be read, as when its class can't be found; a job that doesn't
     * exist gives null
     */
    public JobDetail retrieveJob(JobKey jobKey, T jedis) throws JobPersistenceException{
        final String jobHashKey = redisSchema.jobHashKey(jobKey);
        final String jobDataMapHashKey = redisSchema.jobDataMapHashKey(jobKey);

        final Map<String, String> jobDetailMap = jedis.hgetAll(jobHashKey);
        if(jobDetailMap == null || jobDetailMap.size() == 0){
            // desired job does not exist
            return null;
        }
        final JobDetailImpl jobDetail;
        try {
            jobDetail = mapper.convertValue(jobDetailMap, JobDetailImpl.class);
        } catch (IllegalArgumentException e) {
            // Jackson loads the job's class, and fails this way if it can't be found
            throw new JobPersistenceException(String.format("Could not read job %s: %s", jobKey, e.getMessage()), e);
        }
        jobDetail.setKey(jobKey);

        final Map<String, String> jobData = jedis.hgetAll(jobDataMapHashKey);
        if(jobData != null && !jobData.isEmpty()){
            JobDataMap jobDataMap = new JobDataMap();
            jobDataMap.putAll(jobData);
            jobDetail.setJobDataMap(jobDataMap);
        }

        return jobDetail;
    }


    /**
     * Remove the given job from Redis
     * @param jobKey the job to be removed
     * @param jedis a thread-safe Redis connection
     * @return true if the job was removed; false if it did not exist
     * @throws JobPersistenceException if one of the job's triggers couldn't be removed
     */
    public abstract boolean removeJob(JobKey jobKey, T jedis) throws JobPersistenceException;

    /**
     * Store a trigger in redis
     * @param trigger the trigger to be stored
     * @param replaceExisting true if an existing trigger with the same identity should be replaced
     * @param jedis a thread-safe Redis connection
     * @throws JobPersistenceException if the trigger replaced couldn't be removed
     * @throws ObjectAlreadyExistsException if the trigger exists, and isn't to be replaced
     */
    public abstract void storeTrigger(OperableTrigger trigger, boolean replaceExisting, T jedis) throws JobPersistenceException;

    /**
     * Remove (delete) the <code>{@link org.quartz.Trigger}</code> with the given key.
     * If the associated job is non-durable and has no triggers after the given trigger is removed, the job will be
     * removed, as well.
     * @param triggerKey the key of the trigger to be removed
     * @param jedis a thread-safe Redis connection
     * @return true if the trigger was found and removed
     * @throws JobPersistenceException if the trigger couldn't be read
     */
    public boolean removeTrigger(TriggerKey triggerKey, T jedis) throws JobPersistenceException {
        return removeTrigger(triggerKey, true, jedis);
    }

    /**
     * Remove (delete) the <code>{@link org.quartz.Trigger}</code> with the given key.
     * @param triggerKey the key of the trigger to be removed
     * @param removeNonDurableJob if true, the job associated with the given trigger will be removed if it is non-durable
     *                            and has no other triggers
     * @param jedis a thread-safe Redis connection
     * @return true if the trigger was found and removed
     * @throws JobPersistenceException if the trigger couldn't be read
     */
    protected abstract boolean removeTrigger(TriggerKey triggerKey, boolean removeNonDurableJob, T jedis) throws JobPersistenceException;

    /**
     * Remove a trigger, leaving its job, durable or not: one about to be replaced, or one of a job being removed.
     * @param triggerKey the key of the trigger to be removed
     * @param jedis a thread-safe Redis connection
     * @throws JobPersistenceException if the trigger couldn't be removed
     */
    protected void removeTriggerLeavingJob(TriggerKey triggerKey, T jedis) throws JobPersistenceException {
        removeTrigger(triggerKey, false, jedis);
    }

    /**
     * Remove the triggers of a job being removed, each as {@link #removeTrigger(TriggerKey, JedisCommands)} removes
     * a trigger. Before 2.1, a trigger stored over another for a different job stayed in the old job's set of triggers
     * (#32), so one that now names another job is that job's, and stays.
     * @param jobKey the key of the job being removed
     * @param triggerHashKeys the hash keys in the job's set of triggers
     * @param jedis a thread-safe Redis connection
     * @throws JobPersistenceException if a trigger couldn't be removed
     */
    protected void removeTriggersOfJob(JobKey jobKey, Set<String> triggerHashKeys, T jedis)
            throws JobPersistenceException {
        for (String triggerHashKey : triggerHashKeys) {
            final List<String> triggersJob = jedis.hmget(triggerHashKey, TRIGGER_JOB_NAME, TRIGGER_JOB_GROUP);
            if (jobKey.getName().equals(triggersJob.get(0)) && jobKey.getGroup().equals(triggersJob.get(1))) {
                removeTriggerLeavingJob(redisSchema.triggerKey(triggerHashKey), jedis);
            }
        }
    }

    /**
     * Remove (delete) the <code>{@link org.quartz.Trigger}</code> with the
     * given key, and store the new given one - which must be associated
     * with the same job.
     * @param triggerKey the key of the trigger to be replaced
     * @param newTrigger the replacement trigger
     * @param jedis a thread-safe Redis connection
     * @return true if the target trigger was found, removed, and replaced
     * @throws JobPersistenceException if the new trigger is for another job, or a trigger couldn't be read or stored
     */
    public boolean replaceTrigger(TriggerKey triggerKey, OperableTrigger newTrigger, T jedis) throws JobPersistenceException {
        OperableTrigger oldTrigger = retrieveTrigger(triggerKey, jedis);
        boolean found = oldTrigger != null;
        if(found){
            if(!oldTrigger.getJobKey().equals(newTrigger.getJobKey())){
                throw new JobPersistenceException("New trigger is not related to the same job as the old trigger.");
            }
            removeTrigger(triggerKey, false, jedis);
            storeTrigger(newTrigger, false, jedis);
        }
        return found;
    }

    /**
     * Remove a stored trigger from its calendar's set of triggers, if it has a calendar. Call it before the trigger's
     * hash is deleted or overwritten, as it reads the calendar's name from there.
     * @param triggerHashKey the trigger's hash key
     * @param jedis a thread-safe Redis connection
     */
    protected void leaveCalendar(final String triggerHashKey, T jedis) {
        final String calendarName = jedis.hget(triggerHashKey, TRIGGER_CALENDAR_NAME);
        if (!isNullOrEmpty(calendarName)) {
            jedis.srem(redisSchema.calendarTriggersSetKey(calendarName), triggerHashKey);
        }
    }

    /**
     * Give the triggers on a calendar, dropping from its set of triggers any that no longer exist: before 2.1, a
     * trigger removed stayed in its calendar's set.
     * @param calendarName the calendar's name
     * @param jedis a thread-safe Redis connection
     * @return the hash keys of the triggers on the calendar
     */
    protected Set<String> triggersOnCalendar(final String calendarName, T jedis) {
        final String calendarTriggersSetKey = redisSchema.calendarTriggersSetKey(calendarName);
        final Set<String> triggerHashKeys = new HashSet<>();
        for (final String triggerHashKey : jedis.smembers(calendarTriggersSetKey)) {
            if (jedis.exists(triggerHashKey)) {
                triggerHashKeys.add(triggerHashKey);
            } else {
                jedis.srem(calendarTriggersSetKey, triggerHashKey);
            }
        }
        return triggerHashKeys;
    }

    /**
     * Update the triggers on a calendar just stored, as Quartz's {@code RAMJobStore} does. Each trigger's next fire
     * time follows the calendar, and a trigger waiting for it, paused or blocked waits, in the same state, for the new
     * time. One acquired fires as acquired, under the new calendar, and one complete or in error stays so. One the
     * calendar leaves no fire time is complete, as one a misfire leaves none is.
     * @param calendarName the calendar's name
     * @param calendar the calendar
     * @param jedis a thread-safe Redis connection
     * @throws JobPersistenceException if a trigger couldn't be retrieved
     */
    protected void updateTriggersOnCalendar(final String calendarName, final Calendar calendar, T jedis)
            throws JobPersistenceException {
        for (final String triggerHashKey : triggersOnCalendar(calendarName, jedis)) {
            final OperableTrigger trigger = retrieveTrigger(redisSchema.triggerKey(triggerHashKey), jedis);
            trigger.updateWithNewCalendar(calendar, misfireThreshold);
            final Date nextFireTime = trigger.getNextFireTime();
            jedis.hset(triggerHashKey, TRIGGER_NEXT_FIRE_TIME,
                    nextFireTime != null ? Long.toString(nextFireTime.getTime()) : "");
            for (final RedisTriggerState state : SCHEDULED_STATES) {
                final String triggerStateKey = redisSchema.triggerStateKey(state);
                if (jedis.zscore(triggerStateKey, triggerHashKey) != null) {
                    if (nextFireTime != null) {
                        // only its score changes: the trigger keeps its state, and any lock
                        jedis.zadd(triggerStateKey, nextFireTime.getTime(), triggerHashKey);
                    } else {
                        setTriggerState(RedisTriggerState.COMPLETED, (double) System.currentTimeMillis(),
                                triggerHashKey, jedis);
                        signaler.notifySchedulerListenersFinalized(trigger);
                    }
                    break;
                }
            }
        }
    }

    /**
     * Retrieve a trigger from Redis
     * @param triggerKey the trigger key
     * @param jedis a thread-safe Redis connection
     * @return the requested {@link org.quartz.spi.OperableTrigger} if it exists; null if it does not
     * @throws JobPersistenceException if the trigger's class can't be found, or the trigger can't be read
     */
    public OperableTrigger retrieveTrigger(TriggerKey triggerKey, T jedis) throws JobPersistenceException{
        final String triggerHashKey = redisSchema.triggerHashKey(triggerKey);
        Map<String, String> triggerMap = jedis.hgetAll(triggerHashKey);
        if(triggerMap == null || triggerMap.isEmpty()){
            logger.debug(String.format("No trigger exists for key %s", triggerHashKey));
            return null;
        }
        Class triggerClass;
        try {
            triggerClass = Class.forName(triggerMap.get(TRIGGER_CLASS));
        } catch (ClassNotFoundException e) {
            throw new JobPersistenceException(String.format("Could not find class %s for trigger.", triggerMap.get(TRIGGER_CLASS)), e);
        }
        triggerMap.remove(TRIGGER_CLASS);
        final OperableTrigger operableTrigger;
        try {
            operableTrigger = (OperableTrigger) mapper.convertValue(triggerMap, triggerClass);
        } catch (IllegalArgumentException e) {
            throw new JobPersistenceException(
                    String.format("Could not read trigger %s: %s", triggerKey, e.getMessage()), e);
        }
        operableTrigger.setFireInstanceId(schedulerInstanceId + "-" + operableTrigger.getKey() + "-" + operableTrigger.getStartTime().getTime());
        final Map<String, String> jobData = jedis.hgetAll(redisSchema.triggerDataMapHashKey(triggerKey));
        if (jobData != null && !jobData.isEmpty()){
            JobDataMap jobDataMap = new JobDataMap();
            jobDataMap.putAll(jobData);
            operableTrigger.setJobDataMap(jobDataMap);
        }
        return operableTrigger;
    }

    /**
     * Retrieve triggers associated with the given job
     * @param jobKey the job for which to retrieve triggers
     * @param jedis a thread-safe Redis connection
     * @return a list of triggers associated with the given job
     * @throws JobPersistenceException if a trigger's class can't be found
     */
    public List<OperableTrigger> getTriggersForJob(JobKey jobKey, T jedis) throws JobPersistenceException {
        final String jobTriggerSetKey = redisSchema.jobTriggersSetKey(jobKey);
        final Set<String> triggerHashKeys = jedis.smembers(jobTriggerSetKey);
        List<OperableTrigger> triggers = new ArrayList<>();
        for (String triggerHashKey : triggerHashKeys) {
            triggers.add(retrieveTrigger(redisSchema.triggerKey(triggerHashKey), jedis));
        }
        return  triggers;
    }


    /**
     * Unsets the state of the given trigger key by removing the trigger from all trigger state sets.
     * @param triggerHashKey the redis key of the desired trigger hash
     * @param jedis a thread-safe Redis connection
     * @return true if the trigger was removed, false if the trigger was stateless
     * @throws org.quartz.JobPersistenceException if the unset operation failed
     */
    public abstract boolean unsetTriggerState(final String triggerHashKey, T jedis) throws JobPersistenceException;

    /**
     * Store what firing has changed in the given trigger, other than its next fire time, as {@link #storeTrigger} stores it:
     * its previous fire time, which is the time this firing was scheduled for, and its number of firings, for a trigger
     * that counts them, such as a simple trigger. A simple trigger's misfire instructions use the count to work out how
     * many repeats it has left.
     * @param trigger a trigger that has just fired
     * @param triggerHashKey the trigger's hash key
     * @param jedis a thread-safe Redis connection
     */
    protected void storeTriggered(final OperableTrigger trigger, final String triggerHashKey, T jedis) {
        final Map<String, String> triggerMap = mapper.convertValue(trigger, new TypeReference<HashMap<String, String>>() {});
        final Map<String, String> fields = new HashMap<>();
        for (final String field : new String[] {TRIGGER_PREVIOUS_FIRE_TIME, TRIGGER_TIMES_TRIGGERED}) {
            final String value = triggerMap.get(field);
            if (value != null) {
                fields.put(field, value);
            }
        }
        if (!fields.isEmpty()) {
            jedis.hset(triggerHashKey, fields);
        }
    }

    /**
     * Set a trigger state by adding the trigger to the relevant sorted set, using its next fire time as the score.
     * @param state the new state to be set
     * @param score the trigger's next fire time
     * @param triggerHashKey the trigger hash key
     * @param jedis a thread-safe Redis connection
     * @return true if set, false if the trigger was already a member of the given state's sorted set and its score was updated
     * @throws JobPersistenceException if the set operation fails
     */
    public boolean setTriggerState(final RedisTriggerState state, final double score, final String triggerHashKey, T jedis) throws JobPersistenceException{
        boolean success = false;
        if(state != null){
            unsetTriggerState(triggerHashKey, jedis);
            success = jedis.zadd(redisSchema.triggerStateKey(state), score, triggerHashKey) == 1;
        }
        return success;
    }

    /**
     * Move a trigger out of the error state: to paused if its group is paused, and otherwise to waiting, as Quartz's
     * own stores do. A trigger in any other state is left as it is. This follows Lucee's fork of this project.
     * @param triggerKey the key of the trigger to reset
     * @param jedis a thread-safe Redis connection
     * @throws JobPersistenceException if the trigger's state can't be set
     */
    public void resetTriggerFromErrorState(final TriggerKey triggerKey, T jedis) throws JobPersistenceException {
        final String triggerHashKey = redisSchema.triggerHashKey(triggerKey);
        final Double score = jedis.zscore(redisSchema.triggerStateKey(RedisTriggerState.ERROR), triggerHashKey);
        if (score == null) {
            return;
        }
        final boolean groupPaused = jedis.sismember(redisSchema.pausedTriggerGroupsSet(), redisSchema.triggerGroupSetKey(triggerKey));
        setTriggerState(groupPaused ? RedisTriggerState.PAUSED : RedisTriggerState.WAITING, score, triggerHashKey, jedis);
    }

    /**
     * Check if the job identified by the given key exists in storage
     * @param jobKey the key of the desired job
     * @param jedis a thread-safe Redis connection
     * @return true if the job exists; false otherwise
     */
    public boolean checkExists(JobKey jobKey, T jedis){
        return jedis.exists(redisSchema.jobHashKey(jobKey));
    }

    /**
     * Check if the trigger identified by the given key exists
     * @param triggerKey the key of the desired trigger
     * @param jedis a thread-safe Redis connection
     * @return true if the trigger exists; false otherwise
     */
    public boolean checkExists(TriggerKey triggerKey, T jedis){
        return jedis.exists(redisSchema.triggerHashKey(triggerKey));
    }


    /**
     * Store a {@link org.quartz.Calendar}
     * @param name the name of the calendar
     * @param calendar the calendar object to be stored
     * @param replaceExisting if true, any existing calendar with the same name will be overwritten
     * @param updateTriggers if true, any existing triggers associated with the calendar will be updated
     * @param jedis a thread-safe Redis connection
     * @throws JobPersistenceException if the calendar exists and isn't to be replaced, can't be converted to JSON, or
     * a trigger on it couldn't be read
     */
    public abstract void storeCalendar(String name, Calendar calendar, boolean replaceExisting, boolean updateTriggers, T jedis) throws JobPersistenceException;

    /**
     * Remove (delete) the <code>{@link org.quartz.Calendar}</code> with the given name.
     * @param calendarName the name of the calendar to be removed
     * @param jedis a thread-safe Redis connection
     * @return true if a calendar with the given name was found and removed
     * @throws JobPersistenceException if a trigger is on the calendar
     */
    public abstract boolean removeCalendar(String calendarName, T jedis) throws JobPersistenceException;

    /**
     * Retrieve a calendar
     * @param name the name of the calendar to be retrieved
     * @param jedis a thread-safe Redis connection
     * @return the desired calendar if it exists; null otherwise
     * @throws JobPersistenceException if the calendar's class can't be found, or its JSON can't be read
     */
    public Calendar retrieveCalendar(String name, T jedis) throws JobPersistenceException{
        final String calendarHashKey = redisSchema.calendarHashKey(name);
        Calendar calendar;
        try{
            final Map<String, String> calendarMap = jedis.hgetAll(calendarHashKey);
            if(calendarMap == null || calendarMap.isEmpty()){
                return null;
            }
            final Class<?> calendarClass = Class.forName(calendarMap.get(CALENDAR_CLASS));
            calendar = (Calendar) mapper.readValue(calendarMap.get(CALENDAR_JSON), calendarClass);
        } catch (ClassNotFoundException e) {
            logger.error("Class not found for calendar " + name);
            throw new JobPersistenceException(e.getMessage(), e);
        } catch (IOException e) {
            logger.error("Unable to deserialize calendar json for calendar " + name);
            throw new JobPersistenceException(e.getMessage(), e);
        }
        return  calendar;
    }

    /**
     * Get the number of stored jobs
     * @param jedis a thread-safe Redis connection
     * @return the number of jobs currently persisted in the jobstore
     */
    public int getNumberOfJobs(T jedis){
        return (int) jedis.scard(redisSchema.jobsSet());
    }

    /**
     * Get the number of stored triggers
     * @param jedis a thread-safe Redis connection
     * @return the number of triggers currently persisted in the jobstore
     */
    public int getNumberOfTriggers(T jedis){
        return (int) jedis.scard(redisSchema.triggersSet());
    }

    /**
     * Get the number of stored calendars
     * @param jedis a thread-safe Redis connection
     * @return the number of calendars currently persisted in the jobstore
     */
    public int getNumberOfCalendars(T jedis){
        return (int) jedis.scard(redisSchema.calendarsSet());
    }

    /**
     * Get the keys of all of the <code>{@link org.quartz.Job}</code> s that have the given group name.
     * @param matcher the matcher with which to compare group names
     * @param jedis a thread-safe Redis connection
     * @return the set of all JobKeys which have the given group name
     */
    public abstract Set<JobKey> getJobKeys(GroupMatcher<JobKey> matcher, T jedis);

    /**
     * Get the names of all of the <code>{@link org.quartz.Trigger}</code> s that have the given group name.
     * @param matcher the matcher with which to compare group names
     * @param jedis a thread-safe Redis connection
     * @return the set of all TriggerKeys which have the given group name
     */
    public abstract Set<TriggerKey> getTriggerKeys(GroupMatcher<TriggerKey> matcher, T jedis);

    /**
     * Get the names of all of the <code>{@link org.quartz.Job}</code> groups.
     * @param jedis a thread-safe Redis connection
     * @return the names of all of the job groups or an empty list if no job groups exist
     */
    public List<String> getJobGroupNames(T jedis){
        final Set<String> groupsSet = jedis.smembers(redisSchema.jobGroupsSet());
        List<String> groups = new ArrayList<>(groupsSet.size());
        for (String group : groupsSet) {
            groups.add(redisSchema.jobGroup(group));
        }
        return groups;
    }

    /**
     * Get the names of all of the <code>{@link org.quartz.Trigger}</code> groups.
     * @param jedis a thread-safe Redis connection
     * @return the names of all trigger groups or an empty list if no trigger groups exist
     */
    public List<String> getTriggerGroupNames(T jedis){
        final Set<String> groupsSet = jedis.smembers(redisSchema.triggerGroupsSet());
        List<String> groups = new ArrayList<>(groupsSet.size());
        for (String group : groupsSet) {
            groups.add(redisSchema.triggerGroup(group));
        }
        return groups;
    }

    /**
     * Get the names of all of the <code>{@link org.quartz.Calendar}</code> s in the <code>JobStore</code>.
     * @param jedis a thread-safe Redis connection
     * @return the names of all calendars or an empty list if no calendars exist
     */
    public List<String> getCalendarNames(T jedis){
        final Set<String> calendarsSet = jedis.smembers(redisSchema.calendarsSet());
        List<String> calendars = new ArrayList<>(calendarsSet.size());
        for (String group : calendarsSet) {
            calendars.add(redisSchema.calendarName(group));
        }
        return calendars;
    }

    /**
     * Get the current state of the identified <code>{@link org.quartz.Trigger}</code>.
     * @param triggerKey the key of the desired trigger
     * @param jedis a thread-safe Redis connection
     * @return the state of the trigger
     */
    public abstract Trigger.TriggerState getTriggerState(TriggerKey triggerKey, T jedis);

    /**
     * Pause the trigger with the given key
     * @param triggerKey the key of the trigger to be paused
     * @param jedis a thread-safe Redis connection
     * @throws JobPersistenceException if the desired trigger does not exist
     */
    public abstract void pauseTrigger(TriggerKey triggerKey, T jedis) throws JobPersistenceException;


    /**
     * Pause all of the <code>{@link org.quartz.Trigger}s</code> in the given group.
     * @param matcher matcher for the trigger groups to be paused
     * @param jedis a thread-safe Redis connection
     * @return a collection of names of trigger groups which were matched and paused
     * @throws JobPersistenceException if a trigger's state couldn't be changed
     */
    public abstract Collection<String> pauseTriggers(GroupMatcher<TriggerKey> matcher, T jedis) throws JobPersistenceException;

    /**
     * Pause a job by pausing all of its triggers
     * @param jobKey the key of the job to be paused
     * @param jedis a thread-safe Redis connection
     * @throws JobPersistenceException if a trigger couldn't be read, or its state changed
     */
    public void pauseJob(JobKey jobKey, T jedis) throws JobPersistenceException {
        for (OperableTrigger trigger : getTriggersForJob(jobKey, jedis)) {
            pauseTrigger(trigger.getKey(), jedis);
        }
    }

    /**
     * Pause all of the <code>{@link org.quartz.Job}s</code> in the given group - by pausing all of their
     * <code>Trigger</code>s.
     * @param groupMatcher the mather which will determine which job group should be paused
     * @param jedis a thread-safe Redis connection
     * @return a collection of names of job groups which have been paused
     * @throws JobPersistenceException if a trigger couldn't be read, or its state changed
     */
    public abstract Collection<String> pauseJobs(GroupMatcher<JobKey> groupMatcher, T jedis) throws JobPersistenceException;

    /**
     * Resume (un-pause) a {@link org.quartz.Trigger}
     * @param triggerKey the key of the trigger to be resumed
     * @param jedis a thread-safe Redis connection
     * @throws JobPersistenceException if the trigger couldn't be read or stored
     */
    public abstract void resumeTrigger(TriggerKey triggerKey, T jedis) throws JobPersistenceException;

    /**
     * Determine whether or not the given trigger has misfired.
     * If so, notify the {@link org.quartz.spi.SchedulerSignaler} and update the trigger.
     * @param trigger the trigger to check for misfire
     * @param jedis a thread-safe Redis connection
     * @return false if the trigger has misfired; true otherwise
     * @throws JobPersistenceException if the trigger couldn't be stored
     */
    protected boolean applyMisfire(OperableTrigger trigger, T jedis) throws JobPersistenceException {
        long misfireTime = System.currentTimeMillis();
        if(misfireThreshold > 0){
            misfireTime -= misfireThreshold;
        }
        final Date nextFireTime = trigger.getNextFireTime();
        if(nextFireTime == null || nextFireTime.getTime() > misfireTime
                || trigger.getMisfireInstruction() == Trigger.MISFIRE_INSTRUCTION_IGNORE_MISFIRE_POLICY){
            return false;
        }

        Calendar calendar = null;
        if(trigger.getCalendarName() != null){
            calendar = retrieveCalendar(trigger.getCalendarName(), jedis);
        }
        signaler.notifyTriggerListenersMisfired((OperableTrigger) trigger.clone());

        trigger.updateAfterMisfire(calendar);

        storeTrigger(trigger, true, jedis);
        if(trigger.getNextFireTime() == null){
            setTriggerState(RedisTriggerState.COMPLETED, (double) System.currentTimeMillis(), redisSchema.triggerHashKey(trigger.getKey()), jedis);
            signaler.notifySchedulerListenersFinalized(trigger);
        }
        else if(nextFireTime.equals(trigger.getNextFireTime())){
            return false;
        }
        return true;
    }

    /**
     * Resume (un-pause) all of the <code>{@link org.quartz.Trigger}s</code> in the given group.
     * @param matcher matcher for the trigger groups to be resumed
     * @param jedis a thread-safe Redis connection
     * @return the names of trigger groups which were resumed
     * @throws JobPersistenceException if a trigger couldn't be read or stored
     */
    public abstract Collection<String> resumeTriggers(GroupMatcher<TriggerKey> matcher, T jedis) throws JobPersistenceException;

    /**
     * Retrieve all currently paused trigger groups
     * @param jedis a thread-safe Redis connection
     * @return a set containing the names of all currently paused trigger groups
     */
    public Set<String> getPausedTriggerGroups(T jedis){
        final Set<String> triggerGroupSetKeys = jedis.smembers(redisSchema.pausedTriggerGroupsSet());
        Set<String> names = new HashSet<>(triggerGroupSetKeys.size());
        for (String triggerGroupSetKey : triggerGroupSetKeys) {
            names.add(redisSchema.triggerGroup(triggerGroupSetKey));
        }
        return names;
    }

    /**
     * Resume (un-pause) the <code>{@link org.quartz.Job}</code> with the given key.
     * @param jobKey the key of the job to be resumed
     * @param jedis a thread-safe Redis connection
     * @throws JobPersistenceException if a trigger couldn't be read or stored
     */
    public void resumeJob(JobKey jobKey, T jedis) throws JobPersistenceException {
        for (OperableTrigger trigger : getTriggersForJob(jobKey, jedis)) {
            resumeTrigger(trigger.getKey(), jedis);
        }
    }

    /**
     * Resume (un-pause) all of the <code>{@link org.quartz.Job}s</code> in the given group.
     * @param matcher the matcher with which to compare job group names
     * @param jedis a thread-safe Redis connection
     * @return the set of job groups which were matched and resumed
     * @throws JobPersistenceException if a trigger couldn't be read or stored
     */
    public abstract Collection<String> resumeJobs(GroupMatcher<JobKey> matcher, T jedis) throws JobPersistenceException;

    /**
     * Pause all triggers - equivalent of calling <code>pauseTriggerGroup(group)</code> on every group.
     * @param jedis a thread-safe Redis connection
     * @throws JobPersistenceException if a trigger's state couldn't be changed
     */
    public void pauseAll(T jedis) throws JobPersistenceException {
        for (String triggerGroupSet : jedis.smembers(redisSchema.triggerGroupsSet())) {
            pauseTriggers(GroupMatcher.triggerGroupEquals(redisSchema.triggerGroup(triggerGroupSet)), jedis);
        }
    }

    /**
     * Resume (un-pause) all triggers - equivalent of calling <code>resumeTriggerGroup(group)</code> on every group.
     * @param jedis a thread-safe Redis connection
     * @throws JobPersistenceException if a trigger couldn't be read or stored
     */
    public void resumeAll(T jedis) throws JobPersistenceException {
        for (String triggerGroupSet : jedis.smembers(redisSchema.triggerGroupsSet())) {
            resumeTriggers(GroupMatcher.triggerGroupEquals(redisSchema.triggerGroup(triggerGroupSet)), jedis);
        }
    }

    /**
     * Determine if the scheduler run with the given id has checked in within the cluster check interval
     * @param instanceId the run's id, or the instance id with which an earlier version checked in
     * @param jedis a thread-safe Redis connection
     * @return true if the run has checked in within the cluster check interval
     */
    protected boolean isActiveInstance(String instanceId, T jedis) {
        return System.currentTimeMillis() - getLastInstanceActiveTime(instanceId, jedis) < clusterCheckInterval;
    }

    /**
     * Release triggers from the given current state to the new state if the lock on them has expired, or the
     * scheduler holding it hasn't checked in within the cluster check interval
     * @param currentState the current state of the orphaned trigger
     * @param newState the new state of the orphaned trigger
     * @param jedis a thread-safe Redis connection
     * @throws JobPersistenceException if a trigger's state couldn't be changed
     */
    protected void releaseOrphanedTriggers(RedisTriggerState currentState, RedisTriggerState newState, T jedis) throws JobPersistenceException {
        for (Tuple triggerTuple : jedis.zrangeWithScores(redisSchema.triggerStateKey(currentState), 0, -1)) {
            final String lockId = jedis.get(redisSchema.triggerLockKey(redisSchema.triggerKey(triggerTuple.getElement())));
            if(isNullOrEmpty(lockId) || !isActiveInstance(lockId, jedis)){
                // Lock key has expired. We can safely alter the trigger's state.
                logger.debug(String.format("Changing state of orphaned trigger %s from %s to %s.", triggerTuple.getElement(), currentState, newState));
                setTriggerState(newState, triggerTuple.getScore(), triggerTuple.getElement(), jedis);
            }
        }
    }

    /**
     * Release triggers from the given blocked state to the new state unless their job is blocked by a scheduler run
     * that has checked in within the cluster check interval, so that a non-concurrent job's triggers stay blocked for
     * as long as it runs, however long that is, and are released once the run running it stops
     * @param currentState the blocked state of the triggers to be released
     * @param newState the state to release them to
     * @param jedis a thread-safe Redis connection
     * @throws JobPersistenceException if a trigger's state couldn't be changed
     */
    protected void releaseBlockedTriggers(RedisTriggerState currentState, RedisTriggerState newState, T jedis)
            throws JobPersistenceException {
        for (Tuple triggerTuple : jedis.zrangeWithScores(redisSchema.triggerStateKey(currentState), 0, -1)) {
            final List<String> job = jedis.hmget(triggerTuple.getElement(), TRIGGER_JOB_NAME, TRIGGER_JOB_GROUP);
            // a trigger whose hash is gone has no job to wait for
            if (job.get(0) == null
                    || !isBlockedJob(redisSchema.jobHashKey(new JobKey(job.get(0), job.get(1))), jedis)) {
                logger.debug(String.format("Changing state of blocked trigger %s from %s to %s.",
                        triggerTuple.getElement(), currentState, newState));
                setTriggerState(newState, triggerTuple.getScore(), triggerTuple.getElement(), jedis);
            }
        }
    }

    /**
     * Release the triggers held by scheduler runs that have stopped checking in: whenever a run's check-in has lapsed,
     * and otherwise every {@link #TRIGGER_LOCK_TIMEOUT}. An acquired trigger is released if its run has stopped or its
     * lock has expired, and a blocked trigger if its job isn't blocked by a run that's still checking in. The jobs
     * that request recovery, and were running in a run that has lapsed, or whose check-in is gone, are run again. A
     * lapsed run's check-in is then removed. A scheduler restarted is another run, so what it held before the restart
     * is released once its last run lapses, whatever its instance id.
     * @param jedis a thread-safe Redis connection
     * @throws JobPersistenceException if a trigger's state couldn't be changed
     */
    protected void releaseTriggersCron(T jedis) throws JobPersistenceException {
        final long now = System.currentTimeMillis();
        final List<String> lapsedRuns = new ArrayList<>();
        final Map<String, String> checkIns = jedis.hgetAll(redisSchema.lastInstanceActiveTime());
        for (Map.Entry<String, String> checkIn : checkIns.entrySet()) {
            if (now - Long.parseLong(checkIn.getValue()) >= clusterCheckInterval) {
                lapsedRuns.add(checkIn.getKey());
            }
        }
        if (!lapsedRuns.isEmpty() || isTriggerLockTimeoutExceeded(jedis)) {
            releaseOrphanedTriggers(RedisTriggerState.ACQUIRED, RedisTriggerState.WAITING, jedis);
            releaseBlockedTriggers(RedisTriggerState.BLOCKED, RedisTriggerState.WAITING, jedis);
            releaseBlockedTriggers(RedisTriggerState.PAUSED_BLOCKED, RedisTriggerState.PAUSED, jedis);
            recoverJobs(checkIns.keySet(), lapsedRuns, jedis);
            settLastTriggerReleaseTime(now, jedis);
        }
        for (String lapsedRun : lapsedRuns) {
            removeLastInstanceActiveTime(lapsedRun, jedis);
        }
    }

    /**
     * Record a firing of a job that requests recovery, so that the job is run again if this scheduler run stops before
     * it completes
     * @param firing the firing
     * @param jedis a thread-safe Redis connection
     * @throws JobPersistenceException if the firing couldn't be recorded
     */
    protected void recordFiring(TriggerFiredBundle firing, T jedis) throws JobPersistenceException {
        if (!firing.getJobDetail().requestsRecovery()) {
            return;
        }
        final OperableTrigger trigger = firing.getTrigger();
        final Map<String, String> record = new HashMap<>();
        record.put(FIRING_RUN, runId);
        record.put(FIRING_TRIGGER_NAME, trigger.getKey().getName());
        record.put(FIRING_TRIGGER_GROUP, trigger.getKey().getGroup());
        record.put(FIRING_JOB_NAME, trigger.getJobKey().getName());
        record.put(FIRING_JOB_GROUP, trigger.getJobKey().getGroup());
        record.put(FIRING_FIRE_TIME, Long.toString(firing.getFireTime().getTime()));
        record.put(FIRING_SCHEDULED_FIRE_TIME, Long.toString(firing.getScheduledFireTime().getTime()));
        record.put(FIRING_PRIORITY, Integer.toString(trigger.getPriority()));
        try {
            jedis.hset(redisSchema.firedTriggersHashKey(), trigger.getFireInstanceId(),
                    mapper.writeValueAsString(record));
        } catch (JsonProcessingException e) {
            throw new JobPersistenceException(
                    String.format("Could not record the firing of trigger %s.", trigger.getKey()), e);
        }
    }

    /**
     * Remove the record of a firing once its job has completed
     * @param trigger the trigger that fired the job
     * @param job the job, as it was when the trigger fired it
     * @param jedis a thread-safe Redis connection
     */
    protected void removeFiring(OperableTrigger trigger, JobDetail job, T jedis) {
        if (job.requestsRecovery() && trigger.getFireInstanceId() != null) {
            jedis.hdel(redisSchema.firedTriggersHashKey(), trigger.getFireInstanceId());
        }
    }

    /**
     * Run again the jobs that request recovery and were running in scheduler runs that have stopped: those whose
     * check-in has lapsed, or is gone. As in Quartz's JDBC store, each is run by a trigger of its own in
     * {@link Scheduler#DEFAULT_RECOVERY_GROUP}, which fires at once, at the time the job was meant to run, with the
     * data of the trigger that fired the job, and that trigger's name, group and fire times.
     * @param checkIns the scheduler runs that have checked in
     * @param lapsedRuns those of them whose check-in has lapsed
     * @param jedis a thread-safe Redis connection
     */
    protected void recoverJobs(Set<String> checkIns, List<String> lapsedRuns, T jedis) {
        for (Map.Entry<String, String> firing : jedis.hgetAll(redisSchema.firedTriggersHashKey()).entrySet()) {
            try {
                final Map<String, String> record = mapper.readValue(firing.getValue(), new TypeReference<>() {});
                final String run = record.get(FIRING_RUN);
                if (checkIns.contains(run) && !lapsedRuns.contains(run)) {
                    continue;
                }
                recoverJob(firing.getKey(), record, jedis);
            } catch (JsonProcessingException | JobPersistenceException | IllegalArgumentException e) {
                logger.error(String.format("Could not run again the job fired as %s.", firing.getKey()), e);
            }
            jedis.hdel(redisSchema.firedTriggersHashKey(), firing.getKey());
        }
    }

    private void recoverJob(String fireInstanceId, Map<String, String> firing, T jedis)
            throws JobPersistenceException {
        final JobKey jobKey = new JobKey(firing.get(FIRING_JOB_NAME), firing.get(FIRING_JOB_GROUP));
        if (!jedis.exists(redisSchema.jobHashKey(jobKey))) {
            logger.warn(String.format("Job %s, fired as %s, no longer exists, so it isn't run again.",
                    jobKey, fireInstanceId));
            return;
        }
        final TriggerKey triggerKey = new TriggerKey(firing.get(FIRING_TRIGGER_NAME), firing.get(FIRING_TRIGGER_GROUP));
        final String scheduledFireTime = firing.get(FIRING_SCHEDULED_FIRE_TIME);
        final SimpleTriggerImpl trigger = new SimpleTriggerImpl();
        // not the fire instance id: its run id has a colon, the keys' delimiter, which a trigger's name can't have
        trigger.setKey(new TriggerKey("recover_" + UUID.randomUUID().toString().replace("-", ""),
                Scheduler.DEFAULT_RECOVERY_GROUP));
        trigger.setJobKey(jobKey);
        trigger.setStartTime(new Date(Long.parseLong(scheduledFireTime)));
        trigger.setMisfireInstruction(SimpleTrigger.MISFIRE_INSTRUCTION_IGNORE_MISFIRE_POLICY);
        trigger.setPriority(Integer.parseInt(firing.get(FIRING_PRIORITY)));
        final JobDataMap jobDataMap = new JobDataMap();
        jobDataMap.putAll(jedis.hgetAll(redisSchema.triggerDataMapHashKey(triggerKey)));
        jobDataMap.put(Scheduler.FAILED_JOB_ORIGINAL_TRIGGER_NAME, triggerKey.getName());
        jobDataMap.put(Scheduler.FAILED_JOB_ORIGINAL_TRIGGER_GROUP, triggerKey.getGroup());
        jobDataMap.put(Scheduler.FAILED_JOB_ORIGINAL_TRIGGER_FIRETIME_IN_MILLISECONDS, firing.get(FIRING_FIRE_TIME));
        jobDataMap.put(Scheduler.FAILED_JOB_ORIGINAL_TRIGGER_SCHEDULED_FIRETIME_IN_MILLISECONDS, scheduledFireTime);
        trigger.setJobDataMap(jobDataMap);
        trigger.computeFirstFireTime(null);
        storeTrigger(trigger, false, jedis);
        logger.info(String.format("Job %s, fired as %s by a scheduler that has stopped, is run again by trigger %s.",
                jobKey, fireInstanceId, trigger.getKey()));
    }

    /**
     * Determine if the last trigger release time exceeds the trigger lock timeout.
     * @param jedis a thread-safe Redis connection
     * @return if the last trigger release time exceeds the trigger lock timeout.
     */
    protected boolean isTriggerLockTimeoutExceeded(T jedis) {
        return System.currentTimeMillis() - getLastTriggersReleaseTime(jedis) > TRIGGER_LOCK_TIMEOUT;
    }

    /**
     * Retrieve the last time (in milliseconds) that orphaned triggers were released
     * @param jedis a thread-safe Redis connection
     * @return a unix timestamp in milliseconds
     */
    protected long getLastTriggersReleaseTime(T jedis){
        final String lastReleaseTime = jedis.get(redisSchema.lastTriggerReleaseTime());
        if(lastReleaseTime == null){
            return 0;
        }
        return Long.parseLong(lastReleaseTime);
    }

    /**
     * Set the last time at which orphaned triggers were released
     * @param time a unix timestamp in milliseconds
     * @param jedis a thread-safe Redis connection
     */
    protected void settLastTriggerReleaseTime(long time, T jedis){
        jedis.set(redisSchema.lastTriggerReleaseTime(), Long.toString(time));
    }

    /**
     * Retrieve the last time (in milliseconds) that the instance was active
     * @param instanceId The instance to check
     * @param jedis a thread-safe Redis connection
     * @return a unix timestamp in milliseconds
     */
    protected long getLastInstanceActiveTime(String instanceId, T jedis){
        final String lastActiveTime = jedis.hget(redisSchema.lastInstanceActiveTime(), instanceId);
        if(lastActiveTime == null){
            return 0;
        }
        return Long.parseLong(lastActiveTime);
    }

    /**
     * Set the last time at which this instance was active
     * @param instanceId the instance's id
     * @param time a unix timestamp in milliseconds
     * @param jedis a thread-safe Redis connection
     */
    protected void setLastInstanceActiveTime(String instanceId, long time, T jedis){
        jedis.hset(redisSchema.lastInstanceActiveTime(), instanceId, Long.toString(time));
    }

    /**
     * Remove the given instance from the hash
     * @param instanceId The instance id to remove
     * @param jedis a thread-safe Redis connection
     */
    protected void removeLastInstanceActiveTime(String instanceId, T jedis){
        jedis.hdel(redisSchema.lastInstanceActiveTime(), instanceId);
    }

    /**
     * Determine if the given job is blocked by an active instance
     * @param jobHashKey the job in question
     * @param jedis a thread-safe Redis connection
     * @return true if the given job is blocked by an active instance
     */
    protected boolean isBlockedJob(String jobHashKey, T jedis) {
        JobKey jobKey = redisSchema.jobKey(jobHashKey);
        return jedis.sismember(redisSchema.blockedJobsSet(), jobHashKey) &&
                isActiveInstance(jedis.get(redisSchema.jobBlockedKey(jobKey)), jedis);
    }

    /**
     * Determine if the given job class disallows concurrent execution
     * @param jobClass the job class in question
     * @return true if concurrent execution is NOT allowed; false if concurrent execution IS allowed
     */
    protected boolean isJobConcurrentExecutionDisallowed(Class<? extends Job> jobClass){
        return ClassUtils.isAnnotationPresent(jobClass, DisallowConcurrentExecution.class);
    }

    /**
     * Lock the trigger with the given key to this scheduler run
     * @param triggerKey the key of the desired trigger
     * @param jedis a thread-safe Redis connection
     * @return true if lock was acquired successfully; false otherwise
     */
    protected boolean lockTrigger(TriggerKey triggerKey, T jedis){
        return "OK".equals(jedis.set(redisSchema.triggerLockKey(triggerKey), runId,
                SetParams.setParams().nx().px(TRIGGER_LOCK_TIMEOUT)));
    }

    /**
     * Determine if this scheduler run holds the lock on the given trigger: if it acquired the trigger, and no other
     * scheduler has since taken this run as stopped and released it
     * @param triggerKey the key of the trigger
     * @param jedis a thread-safe Redis connection
     * @return true if this run holds the trigger's lock
     */
    protected boolean holdsTrigger(TriggerKey triggerKey, T jedis) {
        return runId.equals(jedis.get(redisSchema.triggerLockKey(triggerKey)));
    }

    /**
     * Release those of the given triggers that this scheduler run still holds acquired, so that another scheduler can
     * fire them at once, rather than once this run's check-in lapses
     * @param triggerKeys the keys of the triggers that this run acquired, and hasn't fired or released
     * @param jedis a thread-safe Redis connection
     * @throws JobPersistenceException if a trigger's state couldn't be changed
     */
    public void releaseAcquiredTriggers(Collection<TriggerKey> triggerKeys, T jedis) throws JobPersistenceException {
        for (TriggerKey triggerKey : triggerKeys) {
            final String triggerHashKey = redisSchema.triggerHashKey(triggerKey);
            final Double score = jedis.zscore(redisSchema.triggerStateKey(RedisTriggerState.ACQUIRED), triggerHashKey);
            if (score != null && holdsTrigger(triggerKey, jedis)) {
                logger.debug(String.format("Releasing trigger %s, acquired by this scheduler.", triggerHashKey));
                setTriggerState(RedisTriggerState.WAITING, score, triggerHashKey, jedis);
            }
        }
    }

    /**
     * Check this scheduler run in, so that the other schedulers sharing the store don't take it as stopped
     * @param jedis a thread-safe Redis connection
     */
    public void checkIn(T jedis) {
        setLastInstanceActiveTime(runId, System.currentTimeMillis(), jedis);
    }

    /**
     * Get a handle to the next trigger to be fired, and mark it as 'reserved'
     * by the calling scheduler.
     * <p>
     * A trigger that can't be read, or whose job can't be, is put in the error state, and the rest are still
     * acquired, as in Quartz's JDBC store. Once the cause is fixed, the trigger fires again when it's reset with
     * {@link org.quartz.Scheduler#resetTriggerFromErrorState(TriggerKey)}.
     *
     * @param noLaterThan If > 0, the JobStore should only return a Trigger
     *                    that will fire no later than the time represented in this value as
     *                    milliseconds.
     * @param maxCount  the maximum number of triggers to return
     * @param timeWindow    the time window within which the triggers must fire next
     * @param jedis a thread-safe Redis connection
     * @return the acquired triggers
     * @throws JobPersistenceException if a trigger couldn't be stored
     */
    // zrangeByScoreWithScores() with a limit is deprecated in favour of ZRANGE ... BYSCORE, which needs Redis 6.2
    @SuppressWarnings("deprecation")
    public List<OperableTrigger> acquireNextTriggers(long noLaterThan, int maxCount, long timeWindow, T jedis) throws JobPersistenceException {
        // This run checks in first, so that it never takes itself as stopped
        checkIn(jedis);
        releaseTriggersCron(jedis);
        List<OperableTrigger> acquiredTriggers = new ArrayList<>();
        boolean retry;
        do{
            retry = false;
            Set<String> acquiredJobHashKeysForNoConcurrentExec = new HashSet<>();
            if (logger.isTraceEnabled()) {
                logger.trace("Current time is {}. Attempting to acquire triggers firing no later than {}", System.currentTimeMillis(), (noLaterThan + timeWindow));
            }
            for (Tuple triggerTuple : jedis.zrangeByScoreWithScores(redisSchema.triggerStateKey(RedisTriggerState.WAITING), 0, (double) (noLaterThan + timeWindow), 0, maxCount)) {
                final OperableTrigger trigger;
                try {
                    trigger = retrieveTrigger(redisSchema.triggerKey(triggerTuple.getElement()), jedis);
                } catch (JobPersistenceException e) {
                    setUnreadableTriggerInError(triggerTuple, e, jedis);
                    continue;
                }
                if(applyMisfire(trigger, jedis)){
                    if (logger.isDebugEnabled()) {
                        logger.debug("misfired trigger: " + triggerTuple.getElement());
                    }
                    retry = true;
                    break;
                }
                if(trigger.getNextFireTime() == null){
                    // Trigger has no next fire time. Unset its WAITING state.
                    unsetTriggerState(triggerTuple.getElement(), jedis);
                    continue;
                }
                final String jobHashKey = redisSchema.jobHashKey(trigger.getJobKey());
                final JobDetail job;
                try {
                    job = retrieveJob(trigger.getJobKey(), jedis);
                } catch (JobPersistenceException e) {
                    setUnreadableTriggerInError(triggerTuple, e, jedis);
                    continue;
                }
                if(job != null && isJobConcurrentExecutionDisallowed(job.getJobClass())){
                    if (logger.isTraceEnabled()) {
                        logger.trace("Attempting to acquire job " + job.getKey() + " with concurrent execution disallowed.");
                    }
                    if (acquiredJobHashKeysForNoConcurrentExec.contains(jobHashKey)) {
                        // a trigger is already acquired for this job
                        if (logger.isTraceEnabled()) {
                            logger.trace("Job " + job.getKey() + " with concurrent execution disallowed already acquired.");
                        }
                        continue;
                    } else {
                        if (logger.isTraceEnabled()) {
                            logger.trace("Job " + job.getKey() + " with concurrent execution disallowed not yet acquired. Acquiring.");
                        }
                        acquiredJobHashKeysForNoConcurrentExec.add(jobHashKey);
                    }
                }
                // acquire the trigger, and lock it to this run, so that it's released only if this run stops, and no
                // other run fires it
                setTriggerState(RedisTriggerState.ACQUIRED, triggerTuple.getScore(), triggerTuple.getElement(), jedis);
                lockTrigger(trigger.getKey(), jedis);
                // unique to this firing, which is recorded by it if its job requests recovery
                trigger.setFireInstanceId(runId + "-" + firings.incrementAndGet());
                acquiredTriggers.add(trigger);
                logger.debug(String.format("Trigger %s acquired", triggerTuple.getElement()));
            }
        }while (retry);
        return acquiredTriggers;
    }

    // As in Quartz's JDBC store, a trigger that can't be read, or whose job can't be, waits in error until it's reset,
    // rather than stopping every other trigger being acquired
    private void setUnreadableTriggerInError(Tuple triggerTuple, JobPersistenceException e, T jedis)
            throws JobPersistenceException {
        logger.error(String.format("Could not read trigger %s or its job, so it's in error until reset.",
                triggerTuple.getElement()), e);
        setTriggerState(RedisTriggerState.ERROR, triggerTuple.getScore(), triggerTuple.getElement(), jedis);
    }

    /**
     * Inform the <code>JobStore</code> that the scheduler no longer plans to
     * fire the given <code>Trigger</code>, that it had previously acquired
     * (reserved).
     * @param trigger the trigger to be released
     * @param jedis a thread-safe Redis connection
     * @throws JobPersistenceException if the trigger's state couldn't be changed
     */
    public void releaseAcquiredTrigger(OperableTrigger trigger, T jedis) throws JobPersistenceException {
        final String triggerHashKey = redisSchema.triggerHashKey(trigger.getKey());
        if(jedis.zscore(redisSchema.triggerStateKey(RedisTriggerState.ACQUIRED), triggerHashKey) != null){
            if(trigger.getNextFireTime() != null){
                setTriggerState(RedisTriggerState.WAITING, (double) trigger.getNextFireTime().getTime(), triggerHashKey, jedis);
            }
            else{
                unsetTriggerState(triggerHashKey, jedis);
            }
        }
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
     * @throws JobPersistenceException if a trigger, its job or its calendar couldn't be read, or the trigger couldn't
     * be stored
     */
    public abstract List<TriggerFiredResult> triggersFired(List<OperableTrigger> triggers, T jedis) throws JobPersistenceException;

    /**
     * Determine if the given job class asks for its job data to be stored after each execution
     * @param jobClass the job class in question
     * @return true if the job's data is to be stored after each execution
     */
    protected boolean isPersistJobDataAfterExecution(Class<? extends Job> jobClass){
        return ClassUtils.isAnnotationPresent(jobClass, PersistJobDataAfterExecution.class);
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
     * @throws JobPersistenceException if the trigger couldn't be read, or its state changed
     */
    public abstract void triggeredJobComplete(OperableTrigger trigger, JobDetail jobDetail, Trigger.CompletedExecutionInstruction triggerInstCode, T jedis) throws JobPersistenceException;

    /**
     * Check if a string is null or empty
     * @param string a string to check
     * @return true if the string is null or empty; false otherwise
     */
    protected boolean isNullOrEmpty(String string){
        return string == null || string.length() == 0;
    }
}
