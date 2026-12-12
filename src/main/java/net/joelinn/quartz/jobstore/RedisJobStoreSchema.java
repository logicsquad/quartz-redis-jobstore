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
package net.joelinn.quartz.jobstore;

import org.quartz.JobKey;
import org.quartz.TriggerKey;

import java.util.Arrays;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Joe Linn
 * 7/14/2014
 */
public class RedisJobStoreSchema {
    /**
     * The delimiter between the parts of a key, unless another is given
     */
    protected static final String DEFAULT_DELIMITER = ":";
    /**
     * Name of the set of all jobs
     */
    protected static final String JOBS_SET = "jobs";
    /**
     * Name of the set of all job groups
     */
    protected static final String JOB_GROUPS_SET = "job_groups";
    /**
     * Name of the store's lock
     */
    protected static final String LOCK = "lock";

    /**
     * Prepended to every key
     */
    protected final String prefix;

    /**
     * Separates the parts of a key
     */
    protected final String delimiter;

    /**
     * Matches the delimiter as it is, though it may mean something in a regular expression
     */
    private final Pattern delimiterPattern;

    /**
     * Creates a schema with no prefix, and the default delimiter, ":".
     */
    public RedisJobStoreSchema(){
        this("");
    }

    /**
     * Creates a schema with the given prefix, and the default delimiter, ":".
     * @param prefix the prefix to be prepended to all redis keys
     */
    public RedisJobStoreSchema(String prefix){
        this(prefix, DEFAULT_DELIMITER);
    }

    /**
     * Creates a schema with the given prefix and delimiter.
     * @param prefix the prefix to be prepended to all redis keys
     * @param delimiter the delimiter to be used to separate key segments
     */
    public RedisJobStoreSchema(String prefix, String delimiter) {
        this.prefix = prefix;
        this.delimiter = delimiter;
        this.delimiterPattern = Pattern.compile(delimiter, Pattern.LITERAL);
    }

    /**
     * Gives the key of the store's lock.
     * @return the redis key used for locking
     */
    public String lockKey(){
        return  addPrefix(LOCK);
    }

    /**
     * Gives the key of the set of all jobs.
     * @return the redis key for the set containing all job keys
     */
    public String jobsSet(){
        return addPrefix(JOBS_SET);
    }

    /**
     * Gives the key of the set of all job groups.
     * @return the redis key for the set containing all job group keys
     */
    public String jobGroupsSet(){
        return addPrefix(JOB_GROUPS_SET);
    }

    /**
     * Gives the key of a job's hash.
     * @param jobKey the job's key
     * @return the redis key associated with the given {@link org.quartz.JobKey}
     */
    public String jobHashKey(final JobKey jobKey){
        return addPrefix("job" + delimiter + jobKey.getGroup() + delimiter + jobKey.getName());
    }

    /**
     * Gives the key of a job's data map.
     * @param jobKey the job's key
     * @return the redis key associated with the job data for the given {@link org.quartz.JobKey}
     */
    public String jobDataMapHashKey(final JobKey jobKey){
        return addPrefix("job_data_map" + delimiter + jobKey.getGroup() + delimiter + jobKey.getName());
    }

    /**
     * Gives the key of the set of a job's group.
     * @param jobKey the job's key
     * @return the key associated with the group set for the given {@link org.quartz.JobKey}
     */
    public String jobGroupSetKey(final JobKey jobKey){
        return addPrefix("job_group" + delimiter + jobKey.getGroup());
    }

    /**
     * Gives the job key that a job's hash key holds.
     * @param jobHashKey the hash key for a job
     * @return the {@link org.quartz.JobKey} object describing the job
     */
    public JobKey jobKey(final String jobHashKey){
        final List<String> hashParts = split(jobHashKey);
        return new JobKey(hashParts.get(2), hashParts.get(1));
    }

    /**
     * Gives the name of the job group whose set has the given key.
     * @param jobGroupSetKey the redis key for a job group set
     * @return the name of the job group
     */
    public String jobGroup(final String jobGroupSetKey){
        return split(jobGroupSetKey).get(1);
    }

    /**
     * Gives the key of the set of a job's triggers.
     * @param jobKey the job key for which to get a trigger set key
     * @return the key associated with the set of triggers for the given {@link org.quartz.JobKey}
     */
    public String jobTriggersSetKey(final JobKey jobKey){
        return addPrefix("job_triggers" + delimiter + jobKey.getGroup() + delimiter + jobKey.getName());
    }

    /**
     * Gives the key of the set of blocked jobs.
     * @return the key associated with the set of blocked jobs
     */
    public String blockedJobsSet(){
        return addPrefix("blocked_jobs");
    }

    /**
     * Gives the key of a trigger's hash.
     * @param triggerKey a trigger key
     * @return the redis key associated with the given {@link org.quartz.TriggerKey}
     */
    public String triggerHashKey(final TriggerKey triggerKey){
        return addPrefix("trigger" + delimiter + triggerKey.getGroup() + delimiter + triggerKey.getName());
    }

    /**
     * Gives the key of a trigger's data map.
     * @param triggerKey the trigger's key
     * @return the redis key associated with the trigger data for the given {@link org.quartz.TriggerKey}
     */
    public String triggerDataMapHashKey(final TriggerKey triggerKey){
        return addPrefix("trigger_data_map" + delimiter + triggerKey.getGroup() + delimiter + triggerKey.getName());
    }

    /**
     * Gives the trigger key that a trigger's hash key holds.
     * @param triggerHashKey the hash key for a trigger
     * @return the {@link org.quartz.TriggerKey} object describing the desired trigger
     */
    public TriggerKey triggerKey(final String triggerHashKey){
        final List<String> hashParts = split(triggerHashKey);
        return new TriggerKey(hashParts.get(2), hashParts.get(1));
    }

    /**
     * Gives the name of the trigger group whose set has the given key.
     * @param triggerGroupSetKey the redis key for a trigger group set
     * @return the name of the trigger group represented by the given redis key
     */
    public String triggerGroup(final String triggerGroupSetKey){
        return split(triggerGroupSetKey).get(1);
    }

    /**
     * Gives the key of the set of a trigger's group.
     * @param triggerKey a trigger key
     * @return the redis key associated with the group of the given {@link org.quartz.TriggerKey}
     */
    public String triggerGroupSetKey(final TriggerKey triggerKey){
        return addPrefix("trigger_group" + delimiter + triggerKey.getGroup());
    }

    /**
     * Gives the key of the set of all triggers.
     * @return the key of the set containing all trigger keys
     */
    public String triggersSet(){
        return addPrefix("triggers");
    }

    /**
     * Gives the key of the set of all trigger groups.
     * @return the key of the set containing all trigger group keys
     */
    public String triggerGroupsSet(){
        return addPrefix("trigger_groups");
    }

    /**
     * Gives the key of the set of paused trigger groups.
     * @return the key of the set containing paused trigger group keys
     */
    public String pausedTriggerGroupsSet(){
        return addPrefix("paused_trigger_groups");
    }

    /**
     * Gives the key of the sorted set of the triggers in a state.
     * @param state a {@link net.joelinn.quartz.jobstore.RedisTriggerState}
     * @return the key of a set containing the keys of triggers which are in the given state
     */
    public String triggerStateKey(final RedisTriggerState state){
        return addPrefix(state.getKey());
    }

    /**
     * Gives the key of a trigger's lock.
     * @param triggerKey the key of the trigger for which to retrieve a lock key
     * @return the redis key for the lock state of the given trigger
     */
    public String triggerLockKey(final TriggerKey triggerKey){
        return addPrefix("trigger_lock" + delimiter + triggerKey.getGroup() + delimiter + triggerKey.getName());
    }

    /**
     * Gives the key that holds the id of the scheduler blocking a job.
     * @param jobKey the key of the job for which to retrieve a block key
     * @return the redis key for the blocked state of the given job
     */
    public String jobBlockedKey(final JobKey jobKey){
        return addPrefix("job_blocked" + delimiter + jobKey.getGroup() + delimiter + jobKey.getName());
    }

    /**
     * Gives the key of the time at which orphaned triggers were last released.
     * @return the key which holds the time at which triggers were last released
     */
    public String lastTriggerReleaseTime(){
        return addPrefix("last_triggers_release_time");
    }

    /**
     * Gives the key of the hash of schedulers' last active times.
     * @return the key which holds a hash of scheduler instance ids to last active time
     */
    public String lastInstanceActiveTime(){
        return addPrefix("last_instance_active_time");
    }

    /**
     * Gives the key of the hash of the firings, by fire instance id, of jobs that request recovery and haven't
     * completed, which are run again if the scheduler run that fired them stops.
     * @return the key of the hash of fired triggers
     */
    public String firedTriggersHashKey(){
        return addPrefix("fired_triggers");
    }

    /**
     * Gives the key of the set of paused job groups.
     * @return the key of the set containing paused job groups
     */
    public String pausedJobGroupsSet(){
        return addPrefix("paused_job_groups");
    }

    /**
     * Gives the key of the set of a calendar's triggers.
     * @param calendarName the name of the calendar for which to retrieve a key
     * @return the redis key for the set containing trigger keys for the given calendar name
     */
    public String calendarTriggersSetKey(final String calendarName){
        return addPrefix("calendar_triggers" + delimiter + calendarName);
    }

    /**
     * Gives the key of a calendar's hash.
     * @param calendarName the name of the calendar for which to retrieve a key
     * @return the redis key for the calendar with the given name
     */
    public String calendarHashKey(final String calendarName){
        return addPrefix("calendar" + delimiter + calendarName);
    }

    /**
     * Gives the name of the calendar whose hash has the given key.
     * @param calendarHashKey the redis key for a calendar
     * @return the name of the calendar represented by the given key
     */
    public String calendarName(final String calendarHashKey){
        return split(calendarHashKey).get(1);
    }

    /**
     * Gives the key of the set of all calendars.
     * @return the key of the set containing all calendar keys
     */
    public String calendarsSet(){
        return addPrefix("calendars");
    }

    /**
     * Add the configured prefix string to the given key
     * @param key the key to which the prefix should be prepended
     * @return a prefixed key
     */
    protected String addPrefix(String key){
        return prefix + key;
    }

    /**
     * Split a string on the configured delimiter, taken as it is rather than as a regular expression
     * @param string the string to split
     * @return a list comprised of the split parts of the given string
     */
    protected List<String> split(final String string){
        if (null!=prefix){
            //remove prefix before split
            return Arrays.asList(delimiterPattern.split(string.substring(prefix.length())));
        }else{
            return Arrays.asList(delimiterPattern.split(string));
        }

    }
}
