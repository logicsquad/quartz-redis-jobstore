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
import net.joelinn.quartz.jobstore.RedisTriggerState;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.quartz.JobDetail;
import org.quartz.SchedulerConfigException;
import org.quartz.Trigger;
import org.quartz.TriggerBuilder;
import org.quartz.TriggerKey;
import org.quartz.impl.triggers.CronTriggerImpl;
import org.quartz.spi.OperableTrigger;
import org.quartz.spi.SchedulerSignaler;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.hasSize;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * How the triggers that a scheduler held are released once it stops checking in, and only then.
 */
public class TriggerRecoveryTest extends BaseTest {
    /** The instance id of the store that {@link BaseTest} makes */
    private static final String FIRST = "testJobStore1";

    /** Long enough without checking in for a scheduler to be taken as dead */
    private static final long LAPSED = 5 * 60_000;

    /** How long a scheduler's lock on a trigger lasts: the store's {@code TRIGGER_LOCK_TIMEOUT} */
    private static final long TRIGGER_LOCK_TIMEOUT = 10 * 60_000;

    /** A cluster check-in interval short enough to pass in a test */
    private static final long SHORT_CHECK_IN_INTERVAL = 1000;

    private final List<RedisJobStore> stores = new ArrayList<>();

    @AfterEach
    public void shutDownStores() {
        stores.forEach(RedisJobStore::shutdown);
    }

    @Test
    public void aLapsedSchedulersAcquiredTriggerIsReleasedAtTheNextAcquisition() throws Exception {
        final RedisJobStore other = newStore("other");
        assertThat(acquire(other), empty());
        final CronTriggerImpl trigger = storeJobAndTrigger("job", false, "trigger");
        assertThat(acquire(jobStore), contains(trigger.getKey()));

        lapse(FIRST);

        assertThat(acquire(other), contains(trigger.getKey()));
        assertFalse(jedis.hkeys(schema.lastInstanceActiveTime()).stream().anyMatch(this::isFirstsCheckIn),
                "the lapsed scheduler's check-in is still kept");
    }

    @Test
    public void aLapsedSchedulersAcquiredTriggerForANonConcurrentJobIsReleasedAtTheNextAcquisition() throws Exception {
        final RedisJobStore other = newStore("other");
        assertThat(acquire(other), empty());
        final CronTriggerImpl trigger = storeJobAndTrigger("job", true, "trigger");
        assertThat(acquire(jobStore), contains(trigger.getKey()));

        lapse(FIRST);

        assertThat(acquire(other), contains(trigger.getKey()));
    }

    /**
     * A trigger that has fired for the last time has no state, as no scheduler then holds it. The single-node storage
     * left a non-concurrent job's in ACQUIRED, so once the scheduler that fired it lapsed it was released, and fired
     * again.
     */
    @Test
    public void aLapsedSchedulersLastFiringOfANonConcurrentJobIsntFiredAgain() throws Exception {
        final RedisJobStore other = newStore("other");
        assertThat(acquire(other), empty());
        final JobDetail job = getJobDetail("nonConcurrentJob", "group").getJobBuilder()
                .ofType(TestJobNonConcurrent.class).build();
        final OperableTrigger trigger = (OperableTrigger) TriggerBuilder.newTrigger()
                .withIdentity("once", "group").forJob(job).startNow().build();
        trigger.computeFirstFireTime(null);
        storeJobAndTriggers(job, trigger);
        final List<OperableTrigger> acquired = jobStore.acquireNextTriggers(System.currentTimeMillis() + 5000, 10, 0);
        assertThat(acquired, hasSize(1));
        assertThat(jobStore.triggersFired(acquired), hasSize(1));
        assertFalse(isIn(RedisTriggerState.ACQUIRED, trigger), "the trigger is still held");

        lapse(FIRST);

        assertThat(acquire(other), empty());
    }

    @Test
    public void aLapsedSchedulersBlockedTriggersAreReleasedAtTheNextAcquisition() throws Exception {
        final RedisJobStore other = newStore("other");
        assertThat(acquire(other), empty());
        final List<CronTriggerImpl> triggers = fireNonConcurrentJob(jobStore);

        lapse(FIRST);

        assertThat(acquire(other), anyOf(contains(triggers.get(0).getKey()), contains(triggers.get(1).getKey())));
    }

    @Test
    public void aLapsedSchedulersPausedBlockedTriggerIsReleasedToPaused() throws Exception {
        final RedisJobStore other = newStore("other");
        assertThat(acquire(other), empty());
        final List<CronTriggerImpl> triggers = fireNonConcurrentJob(jobStore);
        jobStore.pauseTrigger(triggers.get(1).getKey());
        assertTrue(isIn(RedisTriggerState.PAUSED_BLOCKED, triggers.get(1)));

        lapse(FIRST);

        assertThat(acquire(other), contains(triggers.get(0).getKey()));
        assertTrue(isIn(RedisTriggerState.PAUSED, triggers.get(1)));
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

    @Test
    public void aSchedulerThatLapsedKeepsItsOwnBlockedTriggers() throws Exception {
        final List<CronTriggerImpl> triggers = fireNonConcurrentJob(jobStore);

        lapse(FIRST);

        assertThat(acquire(jobStore), empty());
        for (CronTriggerImpl trigger : triggers) {
            assertEquals(Trigger.TriggerState.BLOCKED, jobStore.getTriggerState(trigger.getKey()));
        }
    }

    @Test
    public void aLongNonConcurrentJobsTriggersStayBlocked() throws Exception {
        final List<CronTriggerImpl> triggers = fireNonConcurrentJob(jobStore);

        passTriggerLockTimeout(triggers);

        assertThat(acquire(jobStore), empty());
        for (CronTriggerImpl trigger : triggers) {
            assertTrue(isIn(RedisTriggerState.BLOCKED, trigger));
        }
    }

    @Test
    public void anotherSchedulerKeepsALongNonConcurrentJobsTriggersBlocked() throws Exception {
        final RedisJobStore other = newStore("other");
        final List<CronTriggerImpl> triggers = fireNonConcurrentJob(jobStore);

        passTriggerLockTimeout(triggers);

        assertThat(acquire(other), empty());
        for (CronTriggerImpl trigger : triggers) {
            assertTrue(isIn(RedisTriggerState.BLOCKED, trigger));
        }
    }

    @Test
    public void aLongNonConcurrentJobsPausedTriggerStaysBlocked() throws Exception {
        final List<CronTriggerImpl> triggers = fireNonConcurrentJob(jobStore);
        jobStore.pauseTrigger(triggers.get(1).getKey());

        passTriggerLockTimeout(triggers);

        assertThat(acquire(jobStore), empty());
        assertTrue(isIn(RedisTriggerState.BLOCKED, triggers.get(0)));
        assertTrue(isIn(RedisTriggerState.PAUSED_BLOCKED, triggers.get(1)));
    }

    @Test
    public void aStartedSchedulerKeepsTheTriggersItAcquiredWhileAllItsThreadsAreBusy() throws Exception {
        final RedisJobStore busy = newStore("busy", SHORT_CHECK_IN_INTERVAL);
        final RedisJobStore other = newStore("other", SHORT_CHECK_IN_INTERVAL);
        busy.schedulerStarted();
        final CronTriggerImpl trigger = storeJobAndTrigger("job", false, "trigger");
        final List<OperableTrigger> acquired = busy.acquireNextTriggers(System.currentTimeMillis() + 5000, 10, 0);
        assertEquals(trigger.getKey(), acquired.get(0).getKey());

        // with all its threads busy, the scheduler doesn't acquire again
        Thread.sleep(SHORT_CHECK_IN_INTERVAL * 3 / 2);

        assertThat(acquire(other), empty());
        assertThat(busy.triggersFired(acquired), hasSize(1));
    }

    @Test
    public void aStartedSchedulerKeepsItsBlockedTriggersWhileAllItsThreadsAreBusy() throws Exception {
        final RedisJobStore busy = newStore("busy", SHORT_CHECK_IN_INTERVAL);
        final RedisJobStore other = newStore("other", SHORT_CHECK_IN_INTERVAL);
        busy.schedulerStarted();
        final List<CronTriggerImpl> triggers = fireNonConcurrentJob(busy);

        // with all its threads busy, the scheduler doesn't acquire again
        Thread.sleep(SHORT_CHECK_IN_INTERVAL * 3 / 2);

        assertThat(acquire(other), empty());
        for (CronTriggerImpl trigger : triggers) {
            assertTrue(isIn(RedisTriggerState.BLOCKED, trigger));
        }
    }

    @Test
    public void aStartedSchedulerChecksInUntilItShutsDown() throws Exception {
        final RedisJobStore store = newStore("store", SHORT_CHECK_IN_INTERVAL);
        final long started = System.currentTimeMillis();
        store.schedulerStarted();

        Thread.sleep(SHORT_CHECK_IN_INTERVAL);

        assertTrue(lastCheckIn("store") > started + SHORT_CHECK_IN_INTERVAL / 2,
                "the scheduler hasn't checked in since it started");
        store.shutdown();
        final long lastCheckIn = lastCheckIn("store");
        Thread.sleep(SHORT_CHECK_IN_INTERVAL);
        assertEquals(lastCheckIn, lastCheckIn("store"), "the scheduler checked in after it shut down");
    }

    @Test
    public void aSchedulerThatShutsDownReleasesTheTriggersItAcquired() throws Exception {
        final RedisJobStore stopping = newStore("stopping");
        final RedisJobStore other = newStore("other");
        final CronTriggerImpl trigger = storeJobAndTrigger("job", false, "trigger");
        assertThat(acquire(stopping), contains(trigger.getKey()));

        stopping.shutdown();

        assertThat(acquire(other), contains(trigger.getKey()));
    }

    @Test
    public void aSchedulerThatShutsDownLeavesAnotherSchedulersAcquiredTrigger() throws Exception {
        final RedisJobStore stopping = newStore("stopping");
        final RedisJobStore other = newStore("other");
        storeJobAndTrigger("job1", false, "trigger1");
        storeJobAndTrigger("job2", false, "trigger2");
        assertThat(stopping.acquireNextTriggers(System.currentTimeMillis() + 5000, 1, 0), hasSize(1));
        final List<OperableTrigger> acquired = other.acquireNextTriggers(System.currentTimeMillis() + 5000, 1, 0);
        assertThat(acquired, hasSize(1));

        stopping.shutdown();

        assertThat(other.triggersFired(acquired), hasSize(1));
    }

    @Test
    public void aSchedulerThatShutsDownKeepsTheBlockedTriggersOfAJobItsStillRunning() throws Exception {
        final RedisJobStore stopping = newStore("stopping");
        final RedisJobStore other = newStore("other");
        final List<CronTriggerImpl> triggers = fireNonConcurrentJob(stopping);

        // shutdown(false) doesn't wait for running jobs, which go on until they end, or the JVM does
        stopping.shutdown();

        assertThat(acquire(other), empty());
        for (CronTriggerImpl trigger : triggers) {
            assertTrue(isIn(RedisTriggerState.BLOCKED, trigger));
        }
    }

    @Test
    public void aSchedulerRestartedWithTheSameIdGetsTheTriggerItsLastRunHeldOnceThatRunLapses() throws Exception {
        final CronTriggerImpl trigger = storeJobAndTrigger("job", false, "trigger");
        assertThat(acquire(jobStore), contains(trigger.getKey()));
        final long restartedAt = restartTime();

        final RedisJobStore restarted = newStore(FIRST);
        assertThat(acquire(restarted), empty());

        lapseCheckInsBefore(restartedAt);

        assertThat(acquire(restarted), contains(trigger.getKey()));
    }

    @Test
    public void aSchedulerRestartedWithTheSameIdRunsTheJobItsLastRunWasRunningOnceThatRunLapses() throws Exception {
        final List<CronTriggerImpl> triggers = fireNonConcurrentJob(jobStore);
        final long restartedAt = restartTime();

        final RedisJobStore restarted = newStore(FIRST);
        assertThat(acquire(restarted), empty());

        lapseCheckInsBefore(restartedAt);

        assertThat(acquire(restarted), anyOf(contains(triggers.get(0).getKey()), contains(triggers.get(1).getKey())));
    }

    @Test
    public void aSchedulerDoesntFireATriggerReleasedFromIt() throws Exception {
        final RedisJobStore other = newStore("other");
        assertThat(acquire(other), empty());
        storeJobAndTrigger("job", false, "trigger");
        final List<OperableTrigger> acquired = jobStore.acquireNextTriggers(System.currentTimeMillis() + 5000, 10, 0);
        assertThat(acquired, hasSize(1));
        lapse(FIRST);
        final List<OperableTrigger> acquiredByOther =
                other.acquireNextTriggers(System.currentTimeMillis() + 5000, 10, 0);
        assertThat(acquiredByOther, hasSize(1));

        assertThat(jobStore.triggersFired(acquired), empty());
        assertThat(other.triggersFired(acquiredByOther), hasSize(1));
    }

    /**
     * Makes a second store, as another scheduler sharing the first's Redis would have.
     */
    private RedisJobStore newStore(final String instanceId) throws SchedulerConfigException {
        return newStore(instanceId, 4 * 60_000);
    }

    /**
     * Makes a second store, as {@link #newStore(String)} does, with the given cluster check-in interval.
     */
    private RedisJobStore newStore(final String instanceId, final long clusterCheckinInterval)
            throws SchedulerConfigException {
        final RedisJobStore store = new RedisJobStore();
        server.configure(store);
        store.setLockTimeout(2000);
        store.setClusterCheckinInterval(clusterCheckinInterval);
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

    /**
     * Has the given store fire one of a non-concurrent job's two triggers, leaving both blocked while the job runs.
     */
    private List<CronTriggerImpl> fireNonConcurrentJob(final RedisJobStore store) throws Exception {
        storeJobAndTrigger("nonConcurrentJob", true, "trigger1", "trigger2");
        final List<CronTriggerImpl> triggers = List.of(
                (CronTriggerImpl) store.retrieveTrigger(TriggerKey.triggerKey("trigger1", "group")),
                (CronTriggerImpl) store.retrieveTrigger(TriggerKey.triggerKey("trigger2", "group")));
        final List<OperableTrigger> acquired = store.acquireNextTriggers(System.currentTimeMillis() + 5000, 10, 0);
        assertThat(acquired, hasSize(1));
        assertThat(store.triggersFired(acquired), hasSize(1));
        for (CronTriggerImpl trigger : triggers) {
            assertEquals(Trigger.TriggerState.BLOCKED, store.getTriggerState(trigger.getKey()));
        }
        return triggers;
    }

    /**
     * Gives a time after the first store's last check-in, and before a restarted store's first.
     */
    private static long restartTime() throws InterruptedException {
        Thread.sleep(5);
        final long time = System.currentTimeMillis();
        Thread.sleep(5);
        return time;
    }

    /**
     * Makes it as if {@link #TRIGGER_LOCK_TIMEOUT} has passed since triggers were last released, and the given
     * triggers' locks, if they have them, have expired.
     */
    private void passTriggerLockTimeout(final List<CronTriggerImpl> triggers) {
        for (CronTriggerImpl trigger : triggers) {
            jedis.del(schema.triggerLockKey(trigger.getKey()));
        }
        jedis.set(schema.lastTriggerReleaseTime(),
                Long.toString(System.currentTimeMillis() - TRIGGER_LOCK_TIMEOUT - 1));
    }

    private boolean isIn(final RedisTriggerState state, final Trigger trigger) {
        return jedis.zscore(schema.triggerStateKey(state), schema.triggerHashKey(trigger.getKey())) != null;
    }

    /**
     * Gives the time at which the scheduler with the given instance id last checked in, or 0 if it hasn't.
     */
    private long lastCheckIn(final String instanceId) {
        return jedis.hgetAll(schema.lastInstanceActiveTime()).entrySet().stream()
                .filter(checkIn -> checkIn.getKey().startsWith(instanceId + ":"))
                .mapToLong(checkIn -> Long.parseLong(checkIn.getValue()))
                .max().orElse(0);
    }

    private boolean isFirstsCheckIn(final String checkIn) {
        return checkIn.equals(FIRST) || checkIn.startsWith(FIRST + ":");
    }

    /**
     * Makes it as if the scheduler with the given instance id hasn't checked in for {@link #LAPSED}.
     */
    private void lapse(final String instanceId) {
        for (String checkIn : jedis.hkeys(schema.lastInstanceActiveTime())) {
            if (checkIn.equals(instanceId) || checkIn.startsWith(instanceId + ":")) {
                jedis.hset(schema.lastInstanceActiveTime(), checkIn,
                        Long.toString(System.currentTimeMillis() - LAPSED));
            }
        }
    }

    /**
     * Makes it as if every scheduler that last checked in before the given time hasn't since, for {@link #LAPSED}.
     */
    private void lapseCheckInsBefore(final long time) {
        for (Map.Entry<String, String> checkIn : jedis.hgetAll(schema.lastInstanceActiveTime()).entrySet()) {
            if (Long.parseLong(checkIn.getValue()) < time) {
                jedis.hset(schema.lastInstanceActiveTime(), checkIn.getKey(), Long.toString(time - LAPSED));
            }
        }
    }
}
