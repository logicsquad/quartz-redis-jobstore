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

import org.quartz.CronScheduleBuilder;
import org.quartz.JobBuilder;
import org.quartz.JobDetail;
import org.quartz.SimpleScheduleBuilder;
import org.quartz.TriggerBuilder;
import org.quartz.impl.calendar.HolidayCalendar;
import org.quartz.impl.triggers.CronTriggerImpl;
import org.quartz.impl.triggers.SimpleTriggerImpl;

import java.time.Instant;
import java.util.Date;
import java.util.TimeZone;

/**
 * The objects that the golden data holds in their stored form.
 *
 * <p>{@code golden/stored-by-1.2.0.json} holds what 1.2.0 stored for these objects under Quartz 2.4.1, the last
 * release before Quartz 2.5 renamed {@code isConcurrentExectionDisallowed()}. It was made once, in a scratch project
 * with 1.2.0, Quartz 2.4.1, jedis 3.3.0, Jackson 2.11.1 and copies of this class, {@link TestJob} and
 * {@link Keyspace}. That project stored the job, the calendar, the cron trigger and the simple trigger, in that order,
 * in an empty Redis 6.0.5, and wrote out the keyspace. Everything here is fixed, so that this class builds now what it
 * built then; a change to it means making the golden data again.</p>
 */
public final class GoldenData {
    public static final String CALENDAR_NAME = "goldenCalendar";

    private static final TimeZone TIME_ZONE = TimeZone.getTimeZone("Australia/Adelaide");

    private static final Date START = Date.from(Instant.parse("2027-01-04T00:00:00Z"));

    private static final Date END = Date.from(Instant.parse("2027-12-31T00:00:00Z"));

    private GoldenData() {}

    public static JobDetail job() {
        return JobBuilder.newJob(TestJob.class)
                .withIdentity("goldenJob", "goldenJobGroup")
                .withDescription("A job that 1.2.0 stored")
                .storeDurably()
                .requestRecovery()
                .usingJobData("timeout", 42)
                .usingJobData("colour", "blue")
                .build();
    }

    public static HolidayCalendar calendar() {
        HolidayCalendar calendar = new HolidayCalendar(TIME_ZONE);
        calendar.setDescription("Public holidays");
        calendar.addExcludedDate(Date.from(Instant.parse("2027-01-26T03:00:00Z")));
        calendar.addExcludedDate(Date.from(Instant.parse("2027-03-08T03:00:00Z")));
        return calendar;
    }

    public static CronTriggerImpl cronTrigger() {
        CronTriggerImpl trigger = (CronTriggerImpl) TriggerBuilder.newTrigger()
                .withIdentity("goldenCronTrigger", "goldenTriggerGroup")
                .forJob(job().getKey())
                .withDescription("Weekday mornings")
                .withPriority(7)
                .startAt(START)
                .endAt(END)
                .modifiedByCalendar(CALENDAR_NAME)
                .usingJobData("source", "cron")
                .withSchedule(CronScheduleBuilder.cronSchedule("0 15 10 ? * MON-FRI")
                        .inTimeZone(TIME_ZONE)
                        .withMisfireHandlingInstructionDoNothing())
                .build();
        trigger.computeFirstFireTime(calendar());
        return trigger;
    }

    public static SimpleTriggerImpl simpleTrigger() {
        SimpleTriggerImpl trigger = (SimpleTriggerImpl) TriggerBuilder.newTrigger()
                .withIdentity("goldenSimpleTrigger", "goldenTriggerGroup")
                .forJob(job().getKey())
                .withDescription("Every half hour, eleven times")
                .startAt(START)
                .endAt(END)
                .usingJobData("source", "simple")
                .withSchedule(SimpleScheduleBuilder.simpleSchedule()
                        .withIntervalInMinutes(30)
                        .withRepeatCount(10)
                        .withMisfireHandlingInstructionNextWithRemainingCount())
                .build();
        trigger.computeFirstFireTime(null);
        return trigger;
    }
}
