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

import org.quartz.*;

/**
 * @author Joe Linn
 *         10/4/2016
 */
public class TestUtils {
    private TestUtils() {}

    public static JobDetail createJob(Class<? extends Job> jobClass, String name, String group) {
        return JobBuilder.newJob(jobClass)
                .withIdentity(name, group)
                .build();
    }


    public static CronTrigger createCronTrigger(String name, String group, String cron) {
        return TriggerBuilder.newTrigger()
                .withIdentity(name, group)
                .withSchedule(CronScheduleBuilder.cronSchedule(cron))
                .build();
    }
}
