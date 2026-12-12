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
package net.joelinn.quartz.jobstore.mixin;

import com.fasterxml.jackson.annotation.JsonIgnore;
import org.quartz.*;

import java.util.Date;

/**
 * Joe Linn
 * 7/15/2014
 */
public abstract class TriggerMixin {
    /**
     * Not called: Jackson reads only the mixin's annotations.
     */
    public TriggerMixin() {
    }

    /**
     * Ignored: it's made from the trigger.
     * @return a builder for the trigger
     */
    @JsonIgnore
    public abstract TriggerBuilder getTriggerBuilder();

    /**
     * Ignored: the trigger's data map is stored in a hash of its own.
     * @return the trigger's data map
     */
    @JsonIgnore
    public abstract JobDataMap getJobDataMap();

    /**
     * Ignored: the job's name and group are stored instead.
     * @return the key of the trigger's job
     */
    @JsonIgnore
    public abstract JobKey getJobKey();

    /**
     * Ignored: the trigger's name and group are stored instead.
     * @return the trigger's key
     */
    @JsonIgnore
    public abstract TriggerKey getKey();

    /**
     * Ignored: it's made from the trigger's group and name.
     * @return the trigger's full name
     */
    @JsonIgnore
    public abstract String getFullName();

    /**
     * Ignored: it's made from the job's group and name.
     * @return the full name of the trigger's job
     */
    @JsonIgnore
    public abstract String getFullJobName();

    /**
     * Ignored: it's worked out from the trigger's schedule.
     * @return the last time that the trigger will fire
     */
    @JsonIgnore
    public abstract Date getFinalFireTime();

    /**
     * Ignored: it's made from the trigger.
     * @return a builder for the trigger's schedule
     */
    @JsonIgnore
    public abstract ScheduleBuilder getScheduleBuilder();
}
