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
import com.fasterxml.jackson.annotation.JsonProperty;
import org.quartz.CronExpression;

/**
 * Joe Linn
 * 7/15/2014
 */
public abstract class CronTriggerMixin extends TriggerMixin{
    /**
     * Not called: Jackson reads only the mixin's annotations.
     */
    public CronTriggerMixin() {
    }

    /**
     * Ignored: it's made from the cron expression.
     * @return a summary of the cron expression
     */
    @JsonIgnore
    public abstract String getExpressionSummary();

    /**
     * Ignored, so that the cron expression is read through {@link #setCronExpression(String)}.
     * @param cron the cron expression
     */
    @JsonIgnore
    public abstract void setCronExpression(CronExpression cron);

    /**
     * Reads the cron expression, stored as a string.
     * @param cronExpression the cron expression
     */
    @JsonProperty("cronExpression")
    public abstract void setCronExpression(String cronExpression);

    /**
     * Stores the cron expression as a string.
     * @return the cron expression
     */
    @JsonProperty("cronExpression")
    public abstract String getCronExpression();

}
