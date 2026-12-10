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
package net.joelinn.quartz.jobstore.mixin;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.quartz.JobBuilder;
import org.quartz.JobDataMap;
import org.quartz.JobKey;

/**
 * Joe Linn
 * 7/15/2014
 */
public abstract class JobDetailMixin {
     @JsonIgnore
    public abstract JobKey getKey();

    @JsonIgnore
    public abstract JobDataMap getJobDataMap();

    @JsonIgnore
    public abstract JobBuilder getJobBuilder();

    @JsonIgnore
    public abstract String getFullName();

    @JsonIgnore
    public abstract boolean isPersistJobDataAfterExecution();

    /**
     * The name of this getter up to Quartz 2.4.
     */
    @JsonIgnore
    public abstract boolean isConcurrentExectionDisallowed();

    /**
     * The name of this getter from Quartz 2.5 on. Ignoring it keeps the stored form as it was, and lets a job
     * stored with it, as 1.2.0 stored jobs under Quartz 2.5, be read.
     */
    @JsonIgnore
    public abstract boolean isConcurrentExecutionDisallowed();

    @JsonProperty("durable")
    public abstract void setDurability(boolean d);
}
