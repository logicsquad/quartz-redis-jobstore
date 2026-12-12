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
    /**
     * Not called: Jackson reads only the mixin's annotations.
     */
    public JobDetailMixin() {
    }

    /**
     * Ignored: the job's name and group are stored instead.
     * @return the job's key
     */
    @JsonIgnore
    public abstract JobKey getKey();

    /**
     * Ignored: the job's data map is stored in a hash of its own.
     * @return the job's data map
     */
    @JsonIgnore
    public abstract JobDataMap getJobDataMap();

    /**
     * Ignored: it's made from the job.
     * @return a builder for the job
     */
    @JsonIgnore
    public abstract JobBuilder getJobBuilder();

    /**
     * Ignored: it's made from the job's group and name.
     * @return the job's full name
     */
    @JsonIgnore
    public abstract String getFullName();

    /**
     * Ignored: it's read from the job class's annotation.
     * @return whether the job's data is stored after each execution
     */
    @JsonIgnore
    public abstract boolean isPersistJobDataAfterExecution();

    /**
     * The name of this getter up to Quartz 2.4.
     * @return whether the job's class disallows concurrent execution
     */
    @JsonIgnore
    public abstract boolean isConcurrentExectionDisallowed();

    /**
     * The name of this getter from Quartz 2.5 on. Ignoring it keeps the stored form as it was, and lets a job
     * stored with it, as 1.2.0 stored jobs under Quartz 2.5, be read.
     * @return whether the job's class disallows concurrent execution
     */
    @JsonIgnore
    public abstract boolean isConcurrentExecutionDisallowed();

    /**
     * Reads the job's durability, stored as durable, after its getter, isDurable().
     * @param d whether the job is durable
     */
    @JsonProperty("durable")
    public abstract void setDurability(boolean d);

    /**
     * Stores whether the job asks to be run again if its scheduler stops while running it, as requestsRecovery, which
     * its setter reads back. It isn't a bean getter, so 1.2.0 and 2.0 didn't store it. Like the job's durability,
     * it's stored when false too, so that a job replaced by one that doesn't request recovery reads back so.
     * @return whether the job requests recovery
     */
    @JsonProperty("requestsRecovery")
    public abstract boolean requestsRecovery();
}
