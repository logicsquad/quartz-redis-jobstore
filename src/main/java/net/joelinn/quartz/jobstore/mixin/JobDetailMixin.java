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
