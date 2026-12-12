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

import com.fasterxml.jackson.databind.ObjectMapper;
import org.quartz.spi.SchedulerSignaler;

/**
 * Storage for a cluster, which {@link RedisStorage} now is too.
 * <p>
 * Joe Linn
 * 8/22/2015
 * @deprecated {@link RedisStorage} keeps the store's data in a single node or a cluster alike. This class goes in 3.0.
 */
@Deprecated
public class RedisClusterStorage extends RedisStorage {
    /**
     * Creates storage that keeps the store's jobs, triggers and calendars in a cluster.
     * @param redisSchema the schema, which gives the store's keys
     * @param mapper converts jobs, triggers and calendars to and from their stored form
     * @param signaler tells the scheduler of misfires, and of triggers that will fire no more
     * @param schedulerInstanceId the scheduler's instance id
     * @param lockTimeout how long, in milliseconds, the store's lock lasts if it isn't released
     */
    public RedisClusterStorage(RedisJobStoreSchema redisSchema, ObjectMapper mapper, SchedulerSignaler signaler, String schedulerInstanceId, int lockTimeout) {
        super(redisSchema, mapper, signaler, schedulerInstanceId, lockTimeout);
    }
}
