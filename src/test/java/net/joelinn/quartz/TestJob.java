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
package net.joelinn.quartz;

import org.quartz.Job;
import org.quartz.JobExecutionContext;
import org.quartz.JobExecutionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Joe Linn
 * 7/15/2014
 */
public class TestJob implements Job{
    private static Logger logger = LoggerFactory.getLogger(TestJob.class);

    protected int timeout;

    public void setTimeout(int timeout) {
        this.timeout = timeout;
    }

    @Override
    public void execute(JobExecutionContext context) throws JobExecutionException {
        logger.info(String.format("Test job running with timeout %s", timeout));
    }
}
