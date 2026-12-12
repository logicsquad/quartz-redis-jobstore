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
package net.joelinn.quartz.jobstore.mixin;

import com.fasterxml.jackson.annotation.JsonTypeInfo;
import org.quartz.Calendar;

/**
 * Stores a calendar's base calendar with its class, so that it can be read back.
 */
public abstract class BaseCalendarMixin {
    /**
     * Not called: Jackson reads only the mixin's annotations.
     */
    public BaseCalendarMixin() {
    }

    /**
     * Stores the base calendar with its class.
     * @return the base calendar
     */
    @JsonTypeInfo(use = JsonTypeInfo.Id.CLASS)
    public abstract Calendar getBaseCalendar();

    /**
     * Reads the base calendar as the class stored with it.
     * @param baseCalendar the base calendar
     */
    @JsonTypeInfo(use = JsonTypeInfo.Id.CLASS)
    public abstract void setBaseCalendar(Calendar baseCalendar);
}
