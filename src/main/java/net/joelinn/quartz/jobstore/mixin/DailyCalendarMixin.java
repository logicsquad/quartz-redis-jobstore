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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Stores a daily calendar's time range from its fields, which have no getters, and makes the calendar from them.
 */
public abstract class DailyCalendarMixin {
    @JsonProperty
    private int rangeStartingHourOfDay;

    @JsonProperty
    private int rangeStartingMinute;

    @JsonProperty
    private int rangeStartingSecond;

    @JsonProperty
    private int rangeStartingMillis;

    @JsonProperty
    private int rangeEndingHourOfDay;

    @JsonProperty
    private int rangeEndingMinute;

    @JsonProperty
    private int rangeEndingSecond;

    @JsonProperty
    private int rangeEndingMillis;

    /**
     * Not called: Jackson makes the calendar with the constructor this one annotates.
     * @param rangeStartingHourOfDay the hour of the start of the time range
     * @param rangeStartingMinute the minute of the start of the time range
     * @param rangeStartingSecond the second of the start of the time range
     * @param rangeStartingMillis the millisecond of the start of the time range
     * @param rangeEndingHourOfDay the hour of the end of the time range
     * @param rangeEndingMinute the minute of the end of the time range
     * @param rangeEndingSecond the second of the end of the time range
     * @param rangeEndingMillis the millisecond of the end of the time range
     */
    @JsonCreator
    public DailyCalendarMixin(@JsonProperty("rangeStartingHourOfDay") final int rangeStartingHourOfDay,
                              @JsonProperty("rangeStartingMinute") final int rangeStartingMinute,
                              @JsonProperty("rangeStartingSecond") final int rangeStartingSecond,
                              @JsonProperty("rangeStartingMillis") final int rangeStartingMillis,
                              @JsonProperty("rangeEndingHourOfDay") final int rangeEndingHourOfDay,
                              @JsonProperty("rangeEndingMinute") final int rangeEndingMinute,
                              @JsonProperty("rangeEndingSecond") final int rangeEndingSecond,
                              @JsonProperty("rangeEndingMillis") final int rangeEndingMillis) {
    }
}
