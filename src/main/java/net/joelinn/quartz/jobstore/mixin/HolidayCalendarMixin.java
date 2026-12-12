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

import java.util.Date;
import java.util.SortedSet;
import java.util.TreeSet;

/**
 * Stores a holiday calendar's excluded dates from its field, dates, rather than through its getter.
 * @author Joe Linn
 *         10/30/2016
 */
public class HolidayCalendarMixin {
    /**
     * Not called: Jackson reads only the mixin's annotations.
     */
    public HolidayCalendarMixin() {
    }

    @JsonProperty
    private TreeSet<Date> dates;


    /**
     * Ignored: the dates are stored from the field instead.
     * @return null: Jackson reads only the annotation
     */
    @JsonIgnore
    public SortedSet<Date> getExcludedDates() {
        return null;
    }
}
