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
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.databind.deser.std.StdDeserializer;
import com.fasterxml.jackson.databind.ser.std.ToStringSerializer;
import org.quartz.CronExpression;

import java.io.IOException;

/**
 * Stores a cron calendar's cron expression as a string, and makes the calendar from it.
 */
public abstract class CronCalendarMixin {
    /**
     * Not called: Jackson makes the calendar with the constructor this one annotates.
     * @param expression the cron expression
     */
    @JsonCreator
    public CronCalendarMixin(@JsonProperty("cronExpression") @JsonDeserialize(using = ExpressionDeserializer.class)
                             final String expression) {
    }

    /**
     * Stores the cron expression as a string.
     * @return the cron expression
     */
    @JsonProperty("cronExpression")
    @JsonSerialize(using = ToStringSerializer.class)
    public abstract CronExpression getCronExpression();

    /**
     * Ignored: the calendar is made with the cron expression.
     * @param expression the cron expression
     */
    @JsonIgnore
    public abstract void setCronExpression(String expression);

    /**
     * Ignored: the calendar is made with the cron expression.
     * @param expression the cron expression
     */
    @JsonIgnore
    public abstract void setCronExpression(CronExpression expression);

    /**
     * Reads a cron expression stored as a string, or as the object 2.0 stored, which holds the string as its
     * {@code cronExpression}.
     */
    public static class ExpressionDeserializer extends StdDeserializer<String> {
        /**
         * Creates the deserializer.
         */
        public ExpressionDeserializer() {
            super(String.class);
        }

        @Override
        public String deserialize(final JsonParser parser, final DeserializationContext context) throws IOException {
            final JsonNode node = parser.readValueAsTree();
            final JsonNode expression = node.isObject() ? node.get("cronExpression") : node;
            if (expression == null || !expression.isTextual()) {
                return context.reportInputMismatch(this, "No cron expression in %s", node);
            }
            return expression.asText();
        }
    }
}
