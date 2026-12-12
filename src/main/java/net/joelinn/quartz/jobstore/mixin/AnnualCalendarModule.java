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

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.BeanDescription;
import com.fasterxml.jackson.databind.BeanProperty;
import com.fasterxml.jackson.databind.DeserializationConfig;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.SerializationConfig;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.deser.BeanDeserializerModifier;
import com.fasterxml.jackson.databind.deser.std.DelegatingDeserializer;
import com.fasterxml.jackson.databind.jsontype.TypeDeserializer;
import com.fasterxml.jackson.databind.jsontype.TypeSerializer;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.fasterxml.jackson.databind.ser.BeanSerializerModifier;
import com.fasterxml.jackson.databind.ser.ContextualSerializer;
import com.fasterxml.jackson.databind.ser.ResolvableSerializer;
import com.fasterxml.jackson.databind.ser.std.StdSerializer;
import org.quartz.impl.calendar.AnnualCalendar;

import java.io.IOException;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.GregorianCalendar;
import java.util.TimeZone;

/**
 * Stores each of an annual calendar's excluded days as noon on that day in the calendar's time zone, or the JVM's
 * default when it has none, and reads each back as a day in that time zone. An annual calendar compares only the month
 * and day of the month of each excluded day, which Jackson would otherwise store as the instant it was given, and read
 * back as that instant's date in UTC.
 */
public class AnnualCalendarModule extends SimpleModule {
    /**
     * Creates the module.
     */
    public AnnualCalendarModule() {
        super(AnnualCalendarModule.class.getSimpleName());
        setSerializerModifier(new BeanSerializerModifier() {
            @Override
            public JsonSerializer<?> modifySerializer(final SerializationConfig config, final BeanDescription description,
                                                      final JsonSerializer<?> serializer) {
                return AnnualCalendar.class.isAssignableFrom(description.getBeanClass())
                        ? new DaysAtNoonSerializer(serializer) : serializer;
            }
        });
        setDeserializerModifier(new BeanDeserializerModifier() {
            @Override
            public JsonDeserializer<?> modifyDeserializer(final DeserializationConfig config,
                                                          final BeanDescription description,
                                                          final JsonDeserializer<?> deserializer) {
                return AnnualCalendar.class.isAssignableFrom(description.getBeanClass())
                        ? new DaysInTimeZoneDeserializer(deserializer) : deserializer;
            }
        });
    }

    /**
     * Gives the time zone the calendar works in.
     */
    private static TimeZone timeZoneOf(final AnnualCalendar calendar) {
        return calendar.getTimeZone() == null ? TimeZone.getDefault() : calendar.getTimeZone();
    }

    /**
     * Writes an annual calendar as Jackson would, but with each excluded day as noon on that day in the calendar's time
     * zone.
     */
    private static class DaysAtNoonSerializer extends StdSerializer<AnnualCalendar>
            implements ContextualSerializer, ResolvableSerializer {
        private final JsonSerializer<Object> delegate;

        @SuppressWarnings("unchecked")
        DaysAtNoonSerializer(final JsonSerializer<?> delegate) {
            super(AnnualCalendar.class);
            this.delegate = (JsonSerializer<Object>) delegate;
        }

        @Override
        public void resolve(final SerializerProvider provider) throws JsonMappingException {
            if (delegate instanceof ResolvableSerializer resolvable) {
                resolvable.resolve(provider);
            }
        }

        @Override
        public JsonSerializer<?> createContextual(final SerializerProvider provider, final BeanProperty property)
                throws JsonMappingException {
            if (delegate instanceof ContextualSerializer contextual) {
                final JsonSerializer<?> serializer = contextual.createContextual(provider, property);
                return serializer == delegate ? this : new DaysAtNoonSerializer(serializer);
            }
            return this;
        }

        @Override
        public void serialize(final AnnualCalendar calendar, final JsonGenerator generator,
                              final SerializerProvider provider) throws IOException {
            delegate.serialize(withDaysAtNoon(calendar), generator, provider);
        }

        @Override
        public void serializeWithType(final AnnualCalendar calendar, final JsonGenerator generator,
                                      final SerializerProvider provider, final TypeSerializer typeSerializer)
                throws IOException {
            delegate.serializeWithType(withDaysAtNoon(calendar), generator, provider, typeSerializer);
        }

        /**
         * Gives a copy of the calendar with each excluded day, its date as in the time zone it was given in, at noon in
         * the calendar's time zone.
         */
        private static AnnualCalendar withDaysAtNoon(final AnnualCalendar calendar) {
            final ArrayList<Calendar> days = new ArrayList<>();
            for (final Calendar day : calendar.getDaysExcluded()) {
                final LocalDate date = LocalDate.ofInstant(day.toInstant(), day.getTimeZone().toZoneId());
                days.add(GregorianCalendar.from(date.atTime(LocalTime.NOON).atZone(timeZoneOf(calendar).toZoneId())));
            }
            final AnnualCalendar copy = (AnnualCalendar) calendar.clone();
            copy.setDaysExcluded(days);
            return copy;
        }
    }

    /**
     * Reads an annual calendar as Jackson would, but with each excluded day in the calendar's time zone rather than in
     * UTC.
     */
    private static class DaysInTimeZoneDeserializer extends DelegatingDeserializer {
        DaysInTimeZoneDeserializer(final JsonDeserializer<?> delegate) {
            super(delegate);
        }

        @Override
        protected JsonDeserializer<?> newDelegatingInstance(final JsonDeserializer<?> delegate) {
            return new DaysInTimeZoneDeserializer(delegate);
        }

        @Override
        public Object deserialize(final JsonParser parser, final DeserializationContext context) throws IOException {
            return withDaysInTimeZone(_delegatee.deserialize(parser, context));
        }

        @Override
        public Object deserializeWithType(final JsonParser parser, final DeserializationContext context,
                                          final TypeDeserializer typeDeserializer) throws IOException {
            return withDaysInTimeZone(_delegatee.deserializeWithType(parser, context, typeDeserializer));
        }

        /**
         * Puts each of the calendar's excluded days in the calendar's time zone, at the instant it was stored as.
         */
        private static Object withDaysInTimeZone(final Object value) {
            if (value instanceof AnnualCalendar calendar) {
                final ArrayList<Calendar> days = new ArrayList<>();
                for (final Calendar day : calendar.getDaysExcluded()) {
                    final GregorianCalendar inTimeZone = new GregorianCalendar(timeZoneOf(calendar));
                    inTimeZone.setTimeInMillis(day.getTimeInMillis());
                    days.add(inTimeZone);
                }
                calendar.setDaysExcluded(days);
            }
            return value;
        }
    }
}
