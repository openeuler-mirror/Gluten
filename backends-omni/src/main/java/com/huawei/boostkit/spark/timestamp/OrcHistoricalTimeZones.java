/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026-2026. All rights reserved.
 *
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"). You may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.huawei.boostkit.spark.timestamp;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.zone.ZoneOffsetTransition;
import java.util.GregorianCalendar;
import java.util.Locale;
import java.util.TimeZone;
import java.util.TreeSet;

/**
 * JVM offset intervals used by native ORC when decoding historical timestamps.
 *
 * @since 2026-11-26
 */
public final class OrcHistoricalTimeZones {
    // OpenJDK's java.util.TimeZone uses its raw offset before its transition table starts.
    private static final Instant LEGACY_TABLE_START = Instant.parse("1900-01-01T00:00:00Z");
    private static final Instant LOOKUP_END = Instant.EPOCH.plusSeconds(172800);
    private static final LocalDateTime ORC_EPOCH = LocalDateTime.of(2015, 1, 1, 0, 0);

    private OrcHistoricalTimeZones() {}

    /**
     * Serializes historical offset tables for the available JVM time zones and the default reader
     * time zone for use by native ORC.
     *
     * @return UTF-8 JSON containing the offset tables and the reader time zone ID
     */
    public static byte[] serialize() {
        TimeZone reader = TimeZone.getDefault();
        ObjectNode result = JsonNodeFactory.instance.objectNode();
        ObjectNode zones = result.putObject("zones");
        for (String id : TimeZone.getAvailableIDs()) {
            zones.set(id, buildTable(TimeZone.getTimeZone(id)));
        }
        zones.set(reader.getID(), buildTable(reader));
        result.put("reader", reader.getID());
        return result.toString().getBytes(StandardCharsets.UTF_8);
    }

    // Layout: ORC epoch seconds, initial offset seconds, then [transition seconds, offset seconds] pairs.
    static ArrayNode buildTable(TimeZone zone) {
        ArrayNode table = JsonNodeFactory.instance.arrayNode();
        // Match the legacy calendar/timezone used to parse the ORC base timestamp in Java ORC.
        GregorianCalendar calendar = new GregorianCalendar(zone, Locale.ROOT);
        calendar.clear();
        calendar.set(ORC_EPOCH.getYear(), ORC_EPOCH.getMonthValue() - 1, ORC_EPOCH.getDayOfMonth());
        table.add(calendar.getTimeInMillis() / 1000);
        int initial = zone.getOffset(Long.MIN_VALUE) / 1000;
        table.add(initial);
        TreeSet<Instant> candidates = new TreeSet<>();
        candidates.add(LEGACY_TABLE_START);
        for (ZoneOffsetTransition transition : zone.toZoneId().getRules().getTransitions()) {
            Instant instant = transition.getInstant();
            // The reader lookup is repeated after shifting the timestamp, potentially into 1970.
            if (instant.isBefore(LOOKUP_END)) {
                candidates.add(instant);
            }
        }
        int previous = initial;
        for (Instant instant : candidates) {
            previous = appendOffset(table, zone, instant, previous);
        }
        return table;
    }

    private static int appendOffset(ArrayNode table, TimeZone zone, Instant instant, int previous) {
        int offset = offsetSeconds(zone, instant);
        if (offset != previous) {
            table.add(instant.getEpochSecond());
            table.add(offset);
        }
        return offset;
    }

    private static int offsetSeconds(TimeZone zone, Instant instant) {
        return zone.getOffset(instant.toEpochMilli()) / 1000;
    }
}
