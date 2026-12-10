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
package net.joelinn.quartz;

import redis.clients.jedis.Jedis;

import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Reads every key in a Redis database, with its type and value, in a form that sorts and compares predictably.
 *
 * <p>It uses only calls that jedis 3.3.0 and 8.1.0 share, so that the scratch project that made the golden data, on
 * jedis 3.3.0, could use a copy of it (see {@link GoldenData}).</p>
 */
public final class Keyspace {
    private Keyspace() {}

    /**
     * Reads the database that the given connection uses.
     *
     * @param jedis a connection
     * @return each key, mapped to its type ({@code hash}, {@code set}, {@code zset} or {@code string}) and value;
     * a sorted set's scores are longs where they are whole numbers
     */
    public static Map<String, Map<String, Object>> dump(Jedis jedis) {
        Map<String, Map<String, Object>> keyspace = new TreeMap<>();
        for (String key : jedis.keys("*")) {
            final String type = jedis.type(key);
            final Object value;
            switch (type) {
                case "hash":
                    value = new TreeMap<>(jedis.hgetAll(key));
                    break;
                case "set":
                    value = new TreeSet<>(jedis.smembers(key));
                    break;
                case "zset":
                    Map<String, Object> scores = new TreeMap<>();
                    for (String member : jedis.zrange(key, 0, -1)) {
                        final double score = jedis.zscore(key, member);
                        scores.put(member, score == Math.rint(score) ? (Object) (long) score : (Object) score);
                    }
                    value = scores;
                    break;
                case "string":
                    value = jedis.get(key);
                    break;
                default:
                    throw new IllegalStateException("Key " + key + " has type " + type);
            }
            Map<String, Object> entry = new TreeMap<>();
            entry.put("type", type);
            entry.put("value", value);
            keyspace.put(key, entry);
        }
        return keyspace;
    }
}
