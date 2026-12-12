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

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Checks that the store runs without org.json and Gson, which its POM excludes from jedis. With neither on the test
 * classpath, every other test runs the store without them, in each mode. This also links the classes the store uses
 * for each mode, and for the clients an application can give it, which would fail if they needed either library to
 * load.
 */
public class JsonLibrariesExcludedTest {
    @ParameterizedTest
    @ValueSource(strings = {"org.json.JSONObject", "com.google.gson.Gson"})
    public void notOnTheClasspath(String className) {
        assertThrows(ClassNotFoundException.class, () -> Class.forName(className));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "net.joelinn.quartz.jobstore.RedisClusterStorage",
            "redis.clients.jedis.JedisCluster",
            "redis.clients.jedis.UnifiedJedis",
            "redis.clients.jedis.ClusterCommandObjects",
            "redis.clients.jedis.RedisClient",
            "redis.clients.jedis.RedisSentinelClient",
            "redis.clients.jedis.RedisClusterClient",
            "redis.clients.jedis.providers.PooledConnectionProvider",
            "redis.clients.jedis.providers.SentineledConnectionProvider"
    })
    public void clusterAndSentinelClassesLink(String className) {
        assertDoesNotThrow(() -> Class.forName(className, true, getClass().getClassLoader()));
    }
}
