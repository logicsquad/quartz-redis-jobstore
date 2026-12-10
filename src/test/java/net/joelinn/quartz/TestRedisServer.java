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

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;
import redis.clients.jedis.Jedis;

/**
 * The Redis server that the tests share: one container for the whole run,
 * started when a test first asks for it and stopped by Testcontainers when
 * the JVM exits.
 *
 * <p>The image comes from the {@code redis.image} system property, which the
 * build sets from the property of the same name, so
 * {@code mvn verify -Dredis.image=redis:6.0.5} tests against Redis 6.0.5.</p>
 */
public final class TestRedisServer {
    public static final int REDIS_PORT = 6379;

    private static final GenericContainer<?> CONTAINER = newContainer();

    static {
        CONTAINER.start();
    }

    private TestRedisServer() {}

    public static String host() {
        return CONTAINER.getHost();
    }

    public static int port() {
        return CONTAINER.getMappedPort(REDIS_PORT);
    }

    /**
     * Makes a server of a test's own, from the same image as the shared one, for a test that stops it.
     *
     * @return a container, not yet started
     */
    public static GenericContainer<?> newContainer() {
        return new GenericContainer<>(DockerImageName.parse(System.getProperty("redis.image", "valkey/valkey:9")))
                .withExposedPorts(REDIS_PORT);
    }

    /**
     * Empties every database, so that a test starts as it would on a server of
     * its own.
     */
    public static void flushAll() {
        try (Jedis jedis = new Jedis(host(), port())) {
            jedis.flushAll();
        }
    }
}
