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

import net.joelinn.quartz.jobstore.RedisJobStore;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisClientConfig;
import redis.clients.jedis.RedisClient;
import redis.clients.jedis.RedisClusterClient;
import redis.clients.jedis.RedisSentinelClient;
import redis.clients.jedis.UnifiedJedis;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.IntStream;

/**
 * The Redis servers that the tests share, one for each {@link Mode} the store can reach Redis in. Each is a container
 * for the whole run, started when a test first asks for it and stopped by Testcontainers when the JVM exits.
 *
 * <p>The image comes from the {@code redis.image} system property, which the
 * build sets from the property of the same name, so
 * {@code mvn verify -Dredis.image=redis:6.0.5} tests against Redis 6.0.5.</p>
 *
 * <p>A sentinel gives the store its master's address, and a cluster gives the store its node's, as each knows it. So
 * that the store can reach them from this machine, each listens in its container on a free port of this machine, which
 * the container publishes as the same port, and gives its address as {@code 127.0.0.1}. That needs Docker on this
 * machine, as Docker Desktop and GitHub's runners have.</p>
 */
public final class TestRedisServer {
    public static final int REDIS_PORT = 6379;

    private static final int SENTINEL_PORT = 26379;

    private static final String LOCALHOST = "127.0.0.1";

    private static final String MASTER_GROUP_NAME = "testMaster";

    /**
     * How the store reaches Redis.
     */
    public enum Mode {
        /** A single node, through a pool */
        SINGLE,
        /** A master, through a sentinel */
        SENTINEL,
        /** A cluster of one node, which holds every slot */
        CLUSTER
    }

    private final Mode mode;

    private final GenericContainer<?> container;

    /** The host of the node that holds the data, as this machine reaches it */
    private final String host;

    /** The port of the node that holds the data, as this machine reaches it */
    private final int port;

    private TestRedisServer(final Mode mode, final GenericContainer<?> container, final String host, final int port) {
        this.mode = mode;
        this.container = container;
        this.host = host;
        this.port = port;
    }

    /**
     * Gives the server for the given mode, starting it if no test has used it yet.
     */
    public static TestRedisServer get(final Mode mode) {
        return switch (mode) {
            case SINGLE -> Single.SERVER;
            case SENTINEL -> Sentinel.SERVER;
            case CLUSTER -> Cluster.SERVER;
        };
    }

    public Mode mode() {
        return mode;
    }

    /**
     * The host of the node that holds the data: the single node, the sentinel's master or the cluster's node.
     */
    public String host() {
        return host;
    }

    /**
     * The port of the node that holds the data: the single node, the sentinel's master or the cluster's node.
     */
    public int port() {
        return port;
    }

    /**
     * The host the store is given: the single node's, a sentinel's or the cluster node's.
     */
    public String entryHost() {
        return mode == Mode.SENTINEL ? container.getHost() : host;
    }

    /**
     * The port the store is given: the single node's, a sentinel's or the cluster node's.
     */
    public int entryPort() {
        return mode == Mode.SENTINEL ? container.getMappedPort(SENTINEL_PORT) : port;
    }

    /**
     * Gives the database the store uses here, given the one a test asks for: a cluster has only database 0.
     */
    public int database(final int database) {
        return mode == Mode.CLUSTER ? 0 : database;
    }

    /**
     * Sets the given store to reach this server, as its job-store properties would.
     */
    public void configure(final RedisJobStore store) {
        switch (mode) {
            case SINGLE -> {
                store.setHost(host);
                store.setPort(port);
            }
            case SENTINEL -> {
                store.setRedisSentinel(true);
                store.setHost(entryHost() + ":" + entryPort());
                store.setMasterGroupName(MASTER_GROUP_NAME);
            }
            case CLUSTER -> {
                store.setRedisCluster(true);
                store.setHost(entryHost() + ":" + entryPort());
            }
        }
    }

    /**
     * Sets the job-store properties in the given Quartz properties to reach this server.
     */
    public void configure(final Properties config) {
        final String prefix = "org.quartz.jobStore.";
        switch (mode) {
            case SINGLE -> {
                config.setProperty(prefix + "host", host);
                config.setProperty(prefix + "port", Integer.toString(port));
            }
            case SENTINEL -> {
                config.setProperty(prefix + "redisSentinel", "true");
                config.setProperty(prefix + "host", entryHost() + ":" + entryPort());
                config.setProperty(prefix + "masterGroupName", MASTER_GROUP_NAME);
            }
            case CLUSTER -> {
                config.setProperty(prefix + "redisCluster", "true");
                config.setProperty(prefix + "host", entryHost() + ":" + entryPort());
            }
        }
    }

    /**
     * Gives the given store a client of jedis's for this server, through the setter for its kind, as an application
     * would in place of the store's properties. The client keeps jedis's defaults, so it negotiates RESP3.
     *
     * @param store the store, not yet initialized
     * @param database the database a test asks for, which a cluster replaces with 0
     * @return the client, which the store closes when it shuts down
     */
    public UnifiedJedis giveClient(final RedisJobStore store, final int database) {
        final JedisClientConfig config = DefaultJedisClientConfig.builder().database(database(database)).build();
        switch (mode) {
            case SINGLE -> {
                final RedisClient client = RedisClient.builder().hostAndPort(host, port).clientConfig(config).build();
                store.setRedisClient(client);
                return client;
            }
            case SENTINEL -> {
                final RedisSentinelClient client = RedisSentinelClient.builder()
                        .masterName(MASTER_GROUP_NAME)
                        .sentinels(Set.of(new HostAndPort(entryHost(), entryPort())))
                        .clientConfig(config)
                        .build();
                store.setRedisSentinelClient(client);
                return client;
            }
            default -> {
                final RedisClusterClient client = RedisClusterClient.builder()
                        .nodes(Set.of(new HostAndPort(entryHost(), entryPort())))
                        .clientConfig(config)
                        .build();
                store.setRedisClusterClient(client);
                return client;
            }
        }
    }

    /**
     * Empties every database, so that a test starts as it would on a server of
     * its own.
     */
    public void flushAll() {
        try (Jedis jedis = new Jedis(host, port)) {
            jedis.flushAll();
        }
    }

    /**
     * Makes a server of a test's own, from the same image as the shared ones, for a test that stops it.
     *
     * @return a container, not yet started
     */
    public static GenericContainer<?> newContainer() {
        return new GenericContainer<>(image()).withExposedPorts(REDIS_PORT);
    }

    private static DockerImageName image() {
        return DockerImageName.parse(System.getProperty("redis.image", "valkey/valkey:9"));
    }

    /**
     * Gives the container the same port on this machine as it listens on.
     */
    private static void publishAsItself(final GenericContainer<?> container, final int port) {
        container.setPortBindings(List.of(port + ":" + port));
    }

    /**
     * Finds a port that's free on this machine. A cluster's node talks to the others on its own port plus 10,000,
     * which has to be a port too, so the port is at most 50,000.
     */
    private static int freePort() {
        for (int attempt = 0; attempt < 100; attempt++) {
            final int candidate = ThreadLocalRandom.current().nextInt(20_000, 50_000);
            try (ServerSocket socket = new ServerSocket(candidate)) {
                return socket.getLocalPort();
            } catch (IOException e) {
                // in use, so try another
            }
        }
        throw new UncheckedIOException(new IOException("No free port found."));
    }

    private static final class Single {
        static final TestRedisServer SERVER = start();

        private static TestRedisServer start() {
            final GenericContainer<?> container = newContainer();
            container.start();
            return new TestRedisServer(Mode.SINGLE, container, container.getHost(), container.getMappedPort(REDIS_PORT));
        }
    }

    private static final class Sentinel {
        static final TestRedisServer SERVER = start();

        /**
         * Starts a master and a sentinel that watches it, in one container, so that the sentinel reaches the master at
         * the address this machine does.
         */
        private static TestRedisServer start() {
            final int port = freePort();
            final String script = String.join("\n",
                    "SERVER=$(command -v valkey-server || command -v redis-server)",
                    "$SERVER --port " + port + " --protected-mode no --daemonize yes",
                    "printf 'port " + SENTINEL_PORT + "\\nprotected-mode no\\nsentinel monitor " + MASTER_GROUP_NAME + " "
                            + LOCALHOST + " " + port + " 1\\n' > /tmp/sentinel.conf",
                    "exec $SERVER /tmp/sentinel.conf --sentinel");
            final GenericContainer<?> container = new GenericContainer<>(image())
                    .withExposedPorts(port, SENTINEL_PORT)
                    .withCommand("sh", "-c", script);
            publishAsItself(container, port);
            container.start();
            return new TestRedisServer(Mode.SENTINEL, container, LOCALHOST, port);
        }
    }

    private static final class Cluster {
        static final TestRedisServer SERVER = start();

        /**
         * Starts a cluster of one node, and gives it every slot. A command whose keys are in different slots fails
         * here as it would in a larger cluster.
         */
        private static TestRedisServer start() {
            final int port = freePort();
            final GenericContainer<?> container = new GenericContainer<>(image())
                    .withExposedPorts(port)
                    .withCommand("--port", Integer.toString(port), "--protected-mode", "no",
                            "--cluster-enabled", "yes", "--cluster-announce-ip", LOCALHOST);
            publishAsItself(container, port);
            container.start();
            try (Jedis jedis = new Jedis(LOCALHOST, port)) {
                jedis.clusterAddSlots(IntStream.range(0, 16_384).toArray());
                final long deadline = System.currentTimeMillis() + 10_000;
                while (!jedis.clusterInfo().contains("cluster_state:ok")) {
                    if (System.currentTimeMillis() > deadline) {
                        throw new IllegalStateException("The cluster didn't come up: " + jedis.clusterInfo());
                    }
                    Thread.sleep(100);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
            return new TestRedisServer(Mode.CLUSTER, container, LOCALHOST, port);
        }
    }
}
