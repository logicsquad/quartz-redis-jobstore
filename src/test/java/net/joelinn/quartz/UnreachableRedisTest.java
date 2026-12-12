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
import org.junit.jupiter.api.Test;
import org.quartz.JobKey;
import org.quartz.JobPersistenceException;
import org.quartz.SchedulerConfigException;
import org.quartz.spi.SchedulerSignaler;
import org.testcontainers.containers.GenericContainer;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.args.ClientType;
import redis.clients.jedis.exceptions.JedisConnectionException;
import redis.clients.jedis.params.ClientKillParams;

import java.net.InetAddress;
import java.net.ServerSocket;

import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;

/**
 * Checks that a Redis the store can't reach, or loses, gives the {@link JobPersistenceException} that Quartz's callers
 * catch, and not one of jedis's unchecked exceptions.
 */
public class UnreachableRedisTest extends BaseTest {
    /**
     * Runs against a single node only: the tests lose a single node, or a connection to one.
     */
    static Stream<TestRedisServer.Mode> modes() {
        return Stream.of(TestRedisServer.Mode.SINGLE);
    }

    @Test
    public void redisThatIsNotListening() throws Exception {
        final int unused;
        try (ServerSocket socket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            unused = socket.getLocalPort();
        }
        RedisJobStore store = initialized(new RedisJobStore(), "127.0.0.1", unused);
        JobPersistenceException e = assertThrows(JobPersistenceException.class, () -> store.retrieveJob(JobKey.jobKey("job")));
        assertInstanceOf(JedisConnectionException.class, e.getCause());
        // What the scheduler's thread calls
        assertThrows(JobPersistenceException.class, () -> store.acquireNextTriggers(System.currentTimeMillis(), 1, 0));
        store.shutdown();
    }

    @Test
    public void redisStoppedBetweenTwoCalls() throws Exception {
        try (GenericContainer<?> redis = TestRedisServer.newContainer()) {
            redis.start();
            RedisJobStore store = initialized(new RedisJobStore(), redis.getHost(), redis.getMappedPort(TestRedisServer.REDIS_PORT));
            store.storeJob(getJobDetail(), false);
            assertNotNull(store.retrieveJob(getJobDetail().getKey()));
            redis.stop();
            JobPersistenceException e = assertThrows(JobPersistenceException.class, () -> store.retrieveJob(getJobDetail().getKey()));
            assertInstanceOf(JedisConnectionException.class, e.getCause());
            store.shutdown();
        }
    }

    /**
     * A connection that Redis has dropped, as it drops them all when it restarts, isn't used: the store tests each
     * connection it borrows for an operation, as 2.0's pool did. A client of jedis's that borrows one for each command
     * without testing it would fail the next command sent on it.
     */
    @Test
    public void connectionsThatRedisDroppedArentUsed() throws Exception {
        try (GenericContainer<?> redis = TestRedisServer.newContainer()) {
            redis.start();
            final String redisHost = redis.getHost();
            final int redisPort = redis.getMappedPort(TestRedisServer.REDIS_PORT);
            RedisJobStore store = initialized(new RedisJobStore(), redisHost, redisPort);
            store.storeJob(getJobDetail(), false);
            try (Jedis other = new Jedis(redisHost, redisPort)) {
                other.clientKill(ClientKillParams.clientKillParams().type(ClientType.NORMAL)
                        .skipMe(ClientKillParams.SkipMe.YES));
            }
            assertNotNull(store.retrieveJob(getJobDetail().getKey()));
            store.shutdown();
        }
    }

    @Test
    public void connectionLostBeforeTheUnlock() throws Exception {
        ConnectionLosingStore store = initialized(new ConnectionLosingStore(), host, port);
        JobPersistenceException e = assertThrows(JobPersistenceException.class, () -> store.loseConnectionInLock(null));
        assertEquals(ConnectionLosingStore.ERROR_MESSAGE, e.getMessage());
        assertInstanceOf(JedisConnectionException.class, e.getCause());
        store.shutdown();
    }

    @Test
    public void connectionLostBeforeTheUnlockKeepsTheFailure() throws Exception {
        ConnectionLosingStore store = initialized(new ConnectionLosingStore(), host, port);
        JobPersistenceException failure = new JobPersistenceException("The work failed.");
        JobPersistenceException e = assertThrows(JobPersistenceException.class, () -> store.loseConnectionInLock(failure));
        assertSame(failure, e.getCause());
        assertEquals(1, e.getSuppressed().length);
        assertInstanceOf(JedisConnectionException.class, e.getSuppressed()[0]);
        store.shutdown();
    }

    private static <S extends RedisJobStore> S initialized(S store, String host, int port) throws SchedulerConfigException {
        store.setHost(host);
        store.setPort(port);
        store.setInstanceId("unreachableRedisTest");
        store.initialize(null, mock(SchedulerSignaler.class));
        return store;
    }

    /**
     * A store whose work, once it holds the lock, has Redis drop the connection it holds the lock on.
     */
    private static class ConnectionLosingStore extends RedisJobStore {
        static final String ERROR_MESSAGE = "Could not do the work.";

        /**
         * Takes the lock, has Redis drop the connection, and then returns, or throws the given failure.
         *
         * @param failure the failure the work ends with, or {@code null} for none
         */
        void loseConnectionInLock(JobPersistenceException failure) throws JobPersistenceException {
            doWithLock(jedis -> {
                final long id = ((Jedis) jedis).clientId();
                try (Jedis other = new Jedis(host, port)) {
                    other.clientKill(ClientKillParams.clientKillParams().id(Long.toString(id)));
                }
                if (failure != null) {
                    throw failure;
                }
                return null;
            }, ERROR_MESSAGE);
        }
    }
}
