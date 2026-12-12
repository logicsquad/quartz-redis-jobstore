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
import org.quartz.JobDetail;
import org.quartz.spi.SchedulerSignaler;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;

/**
 * Checks how the store reads the {@code host} property for a sentinel or a cluster: a comma-separated list of hosts,
 * each as {@code host} or {@code host:port}, where a host without a port takes the {@code port} property.
 */
public class HostListTest extends BaseTest {
    static Stream<TestRedisServer.Mode> modes() {
        return Stream.of(TestRedisServer.Mode.SENTINEL, TestRedisServer.Mode.CLUSTER);
    }

    @Test
    public void aHostWithoutAPortTakesThePortProperty() throws Exception {
        assertStoreWorks(server.entryHost(), server.entryPort());
    }

    @Test
    public void aHostThatCannotBeReachedIsPassedOver() throws Exception {
        final int unused;
        try (ServerSocket socket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            unused = socket.getLocalPort();
        }
        assertStoreWorks("127.0.0.1:" + unused + "," + server.entryHost() + ":" + server.entryPort(), unused);
    }

    /**
     * Stores and reads back a job through a store given the host and port properties.
     */
    private void assertStoreWorks(final String hosts, final int port) throws Exception {
        final RedisJobStore store = new RedisJobStore();
        server.configure(store);
        store.setHost(hosts);
        store.setPort(port);
        store.setInstanceId("hostListTest");
        store.setDatabase(server.database(1));
        store.initialize(null, mock(SchedulerSignaler.class));
        try {
            final JobDetail job = getJobDetail();
            store.storeJob(job, false);
            assertEquals(job.getKey(), store.retrieveJob(job.getKey()).getKey());
        } finally {
            store.shutdown();
        }
    }
}
