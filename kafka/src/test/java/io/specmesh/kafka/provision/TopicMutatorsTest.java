/*
 * Copyright 2023 SpecMesh Contributors (https://github.com/specmesh)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.specmesh.kafka.provision;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.specmesh.kafka.provision.TopicMutators.UpdateMutator;
import io.specmesh.kafka.provision.TopicProvisioner.Topic;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigsResult;
import org.apache.kafka.clients.admin.CreatePartitionsResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.TopicConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/** Fussy mutation tests */
@ExtendWith(MockitoExtension.class)
class TopicMutatorsTest {

    @Mock Admin client;
    @Mock KafkaFuture<TopicDescription> descriptionFuture;
    @Mock KafkaFuture<Void> createPartitionsFuture;
    @Mock KafkaFuture<Void> alterConfigsFuture;

    @Test
    void shouldWriteUpdatesForRetentionChange() throws Exception {
        final var topicWriter = new UpdateMutator(client);

        // Mock hell - crappy admin api
        when(descriptionFuture.get(Provisioner.REQUEST_TIMEOUT, TimeUnit.SECONDS))
                .thenReturn(getTopicDescription());

        final var describeResult = mock(DescribeTopicsResult.class);

        // test value of existing topic
        when(describeResult.topicNameValues()).thenReturn(Map.of("test", descriptionFuture));

        when(client.describeTopics(List.of("test"))).thenReturn(describeResult);

        final var alterConfigsResult = mock(AlterConfigsResult.class);
        when(alterConfigsResult.all()).thenReturn(alterConfigsFuture);
        when(alterConfigsFuture.get(Provisioner.REQUEST_TIMEOUT, TimeUnit.SECONDS))
                .thenReturn(null);
        when(client.incrementalAlterConfigs(any(), any())).thenReturn(alterConfigsResult);

        // test
        final var updates =
                List.of(
                        Topic.builder()
                                .name("test")
                                .state(Status.STATE.UPDATE)
                                .partitions(1)
                                .config(Map.of(TopicConfig.RETENTION_MS_CONFIG, "1000"))
                                .build());
        final var updated = topicWriter.mutate(updates);
        final var next = updated.iterator().next();

        // verify
        assertThat(next.state(), is(Status.STATE.UPDATED));
        assertThat(next.messages(), is(containsString(TopicConfig.RETENTION_MS_CONFIG)));
        assertThat(next.config().get(TopicConfig.RETENTION_MS_CONFIG), is("1000"));
    }

    @Test
    void shouldWriteUpdatesToPartitionsWhenLarger() throws Exception {
        final var topicWriter = new UpdateMutator(client);

        // Mock hell - crappy admin api
        when(descriptionFuture.get(Provisioner.REQUEST_TIMEOUT, TimeUnit.SECONDS))
                .thenReturn(getTopicDescription());

        final var describeResult = mock(DescribeTopicsResult.class);

        // test value of existing topic
        when(describeResult.topicNameValues()).thenReturn(Map.of("test", descriptionFuture));

        when(client.describeTopics(List.of("test"))).thenReturn(describeResult);

        final var createPartitionsResult = mock(CreatePartitionsResult.class);
        when(createPartitionsResult.all()).thenReturn(createPartitionsFuture);
        when(createPartitionsFuture.get(Provisioner.REQUEST_TIMEOUT, TimeUnit.SECONDS))
                .thenReturn(null);
        when(client.createPartitions(any(), any())).thenReturn(createPartitionsResult);

        final var alterConfigsResult = mock(AlterConfigsResult.class);
        when(alterConfigsResult.all()).thenReturn(alterConfigsFuture);
        when(alterConfigsFuture.get(Provisioner.REQUEST_TIMEOUT, TimeUnit.SECONDS))
                .thenReturn(null);
        when(client.incrementalAlterConfigs(any(), any())).thenReturn(alterConfigsResult);

        // test
        final var updates =
                List.of(
                        Topic.builder()
                                .name("test")
                                .state(Status.STATE.UPDATE)
                                .partitions(999)
                                .build());
        final var updated = topicWriter.mutate(updates);
        final var next = updated.iterator().next();

        // verify
        assertThat(next.state(), is(Status.STATE.UPDATED));
        assertThat(next.messages(), is(containsString("Updated partitionCount")));
        assertThat(next.partitions(), is(999));
    }

    private static TopicDescription getTopicDescription() {
        return new TopicDescription(
                "test",
                false,
                List.of(
                        new TopicPartitionInfo(
                                1, new Node(1, "host", 33000), List.of(), List.of())));
    }
}
