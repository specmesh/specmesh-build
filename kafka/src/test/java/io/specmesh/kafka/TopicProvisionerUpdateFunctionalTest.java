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

package io.specmesh.kafka;

import static io.specmesh.kafka.util.AssertEventually.assertThatEventually;
import static org.apache.kafka.common.acl.AclOperation.ALL;
import static org.apache.kafka.common.acl.AclOperation.IDEMPOTENT_WRITE;
import static org.apache.kafka.common.acl.AclPermissionType.ALLOW;
import static org.apache.kafka.common.resource.PatternType.LITERAL;
import static org.apache.kafka.common.resource.PatternType.PREFIXED;
import static org.apache.kafka.common.resource.Resource.CLUSTER_NAME;
import static org.apache.kafka.common.resource.ResourceType.CLUSTER;
import static org.apache.kafka.common.resource.ResourceType.GROUP;
import static org.apache.kafka.common.resource.ResourceType.TRANSACTIONAL_ID;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import io.specmesh.kafka.provision.Status.STATE;
import io.specmesh.kafka.provision.TopicProvisioner;
import io.specmesh.kafka.provision.TopicProvisioner.Topic;
import io.specmesh.test.TestSpecLoader;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicListing;
import org.apache.kafka.common.acl.AccessControlEntry;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.resource.ResourcePattern;
import org.hamcrest.Matchers;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Tests execution DryRuns and UPDATES where the provisioner-functional-test-api.yml is already
 * provisioned
 */
@SuppressFBWarnings(
        value = "IC_INIT_CIRCULARITY",
        justification = "shouldHaveInitializedEnumsCorrectly() proves this is false positive")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@Tag("ContainerisedTest")
class TopicProvisionerUpdateFunctionalTest {

    private static final KafkaApiSpec API_SPEC =
            TestSpecLoader.loadFromClassPath("provisioner-functional-test-api.yaml");

    private static final KafkaApiSpec API_UPDATE_SPEC =
            TestSpecLoader.loadFromClassPath("provisioner-update-functional-test-api.yaml");

    private static final String USER_SIGNED_UP = "simple.provision_demo._public.user_signed_up";
    private static final String USER_INFO = "simple.provision_demo._protected.user_info";

    private enum Domain {
        /** The domain associated with the spec. */
        SELF(API_SPEC.id()),
        /** An unrelated domain. */
        UNRELATED("london.hammersmith.transport"),
        /** A domain granted access to the protected topic. */
        LIMITED("some.other.domain.root");

        final String domainId;

        Domain(final String name) {
            this.domainId = name;
        }
    }

    private static final String ADMIN_USER = "admin";

    private Admin admin;

    @RegisterExtension
    private static final KafkaEnvironment KAFKA_ENV =
            DockerKafkaEnvironment.builder()
                    .withSaslAuthentication(
                            ADMIN_USER,
                            ADMIN_USER + "-secret",
                            Domain.SELF.domainId,
                            Domain.SELF.domainId + "-secret")
                    .withKafkaAcls(aclsForOtherDomain(Domain.LIMITED))
                    .withKafkaAcls(aclsForOtherDomain(Domain.UNRELATED))
                    .build();

    @BeforeEach
    void setUp() {
        admin = KAFKA_ENV.adminClient();
    }

    @AfterEach
    void tearDown() {
        if (admin != null) {
            admin.close();
        }
    }

    @Test
    @Order(1)
    void shouldProvisionExistingSpec() {
        // When:
        TopicProvisioner.provision(false, false, 1.0, API_SPEC, admin);

        // Then:
        assertThat(domainTopics(), is(Set.of(USER_SIGNED_UP, USER_INFO)));
        // the new config is not yet present - it isn't mentioned in the original spec
        assertThat(
                liveTopicConfig(USER_SIGNED_UP).get(TopicConfig.MAX_COMPACTION_LAG_MS_CONFIG),
                is(not("86400000")));
        assertThat(
                liveTopicConfigSource(USER_SIGNED_UP, TopicConfig.MAX_COMPACTION_LAG_MS_CONFIG),
                is(ConfigEntry.ConfigSource.DEFAULT_CONFIG));
        // whereas retention.ms IS already an explicit dynamic override, from the original spec
        assertThat(
                liveTopicConfigSource(USER_SIGNED_UP, TopicConfig.RETENTION_MS_CONFIG),
                is(ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG));
    }

    @Test
    @Order(2)
    void shouldDoTopicUpdates() {
        // DRY RUN Test
        final var dryRunChangeset =
                TopicProvisioner.provision(true, false, 1.0, API_UPDATE_SPEC, admin);

        assertThat(
                dryRunChangeset.stream().map(Topic::name).collect(Collectors.toSet()),
                is(Set.of(USER_SIGNED_UP)));

        final var dryFirstUpdate = dryRunChangeset.iterator().next();

        assertThat(dryFirstUpdate.state(), is(STATE.UPDATE));

        // REAL Test
        final var changeset = TopicProvisioner.provision(false, false, 1.0, API_UPDATE_SPEC, admin);

        final var change = changeset.iterator().next();

        assertThat(change.name(), is(USER_SIGNED_UP));
        assertThat(change.partitions(), is(99));
        assertThat(change.messages(), is(Matchers.containsString("partitions")));
        assertThat(change.config().get(TopicConfig.RETENTION_MS_CONFIG), is("999000"));
        assertThat(change.messages(), is(Matchers.containsString(TopicConfig.RETENTION_MS_CONFIG)));

        // And: a config key that didn't exist anywhere in the original spec is picked up
        // and applied to the already-existing topic too
        assertThat(change.config().get(TopicConfig.MAX_COMPACTION_LAG_MS_CONFIG), is("86400000"));
        assertThat(
                change.messages(),
                is(Matchers.containsString(TopicConfig.MAX_COMPACTION_LAG_MS_CONFIG)));

        // And: the change is actually live on the broker, not just in the in-memory changeset
        // (config propagation to the broker's live config cache is async/eventually-consistent,
        // even though the admin call above blocks until the controller has acknowledged it)
        assertThatEventually(
                () -> liveTopicConfig(USER_SIGNED_UP).get(TopicConfig.MAX_COMPACTION_LAG_MS_CONFIG),
                is("86400000"));
        assertThatEventually(
                () -> liveTopicConfig(USER_SIGNED_UP).get(TopicConfig.RETENTION_MS_CONFIG),
                is("999000"));

        // And: the config that already had a dynamic override (retention.ms) is updated in
        // place - still reported as a dynamic override, just with the new value
        assertThat(
                liveTopicConfigSource(USER_SIGNED_UP, TopicConfig.RETENTION_MS_CONFIG),
                is(ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG));

        // And: the config with no prior override (max.compaction.lag.ms) becomes a new dynamic
        // override
        assertThat(
                liveTopicConfigSource(USER_SIGNED_UP, TopicConfig.MAX_COMPACTION_LAG_MS_CONFIG),
                is(ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG));
    }

    @Test
    @Order(5)
    void shouldCleanupNonSpecTopicsDryRun() throws Exception {
        admin.createTopics(List.of(new NewTopic(API_SPEC.id() + ".should.not.be", 1, (short) 1)))
                .all()
                .get(20, TimeUnit.SECONDS);

        assertThatEventually(
                this::domainTopics,
                is(Set.of(USER_SIGNED_UP, USER_INFO, "simple.provision_demo.should.not.be")));

        // create the unspecified topic
        final var unSpecifiedTopics = TopicProvisioner.provision(true, true, 1.0, API_SPEC, admin);
        // 'should.not.be' topic that should not be
        assertThat(unSpecifiedTopics, is(hasSize(1)));
        assertThat(unSpecifiedTopics.iterator().next().state(), is(STATE.DELETE));
        assertThat(domainTopics(), hasItem("simple.provision_demo.should.not.be"));
    }

    @Test
    @Order(6)
    void shouldCleanupNonSpecTopicsIRL() {
        assertThat(
                domainTopics(),
                is(Set.of(USER_SIGNED_UP, USER_INFO, "simple.provision_demo.should.not.be")));

        // create the unspecified topic
        final var unSpecifiedTopics = TopicProvisioner.provision(false, true, 1.0, API_SPEC, admin);

        // 'should.not.be' topic that should not be
        assertThat(unSpecifiedTopics, is(hasSize(1)));
        assertThat(unSpecifiedTopics.iterator().next().state(), is(STATE.DELETED));

        // 'should.not.be' topic was removed
        assertThat(domainTopics(), is(Set.of(USER_SIGNED_UP, USER_INFO)));
    }

    private Set<String> domainTopics() {
        try {
            return admin.listTopics().listings().get().stream()
                    .map(TopicListing::name)
                    .filter(t -> t.startsWith(API_SPEC.id()))
                    .collect(Collectors.toUnmodifiableSet());
        } catch (Exception e) {
            throw new AssertionError("Failed to list domain topics", e);
        }
    }

    private Map<String, String> liveTopicConfig(final String topicName) {
        try {
            final var resource = new ConfigResource(ConfigResource.Type.TOPIC, topicName);
            return admin
                    .describeConfigs(Set.of(resource))
                    .all()
                    .get(20, TimeUnit.SECONDS)
                    .get(resource)
                    .entries()
                    .stream()
                    .collect(Collectors.toMap(ConfigEntry::name, ConfigEntry::value));
        } catch (Exception e) {
            throw new AssertionError("Failed to describe topic config for " + topicName, e);
        }
    }

    private ConfigEntry.ConfigSource liveTopicConfigSource(
            final String topicName, final String configKey) {
        try {
            final var resource = new ConfigResource(ConfigResource.Type.TOPIC, topicName);
            return admin
                    .describeConfigs(Set.of(resource))
                    .all()
                    .get(20, TimeUnit.SECONDS)
                    .get(resource)
                    .entries()
                    .stream()
                    .filter(entry -> entry.name().equals(configKey))
                    .findFirst()
                    .orElseThrow()
                    .source();
        } catch (Exception e) {
            throw new AssertionError("Failed to describe topic config source for " + topicName, e);
        }
    }

    private static Set<AclBinding> aclsForOtherDomain(final Domain domain) {
        final String principal = "User:" + domain.domainId;
        return Set.of(
                new AclBinding(
                        new ResourcePattern(CLUSTER, CLUSTER_NAME, LITERAL),
                        new AccessControlEntry(principal, "*", IDEMPOTENT_WRITE, ALLOW)),
                new AclBinding(
                        new ResourcePattern(GROUP, domain.domainId, LITERAL),
                        new AccessControlEntry(principal, "*", ALL, ALLOW)),
                new AclBinding(
                        new ResourcePattern(TRANSACTIONAL_ID, domain.domainId, PREFIXED),
                        new AccessControlEntry(principal, "*", ALL, ALLOW)));
    }
}
