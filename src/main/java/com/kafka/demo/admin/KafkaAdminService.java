package com.kafka.demo.admin;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.config.ConfigResource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

/**
 * Kafka管理操作服务
 *
 * 提供主题管理、消费者组管理、集群信息等功能
 *
 * @author Kafka Demo
 */
@Slf4j
@Service
public class KafkaAdminService {

    @Resource
    private KafkaAdmin kafkaAdmin;

    @Value("${kafka.default-partitions:3}")
    private int defaultPartitions;

    @Value("${kafka.default-replication-factor:1}")
    private short defaultReplicationFactor;

    private AdminClient adminClient;

    /**
     * 获取AdminClient实例
     */
    private AdminClient getAdminClient() {
        if (adminClient == null) {
            adminClient = AdminClient.create(kafkaAdmin.getConfigurationProperties());
        }
        return adminClient;
    }

    /**
     * 创建主题
     */
    public boolean createTopic(String topicName, int partitions, short replicationFactor) {
        try {
            NewTopic newTopic = TopicBuilder.name(topicName)
                    .partitions(partitions)
                    .replicas(replicationFactor)
                    .build();

            CreateTopicsResult result = getAdminClient().createTopics(
                Collections.singletonList(newTopic)
            );

            result.all().get();
            log.info("主题创建成功 - Topic: {}, Partitions: {}, Replication: {}",
                topicName, partitions, replicationFactor);
            return true;

        } catch (ExecutionException e) {
            if (e.getCause() instanceof org.apache.kafka.common.errors.TopicExistsException) {
                log.warn("主题已存在 - Topic: {}", topicName);
            } else {
                log.error("创建主题失败 - Topic: {}", topicName, e);
            }
            return false;
        } catch (Exception e) {
            log.error("创建主题失败 - Topic: {}", topicName, e);
            return false;
        }
    }

    /**
     * 创建主题（使用默认配置）
     */
    public boolean createTopic(String topicName) {
        return createTopic(topicName, defaultPartitions, defaultReplicationFactor);
    }

    /**
     * 删除主题
     */
    public boolean deleteTopic(String topicName) {
        try {
            DeleteTopicsResult result = getAdminClient().deleteTopics(
                Collections.singletonList(topicName)
            );

            result.all().get();
            log.info("主题删除成功 - Topic: {}", topicName);
            return true;

        } catch (Exception e) {
            log.error("删除主题失败 - Topic: {}", topicName, e);
            return false;
        }
    }

    /**
     * 列出所有主题
     */
    public Set<String> listTopics() {
        try {
            ListTopicsResult result = getAdminClient().listTopics();
            Set<String> topics = result.names().get();
            log.info("获取主题列表成功，共 {} 个主题", topics.size());
            return topics;

        } catch (Exception e) {
            log.error("获取主题列表失败", e);
            return Collections.emptySet();
        }
    }

    /**
     * 获取主题详情
     */
    public Map<String, TopicDescription> describeTopics(Collection<String> topicNames) {
        try {
            DescribeTopicsResult result = getAdminClient().describeTopics(topicNames);
            Map<String, TopicDescription> descriptions = result.allTopicNames().get();

            descriptions.forEach((topic, description) -> {
                log.info("主题详情 - Topic: {}, Partitions: {}, Internal: {}",
                    topic,
                    description.partitions().size(),
                    description.isInternal());
            });

            return descriptions;

        } catch (Exception e) {
            log.error("获取主题详情失败", e);
            return Collections.emptyMap();
        }
    }

    /**
     * 获取单个主题详情
     */
    public TopicDescription describeTopic(String topicName) {
        Map<String, TopicDescription> descriptions = describeTopics(Collections.singletonList(topicName));
        return descriptions.get(topicName);
    }

    /**
     * 列出所有消费者组
     */
    public Collection<ConsumerGroupListing> listConsumerGroups() {
        try {
            ListConsumerGroupsResult result = getAdminClient().listConsumerGroups();
            Collection<ConsumerGroupListing> groups = result.all().get();

            log.info("获取消费者组列表成功，共 {} 个组", groups.size());
            groups.forEach(group -> log.info("消费者组: {}", group.groupId()));

            return groups;

        } catch (Exception e) {
            log.error("获取消费者组列表失败", e);
            return Collections.emptyList();
        }
    }

    /**
     * 获取消费者组详情
     */
    public ConsumerGroupDescription describeConsumerGroup(String groupId) {
        try {
            DescribeConsumerGroupsResult result = getAdminClient().describeConsumerGroups(
                Collections.singletonList(groupId)
            );

            Map<String, ConsumerGroupDescription> descriptions = result.all().get();
            ConsumerGroupDescription description = descriptions.get(groupId);

            if (description != null) {
                log.info("消费者组详情 - GroupId: {}, State: {}, Members: {}",
                    groupId,
                    description.state(),
                    description.members().size());

                // 打印成员详情
                description.members().forEach(member -> {
                    log.info("  成员: {}, ClientId: {}, Host: {}",
                        member.consumerId(),
                        member.clientId(),
                        member.host());
                });
            }

            return description;

        } catch (Exception e) {
            log.error("获取消费者组详情失败 - GroupId: {}", groupId, e);
            return null;
        }
    }

    /**
     * 删除消费者组
     */
    public boolean deleteConsumerGroup(String groupId) {
        try {
            DeleteConsumerGroupsResult result = getAdminClient().deleteConsumerGroups(
                Collections.singletonList(groupId)
            );

            result.all().get();
            log.info("消费者组删除成功 - GroupId: {}", groupId);
            return true;

        } catch (Exception e) {
            log.error("删除消费者组失败 - GroupId: {}", groupId, e);
            return false;
        }
    }

    /**
     * 获取消费者组偏移量
     */
    public Map<org.apache.kafka.common.TopicPartition, OffsetAndMetadata> getConsumerGroupOffsets(String groupId) {
        try {
            ListConsumerGroupOffsetsResult result = getAdminClient().listConsumerGroupOffsets(groupId);
            Map<org.apache.kafka.common.TopicPartition, OffsetAndMetadata> offsets = result.partitionsToOffsetAndMetadata().get();

            offsets.forEach((topicPartition, offsetAndMetadata) -> {
                log.info("消费者组偏移量 - GroupId: {}, Topic: {}, Partition: {}, Offset: {}",
                    groupId,
                    topicPartition.topic(),
                    topicPartition.partition(),
                    offsetAndMetadata.offset());
            });

            return offsets;

        } catch (Exception e) {
            log.error("获取消费者组偏移量失败 - GroupId: {}", groupId, e);
            return Collections.emptyMap();
        }
    }

    /**
     * 获取集群节点信息
     */
    public Collection<Node> getClusterNodes() {
        try {
            DescribeClusterResult result = getAdminClient().describeCluster();
            Collection<Node> nodes = result.nodes().get();

            log.info("集群节点数: {}", nodes.size());
            nodes.forEach(node -> log.info("节点: {} - {}:{}", node.id(), node.host(), node.port()));

            return nodes;

        } catch (Exception e) {
            log.error("获取集群节点信息失败", e);
            return Collections.emptyList();
        }
    }

    /**
     * 获取集群Controller节点
     */
    public Node getController() {
        try {
            DescribeClusterResult result = getAdminClient().describeCluster();
            Node controller = result.controller().get();

            log.info("Controller节点: {} - {}:{}", controller.id(), controller.host(), controller.port());
            return controller;

        } catch (Exception e) {
            log.error("获取Controller节点失败", e);
            return null;
        }
    }

    /**
     * 修改主题配置
     */
    public boolean alterTopicConfig(String topicName, Map<String, String> configs) {
        try {
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topicName);
            Map<ConfigResource, Config> updateConfigs = new HashMap<>();

            List<ConfigEntry> configEntries = configs.entrySet().stream()
                    .map(entry -> new ConfigEntry(entry.getKey(), entry.getValue()))
                    .collect(Collectors.toList());

            updateConfigs.put(resource, new Config(configEntries));

            AlterConfigsResult result = getAdminClient().alterConfigs(updateConfigs);
            result.all().get();

            log.info("主题配置修改成功 - Topic: {}, Configs: {}", topicName, configs);
            return true;

        } catch (Exception e) {
            log.error("修改主题配置失败 - Topic: {}", topicName, e);
            return false;
        }
    }

    /**
     * 增加主题分区
     */
    public boolean increasePartitions(String topicName, int newPartitionCount) {
        try {
            Map<String, NewPartitions> newPartitions = new HashMap<>();
            newPartitions.put(topicName, NewPartitions.increaseTo(newPartitionCount));

            CreatePartitionsResult result = getAdminClient().createPartitions(newPartitions);
            result.all().get();

            log.info("分区增加成功 - Topic: {}, NewPartitionCount: {}", topicName, newPartitionCount);
            return true;

        } catch (Exception e) {
            log.error("增加分区失败 - Topic: {}", topicName, e);
            return false;
        }
    }

    /**
     * 关闭AdminClient
     */
    public void close() {
        if (adminClient != null) {
            adminClient.close();
            log.info("AdminClient已关闭");
        }
    }
}