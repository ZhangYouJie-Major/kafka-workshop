package com.kafka.demo.controller;

import com.kafka.demo.admin.KafkaAdminService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.*;

/**
 * Kafka管理控制器
 *
 * 提供Kafka集群管理相关的REST API接口
 *
 * @author Kafka Demo
 */
@Slf4j
@RestController
@RequestMapping("/api/admin")
@Tag(name = "管理API", description = "Kafka集群管理相关接口")
public class AdminController {

    @Autowired
    private KafkaAdminService kafkaAdminService;

    /**
     * 获取所有主题列表
     */
    @GetMapping("/topics")
    @Operation(summary = "获取主题列表", description = "获取Kafka集群中的所有主题")
    public ResponseEntity<Map<String, Object>> listTopics() {
        log.info("获取主题列表");

        Set<String> topics = kafkaAdminService.listTopics();

        Map<String, Object> response = new HashMap<>();
        response.put("success", true);
        response.put("count", topics.size());
        response.put("topics", topics);

        return ResponseEntity.ok(response);
    }

    /**
     * 获取主题详情
     */
    @GetMapping("/topics/{topicName}")
    @Operation(summary = "获取主题详情", description = "获取指定主题的详细信息")
    public ResponseEntity<Map<String, Object>> getTopicDetails(@PathVariable String topicName) {
        log.info("获取主题详情 - Topic: {}", topicName);

        TopicDescription description = kafkaAdminService.describeTopic(topicName);

        if (description == null) {
            Map<String, Object> error = new HashMap<>();
            error.put("success", false);
            error.put("message", "主题不存在: " + topicName);
            return ResponseEntity.notFound().build();
        }

        Map<String, Object> response = new HashMap<>();
        response.put("success", true);
        response.put("topic", topicName);
        response.put("partitions", description.partitions().size());
        response.put("internal", description.isInternal());
        response.put("partitionDetails", description.partitions());

        return ResponseEntity.ok(response);
    }

    /**
     * 创建主题
     */
    @PostMapping("/topics")
    @Operation(summary = "创建主题", description = "创建新的Kafka主题")
    public ResponseEntity<Map<String, Object>> createTopic(
            @RequestParam String topicName,
            @RequestParam(defaultValue = "3") int partitions,
            @RequestParam(defaultValue = "1") short replicationFactor) {

        log.info("创建主题 - Topic: {}, Partitions: {}, Replication: {}",
            topicName, partitions, replicationFactor);

        boolean success = kafkaAdminService.createTopic(topicName, partitions, replicationFactor);

        Map<String, Object> response = new HashMap<>();
        response.put("success", success);
        response.put("topic", topicName);

        if (success) {
            response.put("message", "主题创建成功");
            response.put("partitions", partitions);
            response.put("replicationFactor", replicationFactor);
            return ResponseEntity.ok(response);
        } else {
            response.put("message", "主题创建失败或已存在");
            return ResponseEntity.badRequest().body(response);
        }
    }

    /**
     * 删除主题
     */
    @DeleteMapping("/topics/{topicName}")
    @Operation(summary = "删除主题", description = "删除指定的Kafka主题")
    public ResponseEntity<Map<String, Object>> deleteTopic(@PathVariable String topicName) {
        log.info("删除主题 - Topic: {}", topicName);

        boolean success = kafkaAdminService.deleteTopic(topicName);

        Map<String, Object> response = new HashMap<>();
        response.put("success", success);
        response.put("topic", topicName);
        response.put("message", success ? "主题删除成功" : "主题删除失败");

        return success ? ResponseEntity.ok(response) : ResponseEntity.badRequest().body(response);
    }

    /**
     * 增加主题分区
     */
    @PutMapping("/topics/{topicName}/partitions")
    @Operation(summary = "增加分区", description = "增加主题的分区数量")
    public ResponseEntity<Map<String, Object>> increasePartitions(
            @PathVariable String topicName,
            @RequestParam int newPartitionCount) {

        log.info("增加主题分区 - Topic: {}, NewCount: {}", topicName, newPartitionCount);

        boolean success = kafkaAdminService.increasePartitions(topicName, newPartitionCount);

        Map<String, Object> response = new HashMap<>();
        response.put("success", success);
        response.put("topic", topicName);
        response.put("newPartitionCount", newPartitionCount);
        response.put("message", success ? "分区增加成功" : "分区增加失败");

        return success ? ResponseEntity.ok(response) : ResponseEntity.badRequest().body(response);
    }

    /**
     * 获取消费者组列表
     */
    @GetMapping("/consumer-groups")
    @Operation(summary = "获取消费者组列表", description = "获取所有消费者组")
    public ResponseEntity<Map<String, Object>> listConsumerGroups() {
        log.info("获取消费者组列表");

        Collection<ConsumerGroupListing> groups = kafkaAdminService.listConsumerGroups();

        List<Map<String, Object>> groupList = new ArrayList<>();
        groups.forEach(group -> {
            Map<String, Object> groupInfo = new HashMap<>();
            groupInfo.put("groupId", group.groupId());
            groupInfo.put("isSimple", group.isSimpleConsumerGroup());
            groupList.add(groupInfo);
        });

        Map<String, Object> response = new HashMap<>();
        response.put("success", true);
        response.put("count", groups.size());
        response.put("groups", groupList);

        return ResponseEntity.ok(response);
    }

    /**
     * 获取消费者组详情
     */
    @GetMapping("/consumer-groups/{groupId}")
    @Operation(summary = "获取消费者组详情", description = "获取指定消费者组的详细信息")
    public ResponseEntity<Map<String, Object>> getConsumerGroupDetails(@PathVariable String groupId) {
        log.info("获取消费者组详情 - GroupId: {}", groupId);

        ConsumerGroupDescription description = kafkaAdminService.describeConsumerGroup(groupId);

        if (description == null) {
            return ResponseEntity.notFound().build();
        }

        Map<String, Object> response = new HashMap<>();
        response.put("success", true);
        response.put("groupId", groupId);
        response.put("state", description.state().toString());
        response.put("members", description.members().size());
        response.put("coordinator", description.coordinator().host() + ":" + description.coordinator().port());

        // 添加成员详情
        List<Map<String, Object>> memberList = new ArrayList<>();
        description.members().forEach(member -> {
            Map<String, Object> memberInfo = new HashMap<>();
            memberInfo.put("consumerId", member.consumerId());
            memberInfo.put("clientId", member.clientId());
            memberInfo.put("host", member.host());
            memberList.add(memberInfo);
        });
        response.put("memberDetails", memberList);

        return ResponseEntity.ok(response);
    }

    /**
     * 获取消费者组偏移量
     */
    @GetMapping("/consumer-groups/{groupId}/offsets")
    @Operation(summary = "获取消费者组偏移量", description = "获取消费者组的偏移量信息")
    public ResponseEntity<Map<String, Object>> getConsumerGroupOffsets(@PathVariable String groupId) {
        log.info("获取消费者组偏移量 - GroupId: {}", groupId);

        Map<TopicPartition, OffsetAndMetadata> offsets = kafkaAdminService.getConsumerGroupOffsets(groupId);

        List<Map<String, Object>> offsetList = new ArrayList<>();
        offsets.forEach((topicPartition, offsetAndMetadata) -> {
            Map<String, Object> offsetInfo = new HashMap<>();
            offsetInfo.put("topic", topicPartition.topic());
            offsetInfo.put("partition", topicPartition.partition());
            offsetInfo.put("offset", offsetAndMetadata.offset());
            offsetList.add(offsetInfo);
        });

        Map<String, Object> response = new HashMap<>();
        response.put("success", true);
        response.put("groupId", groupId);
        response.put("offsets", offsetList);

        return ResponseEntity.ok(response);
    }

    /**
     * 删除消费者组
     */
    @DeleteMapping("/consumer-groups/{groupId}")
    @Operation(summary = "删除消费者组", description = "删除指定的消费者组")
    public ResponseEntity<Map<String, Object>> deleteConsumerGroup(@PathVariable String groupId) {
        log.info("删除消费者组 - GroupId: {}", groupId);

        boolean success = kafkaAdminService.deleteConsumerGroup(groupId);

        Map<String, Object> response = new HashMap<>();
        response.put("success", success);
        response.put("groupId", groupId);
        response.put("message", success ? "消费者组删除成功" : "消费者组删除失败");

        return success ? ResponseEntity.ok(response) : ResponseEntity.badRequest().body(response);
    }

    /**
     * 获取集群信息
     */
    @GetMapping("/cluster-info")
    @Operation(summary = "获取集群信息", description = "获取Kafka集群的基本信息")
    public ResponseEntity<Map<String, Object>> getClusterInfo() {
        log.info("获取集群信息");

        Collection<Node> nodes = kafkaAdminService.getClusterNodes();
        Node controller = kafkaAdminService.getController();

        List<Map<String, Object>> nodeList = new ArrayList<>();
        nodes.forEach(node -> {
            Map<String, Object> nodeInfo = new HashMap<>();
            nodeInfo.put("id", node.id());
            nodeInfo.put("host", node.host());
            nodeInfo.put("port", node.port());
            nodeInfo.put("rack", node.rack());
            nodeList.add(nodeInfo);
        });

        Map<String, Object> response = new HashMap<>();
        response.put("success", true);
        response.put("nodeCount", nodes.size());
        response.put("nodes", nodeList);

        if (controller != null) {
            Map<String, Object> controllerInfo = new HashMap<>();
            controllerInfo.put("id", controller.id());
            controllerInfo.put("host", controller.host());
            controllerInfo.put("port", controller.port());
            response.put("controller", controllerInfo);
        }

        return ResponseEntity.ok(response);
    }

    /**
     * 健康检查
     */
    @GetMapping("/health")
    @Operation(summary = "健康检查", description = "检查Kafka连接状态")
    public ResponseEntity<Map<String, Object>> health() {
        Map<String, Object> health = new HashMap<>();

        try {
            Collection<Node> nodes = kafkaAdminService.getClusterNodes();
            health.put("status", "UP");
            health.put("nodes", nodes.size());
            health.put("timestamp", System.currentTimeMillis());
        } catch (Exception e) {
            log.error("健康检查失败", e);
            health.put("status", "DOWN");
            health.put("error", e.getMessage());
        }

        return ResponseEntity.ok(health);
    }
}