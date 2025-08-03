package com.yuyuan.thumb.config;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.AutoConfigureAfter;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.util.backoff.ExponentialBackOff;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka 消费者配置（替换原 Pulsar 配置）
 */
@Configuration
@EnableKafka
@AutoConfigureAfter(KafkaAutoConfiguration.class)
public class ThumbConsumerConfig {

    // 基础消费者配置
    private Map<String, Object> consumerConfigs() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "thumb-group");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.springframework.kafka.support.serializer.JsonDeserializer");

        // 实际使用的反序列化器
        props.put(ErrorHandlingDeserializer.KEY_DESERIALIZER_CLASS, StringDeserializer.class);
        props.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JsonDeserializer.class);

        // 允许反序列化的类
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.yuyuan.thumb.listener.thumb.msg");

        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1000); // 启用批量消费，对应 Pulsar 的 maxNumMessages
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        return props;
    }



    // 消费者工厂
    @Bean
    public ConsumerFactory<String, Object> consumerFactory() {
        return new DefaultKafkaConsumerFactory<>(consumerConfigs());
    }



    // 批量监听器工厂（核心配置）
    @Bean({"kafkaListenerContainerFactory", "batchListenerFactory"})
    public ConcurrentKafkaListenerContainerFactory<String, Object> batchListenerFactory(KafkaTemplate<String, Object> kafkaTemplate) {
        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        factory.setBatchListener(true); // 启用批量模式
        factory.getContainerProperties().setPollTimeout(10000); // 对应 Pulsar 的 timeout(10000超时时间)
        factory.setConcurrency(3); // 并发消费者数
        // 配置死信和重试（对应 Pulsar 的 DeadLetterPolicy 和 RedeliveryBackoff）
        factory.setCommonErrorHandler(errorHandler(kafkaTemplate));
        return factory;
    }

    // 错误处理（重试 + 死信）
    @Bean
    public DefaultErrorHandler errorHandler(KafkaTemplate<String, Object> kafkaTemplate) {
        // 使用 ExponentialBackOff 设置最大重试次数
        ExponentialBackOff backOff = new ExponentialBackOff(1000L, 2.0);
        backOff.setMaxInterval(60000L); // 最大延迟 60 秒
        backOff.setMaxAttempts(3);
        // 或者使用 FixedBackOff 固定重试次数
        // FixedBackOff backOff = new FixedBackOff(1000L, 3L); // 重试 3 次

        // 死信处理（对应 Pulsar 的 deadLetterTopic）
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate,
                (record, ex) -> new TopicPartition("thumb-dlq-topic", record.partition())); // 显式指定 DLQ 主题

        return new DefaultErrorHandler(recoverer, backOff);
    }

}