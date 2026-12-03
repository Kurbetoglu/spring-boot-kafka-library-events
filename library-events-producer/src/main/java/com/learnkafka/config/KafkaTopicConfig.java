package com.learnkafka.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Spring Boot'un otomatik oluşturduğu KafkaAdmin, context'teki NewTopic bean'lerini
 * uygulama açılırken broker'da (yoksa) oluşturur.
 */
@Configuration
@EnableConfigurationProperties(LibraryEventsProperties.class)
public class KafkaTopicConfig {

    @Bean
    public NewTopic libraryEventsTopic(LibraryEventsProperties properties) {
        return TopicBuilder.name(properties.topic())
                .partitions(properties.partitions())
                .replicas(properties.replicas())
                .build();
    }
}
