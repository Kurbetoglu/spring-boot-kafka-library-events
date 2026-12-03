package com.learnkafka.config;

import com.learnkafka.consumer.LibraryEventRecoverer;
import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

/**
 * Consumer hata yönetimi.
 *
 * <p>Spring Boot, context'teki tek CommonErrorHandler bean'ini otomatik oluşturulan
 * kafkaListenerContainerFactory'ye bağlar; ayrıca factory tanımlamaya gerek yoktur.
 *
 * <p>Akış: listener exception fırlatır -> DefaultErrorHandler aynı kaydı exponential backoff ile
 * yeniden dener (retry) -> denemeler biterse veya hata "retry edilemez" ise kayıt
 * {@link LibraryEventRecoverer}'a verilir (recovery) ve offset commit edilerek sıradaki kayda geçilir.
 */
@Configuration
@EnableConfigurationProperties(LibraryEventsConsumerProperties.class)
public class LibraryEventsConsumerConfig {

    private static final Logger log = LoggerFactory.getLogger(LibraryEventsConsumerConfig.class);

    @Bean
    public NewTopic libraryEventsTopic(LibraryEventsConsumerProperties properties) {
        return TopicBuilder.name(properties.topic())
                .partitions(properties.partitions())
                .replicas(properties.replicas())
                .build();
    }

    /** DLT, ana topic ile aynı sayıda partition'a sahip olmalı; kayıt aynı partition numarasına yazılır. */
    @Bean
    public NewTopic libraryEventsDeadLetterTopic(LibraryEventsConsumerProperties properties) {
        return TopicBuilder.name(properties.dltTopic())
                .partitions(properties.partitions())
                .replicas(properties.replicas())
                .build();
    }

    @Bean
    public DefaultErrorHandler defaultErrorHandler(LibraryEventRecoverer recoverer,
                                                   LibraryEventsConsumerProperties properties) {
        var retry = properties.retry();
        var backOff = new ExponentialBackOffWithMaxRetries(retry.maxRetries());
        backOff.setInitialInterval(retry.initialInterval().toMillis());
        backOff.setMultiplier(retry.multiplier());
        backOff.setMaxInterval(retry.maxInterval().toMillis());

        var errorHandler = new DefaultErrorHandler(recoverer, backOff);
        // Bu hatalar tekrar denense de düzelmez (bozuk veri, kural ihlali); doğrudan recovery'ye gider.
        // DeserializationException, ClassCastException gibi tipler zaten varsayılan olarak retry edilmez.
        errorHandler.addNotRetryableExceptions(IllegalArgumentException.class, DataIntegrityViolationException.class);
        errorHandler.setRetryListeners((consumerRecord, ex, deliveryAttempt) ->
                log.warn("Kayıt işlenemedi, deneme={}, topic={}, partition={}, offset={}, hata={}",
                        deliveryAttempt, consumerRecord.topic(), consumerRecord.partition(), consumerRecord.offset(),
                        NestedExceptionUtils.getMostSpecificCause(ex).getMessage()));
        return errorHandler;
    }
}
