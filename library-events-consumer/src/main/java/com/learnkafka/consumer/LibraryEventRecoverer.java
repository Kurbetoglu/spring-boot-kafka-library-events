package com.learnkafka.consumer;

import com.learnkafka.config.LibraryEventsConsumerProperties;
import com.learnkafka.service.FailureRecordService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Retry'ları tükenen kayıtlar için recovery stratejisi. app.kafka.recovery-mode ile seçilir:
 * DLT, DB, BOTH (hibrit) veya LOG.
 */
@Component
public class LibraryEventRecoverer implements ConsumerRecordRecoverer {

    private static final Logger log = LoggerFactory.getLogger(LibraryEventRecoverer.class);

    private final LibraryEventsConsumerProperties properties;
    private final DeadLetterPublishingRecoverer deadLetterPublishingRecoverer;
    private final FailureRecordService failureRecordService;

    @Autowired
    public LibraryEventRecoverer(LibraryEventsConsumerProperties properties,
                                 KafkaTemplate<Object, Object> kafkaTemplate,
                                 FailureRecordService failureRecordService) {
        this(properties, createDeadLetterPublishingRecoverer(kafkaTemplate, properties.dltTopic()), failureRecordService);
    }

    /** Birim testlerinde DLT tarafının mock'lanabilmesi için. */
    LibraryEventRecoverer(LibraryEventsConsumerProperties properties,
                          DeadLetterPublishingRecoverer deadLetterPublishingRecoverer,
                          FailureRecordService failureRecordService) {
        this.properties = properties;
        this.deadLetterPublishingRecoverer = deadLetterPublishingRecoverer;
        this.failureRecordService = failureRecordService;
    }

    @Override
    public void accept(ConsumerRecord<?, ?> consumerRecord, Exception exception) {
        log.error("Kayıt kurtarılıyor, mod={}, topic={}, partition={}, offset={}",
                properties.recoveryMode(), consumerRecord.topic(), consumerRecord.partition(), consumerRecord.offset());
        switch (properties.recoveryMode()) {
            case DLT -> deadLetterPublishingRecoverer.accept(consumerRecord, exception);
            case DB -> failureRecordService.save(consumerRecord, exception);
            case BOTH -> {
                publishToDeadLetterTopic(consumerRecord, exception);
                failureRecordService.save(consumerRecord, exception);
            }
            case LOG -> log.error("Kayıt atlandı, offset={}", consumerRecord.offset(), exception);
        }
    }

    /** Hibrit modda DLT'ye yazılamasa bile kayıt tabloya yazılsın diye hata yutulur. */
    private void publishToDeadLetterTopic(ConsumerRecord<?, ?> consumerRecord, Exception exception) {
        try {
            deadLetterPublishingRecoverer.accept(consumerRecord, exception);
        } catch (RuntimeException e) {
            log.error("Kayıt DLT'ye yazılamadı, yalnızca tabloya kaydedilecek. offset={}", consumerRecord.offset(), e);
        }
    }

    /**
     * Normal hatalarda kaydın değeri LibraryEventDto'dur ve JSON olarak yazılır. Deserialization hatasında
     * ise değer okunamamıştır; DeadLetterPublishingRecoverer ham byte[] değeri yayınlar, bu yüzden
     * byte[] için ayrı bir serializer'lı template kullanılır.
     */
    private static DeadLetterPublishingRecoverer createDeadLetterPublishingRecoverer(
            KafkaTemplate<Object, Object> jsonTemplate, String dltTopic) {
        var bytesTemplate = new KafkaTemplate<>(jsonTemplate.getProducerFactory(),
                Map.<String, Object>of(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class));
        Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>();
        templates.put(byte[].class, bytesTemplate);
        templates.put(Object.class, jsonTemplate);
        return new DeadLetterPublishingRecoverer(templates,
                (consumerRecord, ex) -> new TopicPartition(dltTopic, consumerRecord.partition()));
    }
}
