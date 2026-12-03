package com.learnkafka.consumer;

import com.learnkafka.config.LibraryEventsConsumerProperties;
import com.learnkafka.service.FailureRecordService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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

    public LibraryEventRecoverer(LibraryEventsConsumerProperties properties,
                                 KafkaTemplate<Object, Object> kafkaTemplate,
                                 FailureRecordService failureRecordService) {
        this.properties = properties;
        this.failureRecordService = failureRecordService;
        this.deadLetterPublishingRecoverer = createDeadLetterPublishingRecoverer(kafkaTemplate, properties.dltTopic());
    }

    @Override
    public void accept(ConsumerRecord<?, ?> record, Exception exception) {
        log.error("Kayıt kurtarılıyor, mod={}, topic={}, partition={}, offset={}",
                properties.recoveryMode(), record.topic(), record.partition(), record.offset());
        switch (properties.recoveryMode()) {
            case DLT -> deadLetterPublishingRecoverer.accept(record, exception);
            case DB -> failureRecordService.save(record, exception);
            case BOTH -> {
                publishToDeadLetterTopic(record, exception);
                failureRecordService.save(record, exception);
            }
            case LOG -> log.error("Kayıt atlandı, offset={}", record.offset(), exception);
        }
    }

    /** Hibrit modda DLT'ye yazılamasa bile kayıt tabloya yazılsın diye hata yutulur. */
    private void publishToDeadLetterTopic(ConsumerRecord<?, ?> record, Exception exception) {
        try {
            deadLetterPublishingRecoverer.accept(record, exception);
        } catch (RuntimeException e) {
            log.error("Kayıt DLT'ye yazılamadı, yalnızca tabloya kaydedilecek. offset={}", record.offset(), e);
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
                (record, ex) -> new TopicPartition(dltTopic, record.partition()));
    }
}
