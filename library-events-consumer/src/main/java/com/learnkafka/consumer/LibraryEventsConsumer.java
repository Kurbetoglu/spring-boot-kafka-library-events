package com.learnkafka.consumer;

import com.learnkafka.dto.LibraryEventDto;
import com.learnkafka.service.LibraryEventService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Varsayılan listener. Offset'ler Spring Kafka tarafından otomatik commit edilir
 * (AckMode.BATCH: poll() ile gelen kayıtların hepsi işlendikten sonra).
 */
@Component
@ConditionalOnExpression("'${app.kafka.ack-mode:batch}' != 'manual'")
public class LibraryEventsConsumer {

    public static final String LISTENER_ID = "library-events-listener";
    private static final Logger log = LoggerFactory.getLogger(LibraryEventsConsumer.class);

    private final LibraryEventService libraryEventService;

    public LibraryEventsConsumer(LibraryEventService libraryEventService) {
        this.libraryEventService = libraryEventService;
    }

    // idIsGroup=false: listener id'si group.id olarak kullanılmasın, spring.kafka.consumer.group-id geçerli olsun
    @KafkaListener(id = LISTENER_ID, idIsGroup = false, topics = "${app.kafka.topic}")
    public void onMessage(ConsumerRecord<Integer, LibraryEventDto> consumerRecord) {
        log.info("Kayıt alındı. partition={}, offset={}, key={}, value={}",
                consumerRecord.partition(), consumerRecord.offset(), consumerRecord.key(), consumerRecord.value());
        libraryEventService.processLibraryEvent(consumerRecord);
    }
}
