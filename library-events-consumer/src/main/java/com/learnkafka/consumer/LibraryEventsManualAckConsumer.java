package com.learnkafka.consumer;

import com.learnkafka.dto.LibraryEventDto;
import com.learnkafka.service.LibraryEventService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Offset'i elle commit eden listener. app.kafka.ack-mode=manual ile devreye girer
 * (spring.kafka.listener.ack-mode da MANUAL olur). acknowledge() çağrılmazsa offset ilerlemez ve
 * uygulama yeniden başladığında aynı kayıtlar tekrar okunur.
 */
@Component
@ConditionalOnProperty(name = "app.kafka.ack-mode", havingValue = "manual")
public class LibraryEventsManualAckConsumer {

    private static final Logger log = LoggerFactory.getLogger(LibraryEventsManualAckConsumer.class);

    private final LibraryEventService libraryEventService;

    public LibraryEventsManualAckConsumer(LibraryEventService libraryEventService) {
        this.libraryEventService = libraryEventService;
    }

    @KafkaListener(id = LibraryEventsConsumer.LISTENER_ID, idIsGroup = false, topics = "${app.kafka.topic}")
    public void onMessage(ConsumerRecord<Integer, LibraryEventDto> record, Acknowledgment acknowledgment) {
        log.info("Kayıt alındı (manual ack). partition={}, offset={}, key={}",
                record.partition(), record.offset(), record.key());
        libraryEventService.processLibraryEvent(record);
        acknowledgment.acknowledge();
    }
}
