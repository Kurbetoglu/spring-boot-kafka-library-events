package com.learnkafka.consumer;

import com.learnkafka.dto.BookDto;
import com.learnkafka.dto.LibraryEventDto;
import com.learnkafka.dto.LibraryEventType;
import com.learnkafka.service.LibraryEventService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.kafka.support.Acknowledgment;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

class LibraryEventsManualAckConsumerTest {

    private final LibraryEventService libraryEventService = mock(LibraryEventService.class);
    private final Acknowledgment acknowledgment = mock(Acknowledgment.class);
    private final LibraryEventsManualAckConsumer consumer = new LibraryEventsManualAckConsumer(libraryEventService);

    private final ConsumerRecord<Integer, LibraryEventDto> consumerRecord = new ConsumerRecord<>("library-events", 0, 5L, null,
            new LibraryEventDto(null, LibraryEventType.NEW, new BookDto(1, "Kafka Using Spring Boot", "Dilip")));

    @Test
    void onMessage_basariliIsleme_kayitIslendiktenSonraOffsetCommitEdilir() {
        consumer.onMessage(consumerRecord, acknowledgment);

        var order = inOrder(libraryEventService, acknowledgment);
        order.verify(libraryEventService).processLibraryEvent(consumerRecord);
        order.verify(acknowledgment).acknowledge();
    }

    @Test
    void onMessage_islemeHatasi_offsetCommitEdilmez() {
        doThrow(new RecoverableDataAccessException("Veritabanına ulaşılamadı"))
                .when(libraryEventService).processLibraryEvent(consumerRecord);

        assertThatThrownBy(() -> consumer.onMessage(consumerRecord, acknowledgment))
                .isInstanceOf(RecoverableDataAccessException.class);
        verify(acknowledgment, never()).acknowledge();
    }
}
