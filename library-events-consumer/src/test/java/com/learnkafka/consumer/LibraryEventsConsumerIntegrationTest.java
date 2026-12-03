package com.learnkafka.consumer;

import com.learnkafka.dto.LibraryEventType;
import com.learnkafka.entity.Book;
import com.learnkafka.entity.LibraryEvent;
import com.learnkafka.repository.BookRepository;
import com.learnkafka.repository.LibraryEventFailureRepository;
import com.learnkafka.repository.LibraryEventRepository;
import com.learnkafka.service.LibraryEventService;
import com.learnkafka.support.IntegrationTest;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.IntegerSerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.util.ArrayList;
import java.util.UUID;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Kafka'ya gerçek mesaj gönderip consumer'ın davranışını uçtan uca doğrular:
 * kayıt, güncelleme, retry edilmeyen hatalar, retry edilen hatalar ve bozuk JSON.
 */
@IntegrationTest
class LibraryEventsConsumerIntegrationTest {

    private static final String TOPIC = "library-events";
    private static final String DLT = "library-events.DLT";

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @Autowired
    private KafkaListenerEndpointRegistry registry;

    @Autowired
    private LibraryEventRepository libraryEventRepository;

    @Autowired
    private BookRepository bookRepository;

    @Autowired
    private LibraryEventFailureRepository failureRepository;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @MockitoSpyBean
    private LibraryEventService libraryEventServiceSpy;

    private KafkaTemplate<Integer, String> stringTemplate;
    private Consumer<Integer, String> dltConsumer;

    @BeforeEach
    void setUp() {
        var producerFactory = new DefaultKafkaProducerFactory<>(KafkaTestUtils.producerProps(embeddedKafkaBroker),
                new IntegerSerializer(), new StringSerializer());
        stringTemplate = new KafkaTemplate<>(producerFactory);

        // Listener container'ın partition'ları almasını bekle; aksi halde gönderilen mesaj kaçabilir
        var container = registry.getListenerContainer(LibraryEventsConsumer.LISTENER_ID);
        ContainerTestUtils.waitForAssignment(container, embeddedKafkaBroker.getPartitionsPerTopic());

        var consumerProps = KafkaTestUtils.consumerProps(embeddedKafkaBroker, "dlt-" + UUID.randomUUID(), true);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        dltConsumer = new DefaultKafkaConsumerFactory<>(consumerProps, new IntegerDeserializer(), new StringDeserializer())
                .createConsumer();
        embeddedKafkaBroker.consumeFromAnEmbeddedTopic(dltConsumer, DLT);
    }

    @AfterEach
    void tearDown() {
        dltConsumer.close();
        stringTemplate.destroy();
        failureRepository.deleteAll();
        bookRepository.deleteAll();
        libraryEventRepository.deleteAll();
    }

    @Test
    void newEvent_kitapVeEventVeritabaninaKaydedilir() {
        send(null, """
                {"libraryEventId":null,"libraryEventType":"NEW",
                 "book":{"bookId":456,"bookName":"Kafka Using Spring Boot","bookAuthor":"Dilip"}}""");

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            var book = bookRepository.findById(456);
            assertThat(book).isPresent();
            assertThat(book.get().getBookName()).isEqualTo("Kafka Using Spring Boot");
            assertThat(libraryEventRepository.findAll()).singleElement()
                    .satisfies(event -> assertThat(event.getLibraryEventType()).isEqualTo(LibraryEventType.NEW));
        });
        verify(libraryEventServiceSpy, times(1)).processLibraryEvent(any());
    }

    @Test
    void updateEvent_mevcutKitapGuncellenir() {
        int libraryEventId = saveExistingEvent(789);

        send(libraryEventId, """
                {"libraryEventId":%d,"libraryEventType":"UPDATE",
                 "book":{"bookId":789,"bookName":"Kafka Using Spring Boot 2.x","bookAuthor":"Dilip"}}"""
                .formatted(libraryEventId));

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(bookRepository.findById(789)).get()
                    .extracting(Book::getBookName).isEqualTo("Kafka Using Spring Boot 2.x");
            assertThat(libraryEventRepository.findById(libraryEventId)).get()
                    .extracting(LibraryEvent::getLibraryEventType).isEqualTo(LibraryEventType.UPDATE);
        });
    }

    @Test
    void updateEventIdOlmadan_retryEdilmezDltVeTabloyaYazilir() {
        send(null, """
                {"libraryEventId":null,"libraryEventType":"UPDATE",
                 "book":{"bookId":111,"bookName":"Kitap","bookAuthor":"Yazar"}}""");

        var dltRecord = awaitDltRecord(consumerRecord -> consumerRecord.value().contains("\"bookId\":111"));
        assertThat(new String(dltRecord.headers().lastHeader("kafka_dlt-exception-message").value()))
                .contains("libraryEventId zorunludur");

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(failureRepository.findAll()).singleElement().satisfies(failure -> {
                    assertThat(failure.getExceptionClass()).isEqualTo(IllegalArgumentException.class.getName());
                    assertThat(failure.getPayload()).contains("\"bookId\":111");
                }));
        // IllegalArgumentException retry edilemez: listener yalnızca bir kez çağrılır
        verify(libraryEventServiceSpy, times(1)).processLibraryEvent(any());
    }

    @Test
    void geciciHata_ikiKezTekrarDenenirSonraKurtarilir() {
        send(LibraryEventService.SIMULATED_TRANSIENT_ERROR_ID, """
                {"libraryEventId":999,"libraryEventType":"UPDATE",
                 "book":{"bookId":222,"bookName":"Kitap","bookAuthor":"Yazar"}}""");

        // 1 ilk deneme + 2 retry
        verify(libraryEventServiceSpy, timeout(10_000).times(3)).processLibraryEvent(any());
        assertThat(awaitDltRecord(consumerRecord -> consumerRecord.value().contains("\"bookId\":222")).key()).isEqualTo(999);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(failureRepository.findAll()).singleElement()
                        .satisfies(failure -> assertThat(failure.getRecordKey()).isEqualTo("999")));
    }

    @Test
    void bozukJson_listeneraUlasmadanDltyeAynenYazilir() {
        send(null, "{bu gecerli bir json degil");

        awaitDltRecord(consumerRecord -> consumerRecord.value().equals("{bu gecerli bir json degil"));
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(failureRepository.findAll()).singleElement()
                        .satisfies(failure -> assertThat(failure.getPayload()).isEqualTo("{bu gecerli bir json degil")));
        verify(libraryEventServiceSpy, never()).processLibraryEvent(any());
    }

    private void send(Integer key, String json) {
        stringTemplate.send(TOPIC, key, json).join();
    }

    private int saveExistingEvent(int bookId) {
        return transactionTemplate.execute(status -> {
            var event = new LibraryEvent(LibraryEventType.NEW);
            event.attachBook(new Book(bookId, "Kafka Using Spring Boot", "Dilip"));
            return libraryEventRepository.save(event).getLibraryEventId();
        });
    }

    /** DLT'de önceki testlerin kayıtları da olabileceği için kayıt içeriğine göre arar. */
    private ConsumerRecord<Integer, String> awaitDltRecord(Predicate<ConsumerRecord<Integer, String>> filter) {
        var matching = new ArrayList<ConsumerRecord<Integer, String>>();
        await().atMost(Duration.ofSeconds(15)).until(() -> {
            dltConsumer.poll(Duration.ofMillis(200)).forEach(consumerRecord -> {
                if (filter.test(consumerRecord)) {
                    matching.add(consumerRecord);
                }
            });
            return !matching.isEmpty();
        });
        assertThat(matching).hasSize(1);
        return matching.getFirst();
    }
}
