package com.learnkafka.controller;

import com.learnkafka.domain.LibraryEvent;
import com.learnkafka.domain.LibraryEventType;
import com.learnkafka.util.TestEvents;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Gerçek bir (gömülü) Kafka broker'ı ile uçtan uca test: HTTP isteği -> KafkaTemplate -> topic.
 * Test consumer'ı read_committed okur; yani yalnızca commit edilmiş transaction'ların mesajlarını görür.
 */
@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
@EmbeddedKafka(topics = "library-events", partitions = 3,
        brokerProperties = {"transaction.state.log.replication.factor=1", "transaction.state.log.min.isr=1"})
@TestPropertySource(properties = "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}")
class LibraryEventsControllerIntegrationTest {

    private static final String URL = "/v1/libraryevents";

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @Autowired
    private JsonMapper jsonMapper;

    private Consumer<Integer, String> consumer;

    @BeforeEach
    void setUp() {
        var props = KafkaTestUtils.consumerProps(embeddedKafkaBroker, "test-" + UUID.randomUUID(), true);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        consumer = new DefaultKafkaConsumerFactory<>(props, new IntegerDeserializer(), new StringDeserializer())
                .createConsumer();
        embeddedKafkaBroker.consumeFromAnEmbeddedTopic(consumer, "library-events");
    }

    @AfterEach
    void tearDown() {
        consumer.close();
    }

    @Test
    void postLibraryEvent_eventTopiceYazilir() throws Exception {
        var event = TestEvents.newEvent(1001);

        mockMvc.perform(post(URL).contentType(MediaType.APPLICATION_JSON).content(jsonMapper.writeValueAsString(event)))
                .andExpect(status().isCreated());

        var records = awaitRecords(e -> e.book().bookId() == 1001, 1);
        var consumerRecord = records.getFirst();
        assertThat(consumerRecord.key()).isNull();
        assertThat(consumerRecord.headers().lastHeader("event-source")).isNotNull();
        assertThat(jsonMapper.readValue(consumerRecord.value(), LibraryEvent.class)).isEqualTo(event);
    }

    @Test
    void putLibraryEvent_eventIdKeyOlarakYazilir() throws Exception {
        var event = TestEvents.updateEvent(77, 1002);

        mockMvc.perform(put(URL).contentType(MediaType.APPLICATION_JSON).content(jsonMapper.writeValueAsString(event)))
                .andExpect(status().isOk());

        var consumerRecord = awaitRecords(e -> e.book().bookId() == 1002, 1).getFirst();
        assertThat(consumerRecord.key()).isEqualTo(77);
        assertThat(jsonMapper.readValue(consumerRecord.value(), LibraryEvent.class).libraryEventType())
                .isEqualTo(LibraryEventType.UPDATE);
    }

    @Test
    void postBatch_tumEventlerTekTransactionIleYazilir() throws Exception {
        var events = List.of(TestEvents.newEvent(2001), TestEvents.newEvent(2002), TestEvents.newEvent(2003));

        mockMvc.perform(post(URL + "/batch").contentType(MediaType.APPLICATION_JSON).content(jsonMapper.writeValueAsString(events)))
                .andExpect(status().isCreated());

        var records = awaitRecords(e -> e.book().bookId() >= 2001 && e.book().bookId() <= 2003, 3);
        assertThat(records).hasSize(3);
    }

    @Test
    void postLibraryEvent_idGonderilirse_400VeTopiceYazilmaz() throws Exception {
        var event = new LibraryEvent(5, LibraryEventType.NEW, TestEvents.newEvent(3001).book());

        mockMvc.perform(post(URL).contentType(MediaType.APPLICATION_JSON).content(jsonMapper.writeValueAsString(event)))
                .andExpect(status().isBadRequest());

        assertThat(pollMatching(e -> e.book().bookId() == 3001, Duration.ofSeconds(3))).isEmpty();
    }

    private List<ConsumerRecord<Integer, String>> awaitRecords(Predicate<LibraryEvent> filter, int expected) {
        var matching = pollMatching(filter, Duration.ofSeconds(15), expected);
        assertThat(matching).as("Topic'ten beklenen kayıtlar okunamadı").hasSize(expected);
        return matching;
    }

    private List<ConsumerRecord<Integer, String>> pollMatching(Predicate<LibraryEvent> filter, Duration timeout) {
        return pollMatching(filter, timeout, Integer.MAX_VALUE);
    }

    private List<ConsumerRecord<Integer, String>> pollMatching(Predicate<LibraryEvent> filter, Duration timeout, int expected) {
        var matching = new ArrayList<ConsumerRecord<Integer, String>>();
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline && matching.size() < expected) {
            for (var consumerRecord : consumer.poll(Duration.ofMillis(200))) {
                if (filter.test(jsonMapper.readValue(consumerRecord.value(), LibraryEvent.class))) {
                    matching.add(consumerRecord);
                }
            }
        }
        return matching;
    }
}
