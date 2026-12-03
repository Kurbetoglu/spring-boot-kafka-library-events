package com.learnkafka.support;

import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Entegrasyon testlerinin ortak ayarları: gömülü Kafka + Testcontainers PostgreSQL.
 * Aynı ayarları kullanan test sınıfları aynı Spring context'ini paylaşır.
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
@Import(PostgresContainerConfig.class)
@EmbeddedKafka(topics = {"library-events", "library-events.DLT"}, partitions = 3)
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "app.kafka.recovery-mode=both",
        "app.kafka.retry.initial-interval=200ms",
        "app.kafka.retry.max-interval=400ms"
})
public @interface IntegrationTest {
}
