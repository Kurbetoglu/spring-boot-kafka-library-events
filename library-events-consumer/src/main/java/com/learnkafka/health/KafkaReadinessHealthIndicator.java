package com.learnkafka.health;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeClusterOptions;
import org.springframework.boot.health.contributor.AbstractHealthIndicator;
import org.springframework.boot.health.contributor.Health;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

/**
 * Kafka kümesine erişilebiliyor mu diye bakar. Actuator'da "kafkaReadiness" adıyla görünür ve
 * readiness grubuna eklenmiştir: Kafka'ya ulaşılamazsa pod trafik almaz ama yeniden başlatılmaz.
 */
@Component
public class KafkaReadinessHealthIndicator extends AbstractHealthIndicator {

    private static final int TIMEOUT_MS = 3000;

    private final KafkaAdmin kafkaAdmin;

    public KafkaReadinessHealthIndicator(KafkaAdmin kafkaAdmin) {
        super("Kafka kümesine ulaşılamadı");
        this.kafkaAdmin = kafkaAdmin;
    }

    @Override
    protected void doHealthCheck(Health.Builder builder) throws Exception {
        try (AdminClient adminClient = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
            var cluster = adminClient.describeCluster(new DescribeClusterOptions().timeoutMs(TIMEOUT_MS));
            builder.up()
                    .withDetail("clusterId", cluster.clusterId().get(TIMEOUT_MS, TimeUnit.MILLISECONDS))
                    .withDetail("nodeCount", cluster.nodes().get(TIMEOUT_MS, TimeUnit.MILLISECONDS).size());
        }
    }
}
