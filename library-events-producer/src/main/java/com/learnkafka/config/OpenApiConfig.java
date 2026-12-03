package com.learnkafka.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class OpenApiConfig {

    @Bean
    public OpenAPI libraryEventsProducerOpenApi() {
        return new OpenAPI().info(new Info()
                .title("Library Events Producer API")
                .description("Kitap ekleme/güncelleme isteklerini alıp Kafka'daki library-events topic'ine yazan servis")
                .version("v1"));
    }
}
