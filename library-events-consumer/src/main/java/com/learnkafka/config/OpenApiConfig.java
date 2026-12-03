package com.learnkafka.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class OpenApiConfig {

    @Bean
    public OpenAPI libraryEventsConsumerOpenApi() {
        return new OpenAPI().info(new Info()
                .title("Library Events Consumer API")
                .description("library-events topic'ini dinleyip kitapları PostgreSQL'e kaydeden servis")
                .version("v1"));
    }
}
