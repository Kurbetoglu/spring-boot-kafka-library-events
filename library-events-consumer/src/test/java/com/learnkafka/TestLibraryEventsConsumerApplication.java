package com.learnkafka;

import org.springframework.boot.SpringApplication;

public class TestLibraryEventsConsumerApplication {

	public static void main(String[] args) {
		SpringApplication.from(LibraryEventsConsumerApplication::main).with(TestcontainersConfiguration.class).run(args);
	}

}
