package com.nexus.prism.command;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@EnableScheduling
@SpringBootApplication
public class PrismCommandServiceApplication {

	public static void main(String[] args) {
		SpringApplication.run(PrismCommandServiceApplication.class, args);
	}

}
