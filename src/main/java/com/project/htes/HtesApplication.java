package com.project.htes;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class HtesApplication {

	public static void main(String[] args) {
		SpringApplication.run(HtesApplication.class, args);
	}

}
