package com.suhash.kafka;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;
@SpringBootApplication @EnableScheduling
public class KafkaOutboxApplication { public static void main(String[] args){SpringApplication.run(KafkaOutboxApplication.class,args);} }
