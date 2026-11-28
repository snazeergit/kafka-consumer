package com.javatechie.kafkademoconsumer;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class EventConsumer {

    @KafkaListener(topics = "event-topic", groupId = "group_id")
    public void consume(String event){
        System.out.println("Consumed event: " + event);
    }
}
