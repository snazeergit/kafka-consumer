package com.javatechie.kafkademoconsumer;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

/**
 * EventConsumer is a service class that listens to messages from the Kafka topic "event-topic".
 * It contains three consumer methods, each belonging to the same consumer group "group_id".
 * Each method(Consumer) will consume messages from the topic(each partition) and print them to the console.
 * Topic and partition are configured in Producer application(kafka-demo-producer) and the number of partitions is set to 3 in KafkaTopicConfig.java.
 * The consumer group "group_id" ensures that each message is consumed by only one of the consumers in the group, allowing for load balancing and parallel processing of messages.
 * The @KafkaListener annotation is used to mark the methods as Kafka message listeners, specifying the topic and consumer group they belong to.
 * The messages consumed by each consumer are printed to the console with a message indicating which consumer consumed the event.
 */
@Service
public class EventConsumer {

    //Consumer-1 | Consumer Group: group_id | Topic: event-topic
    @KafkaListener(topics = "event-topic", groupId = "group_id")
    public void consume1(String event, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic, @Header(KafkaHeaders.RECEIVED_PARTITION) int partition, @Header(KafkaHeaders.OFFSET) long offset) {
        System.out.println("Consumer1 consumed event: " + event + ", topic = " + topic + ", partition=" + partition + ", offset=" + offset);
    }

    //Consumer-2 | Consumer Group: group_id | Topic: event-topic
    @KafkaListener(topics = "event-topic", groupId = "group_id")
    public void consume2(String event, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic, @Header(KafkaHeaders.RECEIVED_PARTITION) int partition, @Header(KafkaHeaders.OFFSET) long offset) {
        System.out.println("Consumer2 consumed event: " + event + ", topic = " + topic + ", partition=" + partition + ", offset=" + offset);
    }

    //Consumer-3 | Consumer Group: group_id | Topic: event-topic
    @KafkaListener(topics = "event-topic", groupId = "group_id")
    public void consume3(String event, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic, @Header(KafkaHeaders.RECEIVED_PARTITION) int partition, @Header(KafkaHeaders.OFFSET) long offset) {
        System.out.println("Consumer3 consumed event: " + event + ", topic = " + topic + ", partition=" + partition + ", offset=" + offset);
    }
}
