package com.josamtechie.kafka.api.service;

import com.josamtechie.kafka.api.dto.Customer;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
public class KafkaMessagePublisher
{
    private KafkaTemplate<String, Object> template;

    public KafkaMessagePublisher(KafkaTemplate<String, Object> template)
    {
        this.template = template;
    }

    public void sendMessageToTopic(String message)
    {
        CompletableFuture<SendResult<String, Object>> future = template.send("josamtechie-demo-event1", message);
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                System.out.println("Send message =[" + message + "] with offset= [" + result.getRecordMetadata().offset()+"]");
            } else {
                System.out.println("Unable to send message =[" + message + "] due to " + ex.getMessage());
            }
        });
    }

    public void sendEventsToTopic(Customer customer)
    {
        try {
            CompletableFuture<SendResult<String, Object>> future = template.send("josamtechie-demo-event1", customer);
            future.whenComplete((result, ex) -> {
                if (ex == null) {
                    System.out.println("Send message =[" + customer.toString() + "] with offset= [" + result.getRecordMetadata().offset()+"]");
                } else {
                    System.out.println("Unable to send message =[" + customer.toString() + "] due to " + ex.getMessage());
                }
            });
        } catch (Exception e) {
            System.out.println("ERROR !! "+e.getMessage());
        }
    }
}
