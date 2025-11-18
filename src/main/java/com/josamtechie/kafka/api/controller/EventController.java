package com.josamtechie.kafka.api.controller;

import com.josamtechie.kafka.api.dto.Customer;
import com.josamtechie.kafka.api.service.KafkaMessagePublisher;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/producer-app")
public class EventController
{

    private KafkaMessagePublisher publisher;

    public EventController(KafkaMessagePublisher publisher)
    {
        this.publisher = publisher;
    }

    @GetMapping("/publish/{message}")
    public ResponseEntity<?> publishMessage(@PathVariable String message)
    {
        try {
            // for sending 10000 message
            for (int i = 0; i <= 10000; i++) {
                publisher.sendMessageToTopic(message + ":" + i);
            }
            //Single message
            //publisher.sendMessageToTopic(message);
            return ResponseEntity.ok("message published successfully!!");
        } catch (Exception e) {
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).build();
        }
    }

    @PostMapping("/publish")
    public void sendEvents(@RequestBody Customer customer)
    {
        publisher.sendEventsToTopic(customer);
    }
}
