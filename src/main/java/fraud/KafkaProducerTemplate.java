package fraud;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class KafkaProducerTemplate {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public KafkaProducerTemplate(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @GetMapping("/send")
    public void sendMessage() {
        // Basic send using KafkaTemplate without callback

        kafkaTemplate.send("orders", "lol", "this is a test message");
    }

}
