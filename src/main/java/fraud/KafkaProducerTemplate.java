package fraud;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class KafkaProducerTemplate {

    @Autowired
    private KafkaTemplate<String, Boolean> booleanKafkaTemplate;

    @Autowired
    private KafkaTemplate<String, Integer> integerKafkaTemplate;

    @Autowired
    private KafkaTemplate<String, Double> doubleKafkaTemplate;

    @Autowired
    private KafkaTemplate<String, String> stringKafkaTemplate;

    @Autowired
    private KafkaTemplate<String, Order> orderKafkaTemplate;

    private static final int MESSAGE_COUNT = 15000;

    @GetMapping("/send-order")
    public String sendOrder(){
        for (int i = 0; i < MESSAGE_COUNT; i++) {
            Order order = new Order("order-" + i, "customer-" + i, "item-" + i);
            orderKafkaTemplate.send("orders", "key" + i, order);
        }
        return "Sent " + MESSAGE_COUNT + " orders to 'orders'";

    }

    @GetMapping("/send-bool")
    public String sendBool() {
        for (int i = 0; i < MESSAGE_COUNT; i++) {
            booleanKafkaTemplate.send("orders", "key-" + i, (i % 2 == 0));
        }
        return "Sent " + MESSAGE_COUNT + " booleans to 'orders'";
    }

    @GetMapping("/send-int")
    public String sendInt() {
        for (int i = 0; i < MESSAGE_COUNT; i++) {
            integerKafkaTemplate.send("integers", "key-" + i, i);
        }
        return "Sent " + MESSAGE_COUNT + " integers to 'integers'";
    }

    @GetMapping("/send-double")
    public String sendDouble() {
        for (int i = 0; i < MESSAGE_COUNT; i++) {
            doubleKafkaTemplate.send("doubles", "key-" + i, (double) i / 3.0);
        }
        return "Sent " + MESSAGE_COUNT + " doubles to 'doubles'";
    }

    @GetMapping("/send-string")
    public String sendString() {
        for (int i = 0; i < MESSAGE_COUNT; i++) {
            stringKafkaTemplate.send("strings", "key-" + i, "Payload value " + i);
        }
        return "Sent " + MESSAGE_COUNT + " strings to 'strings'";
    }
}
