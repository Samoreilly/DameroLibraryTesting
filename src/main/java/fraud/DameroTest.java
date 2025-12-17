package fraud;

import net.damero.Kafka.Annotations.DameroKafkaListener;
import net.damero.Kafka.Config.DelayMethod;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
public class DameroTest {

    @DameroKafkaListener(
            topic = "orders",
            dlqTopic = "orders-dlq",
            maxAttempts = 3,
            delay = 1000,
            delayMethod = DelayMethod.EXPO,
            openTelemetry = true  // optional: enable distributed tracing
    )
    @KafkaListener(
            topics = "orders",
            groupId = "order-processor",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void dameroTest(String message, Acknowledgment acknowledgment) {
        System.out.println("Received message: " + message);
        // Simulate processing
        if (message.contains("fail")) {
            throw new RuntimeException("Simulated failure for testing DLQ");
        }
        System.out.println("Message processed successfully");
    }
}
