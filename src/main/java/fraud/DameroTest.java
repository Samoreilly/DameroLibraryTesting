package fraud;

import lombok.extern.slf4j.Slf4j;
import net.damero.Kafka.Annotations.DameroKafkaListener;
import net.damero.Kafka.Config.DelayMethod;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
public class DameroTest {

        private static final Logger log = LoggerFactory.getLogger(DameroTest.class);

        @DameroKafkaListener(topic = "orders", dlqTopic = "test-dlq", maxAttempts = 3, delay = 1000, delayMethod = DelayMethod.EXPO, openTelemetry = true, batchCapacity = 2000, batchWindowLength = 1000, fixedWindow = true

        )
        @KafkaListener(topics = "orders", groupId = "order-processor", containerFactory = "kafkaListenerContainerFactory")
        public void dameroTest(ConsumerRecord<String, Order> record, Acknowledgment ack) {
                try {

                        log.info("DameroTest - Received Order: {}", record.value());
                        ack.acknowledge();
                } catch (Exception e) {
                        log.error("DameroTest - Error processing boolean: {}", e.getMessage(), e);
                        throw e;
                }
        }

        @DameroKafkaListener(topic = "integers", dlqTopic = "int-dlq", maxAttempts = 3, delay = 500, delayMethod = DelayMethod.LINEAR, openTelemetry = true, batchCapacity = 50, batchWindowLength = 100)
        @KafkaListener(topics = "integers", groupId = "int-processor", containerFactory = "kafkaListenerContainerFactory")
        public void handleInteger(ConsumerRecord<String, Integer> record, Acknowledgment ack) {
                try {
                        Integer value = record.value();
                        log.info("DameroTest - Received Integer: {}", value);
                        ack.acknowledge();
                } catch (Exception e) {
                        log.error("DameroTest - Error processing integer: {}", e.getMessage(), e);
                        throw e;
                }
        }

        @DameroKafkaListener(topic = "doubles", dlqTopic = "double-dlq", maxAttempts = 3, delay = 2000, delayMethod = DelayMethod.FIBONACCI, openTelemetry = true, batchCapacity = 50, batchWindowLength = 100)
        @KafkaListener(topics = "doubles", groupId = "double-processor", containerFactory = "kafkaListenerContainerFactory")
        public void handleDouble(ConsumerRecord<String, Double> record, Acknowledgment ack) {
                try {
                        Double value = record.value();
                        log.info("DameroTest - Received Double: {}", value);
                        ack.acknowledge();
                } catch (Exception e) {
                        log.error("DameroTest - Error processing double: {}", e.getMessage(), e);
                        throw e;
                }
        }

        @DameroKafkaListener(topic = "strings", dlqTopic = "string-dlq", maxAttempts = 2, delay = 100, delayMethod = DelayMethod.LINEAR, openTelemetry = true, batchCapacity = 50, batchWindowLength = 100)
        @KafkaListener(topics = "strings", groupId = "string-processor", containerFactory = "kafkaListenerContainerFactory")
        public void handleString(ConsumerRecord<String, String> record, Acknowledgment ack) {
                try {
                        String value = record.value();
                        log.info("DameroTest - Received String: {}", value);
                        ack.acknowledge();
                } catch (Exception e) {
                        log.error("DameroTest - Error processing string: {}", e.getMessage(), e);
                        throw e;
                }
        }
}
