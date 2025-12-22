package fraud;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.BooleanSerializer;
import org.apache.kafka.common.serialization.DoubleSerializer;
import org.apache.kafka.common.serialization.IntegerSerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.EnableAspectJAutoProxy;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.*;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.HashMap;
import java.util.Map;

@Configuration
@EnableKafka
@EnableAspectJAutoProxy
public class KafkaConfig {

    @Bean
    public NewTopic ordersTopic() {
        return TopicBuilder.name("orders").partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic integersTopic() {
        return TopicBuilder.name("integers").partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic doublesTopic() {
        return TopicBuilder.name("doubles").partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic stringsTopic() {
        return TopicBuilder.name("strings").partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic testDlqTopic() {
        return TopicBuilder.name("test-dlq").partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic intDlqTopic() {
        return TopicBuilder.name("int-dlq").partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic doubleDlqTopic() {
        return TopicBuilder.name("double-dlq").partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic stringDlqTopic() {
        return TopicBuilder.name("string-dlq").partitions(1).replicas(1).build();
    }

    // Base Producer Config
    private Map<String, Object> producerConfigs() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:9094");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        return props;
    }

    // Generic ProducerFactory
    private <T> ProducerFactory<String, T> producerFactory() {
        return new DefaultKafkaProducerFactory<>(producerConfigs());
    }

    // KafkaTemplates
    @Bean
    public KafkaTemplate<String, Boolean> booleanKafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }

    @Bean
    public KafkaTemplate<String, Integer> integerKafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }

    @Bean
    public KafkaTemplate<String, Double> doubleKafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }

    @Bean
    public KafkaTemplate<String, String> stringKafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }

    @Bean
    public KafkaTemplate<String, Order> orderKafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }
}
