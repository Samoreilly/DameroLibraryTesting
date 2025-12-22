package fraud;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.Getter;
import lombok.Setter;

@Data
@Getter
@Setter
@JsonIgnoreProperties(ignoreUnknown = true)
public class Order {

    public String orderId;
    public String customerId;
    public String item;

    public Order() { }

    public Order(String orderId, String customerId, String item) {
        this.orderId = orderId;
        this.customerId = customerId;
        this.item = item;
    }


}

