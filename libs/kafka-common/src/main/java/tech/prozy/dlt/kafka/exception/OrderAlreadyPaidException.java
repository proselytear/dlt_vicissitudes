package tech.prozy.dlt.kafka.exception;

public class OrderAlreadyPaidException extends RuntimeException {
    public OrderAlreadyPaidException(String orderId) {
        super("Order is already paid: " + orderId);
    }
}
