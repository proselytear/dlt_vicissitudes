package tech.prozy.dlt.kafka.exception;

public class OrderAlreadyPaidException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public OrderAlreadyPaidException(String orderId) {
        super("Order is already paid: " + orderId);
    }
}
