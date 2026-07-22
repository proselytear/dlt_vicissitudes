package tech.prozy.dlt.contracts;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * Stable identity of the complete business payload used by the inbox and DLT workflows.
 */
public final class OrderConfirmedEventFingerprint {
    private OrderConfirmedEventFingerprint() {
    }

    public static String of(OrderConfirmedEvent event) {
        String canonical = String.join("\u001f",
                String.valueOf(event.eventId()),
                String.valueOf(event.orderId()),
                String.valueOf(event.customerId()),
                event.amount() == null ? "null" : event.amount().stripTrailingZeros().toPlainString(),
                String.valueOf(event.currency()),
                String.valueOf(event.eventType()),
                String.valueOf(event.occurredAt()),
                Integer.toString(event.schemaVersion()));
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(canonical.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable", impossible);
        }
    }
}
