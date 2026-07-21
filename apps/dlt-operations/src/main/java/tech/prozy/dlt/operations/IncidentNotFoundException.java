package tech.prozy.dlt.operations;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.ResponseStatus;

import java.util.UUID;

@ResponseStatus(HttpStatus.NOT_FOUND)
public class IncidentNotFoundException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public IncidentNotFoundException(UUID incidentId) {
        super("DLT incident not found: " + incidentId);
    }
}
