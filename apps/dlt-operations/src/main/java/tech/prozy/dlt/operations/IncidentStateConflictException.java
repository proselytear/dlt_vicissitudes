package tech.prozy.dlt.operations;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.ResponseStatus;

@ResponseStatus(HttpStatus.CONFLICT)
public class IncidentStateConflictException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public IncidentStateConflictException(String message) {
        super(message);
    }
}
