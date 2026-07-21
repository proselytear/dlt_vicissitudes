package tech.prozy.dlt.operations;

import jakarta.validation.constraints.NotBlank;
import org.hibernate.validator.constraints.time.DurationMax;
import org.hibernate.validator.constraints.time.DurationMin;

import java.time.Duration;

public record AssignIncidentRequest(
        @NotBlank String ownerTeam,
        @DurationMin(seconds = 1) @DurationMax(days = 30) Duration sla
) {
}
