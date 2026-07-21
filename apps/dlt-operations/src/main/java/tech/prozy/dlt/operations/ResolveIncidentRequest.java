package tech.prozy.dlt.operations;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

public record ResolveIncidentRequest(
        @NotNull IncidentResolutionType type,
        @NotBlank String resolution,
        @NotBlank String evidence
) {
}
