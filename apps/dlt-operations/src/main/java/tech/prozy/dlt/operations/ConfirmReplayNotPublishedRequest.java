package tech.prozy.dlt.operations;

import jakarta.validation.constraints.NotBlank;

public record ConfirmReplayNotPublishedRequest(@NotBlank String evidence) {
}
