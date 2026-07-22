package tech.prozy.dlt.operations;

import jakarta.validation.Validation;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.validation.beanvalidation.SpringValidatorAdapter;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import tech.prozy.dlt.kafka.ErrorCategory;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class DltOperationsControllerMvcTest {
    private final DltIncidentRepository repository = mock(DltIncidentRepository.class);
    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        ReplayEligibility replayEligibility = mock(ReplayEligibility.class);
        when(replayEligibility.check(any(DltIncident.class), eq(true)))
                .thenReturn(new ReplayEligibility.EligibilityResult(false, List.of("not ready"), null));
        var controller = new DltOperationsController(
                repository,
                mock(ReplayService.class),
                new DltProperties(Duration.ofMinutes(5), 3, 20, true, 13),
                mock(ReconciliationService.class),
                replayEligibility,
                JsonMapper.builder().findAndAddModules().build(),
                "http://localhost:3000");
        var validatorFactory = Validation.buildDefaultValidatorFactory();
        mvc = MockMvcBuilders.standaloneSetup(controller)
                .setValidator(new SpringValidatorAdapter(validatorFactory.getValidator()))
                .build();
    }

    @Test
    void operatorStateConflictIsHttp409RatherThanAnInternalError() throws Exception {
        UUID incidentId = UUID.randomUUID();
        doThrow(new IncidentStateConflictException("incident must have an owner"))
                .when(repository).resolve(eq(incidentId),
                        eq(IncidentResolutionType.DISCARDED_WITH_REASON), anyString(), anyString());

        mvc.perform(post("/api/dlt/incidents/{incidentId}/resolve", incidentId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"type":"DISCARDED_WITH_REASON",
                                 "resolution":"operator discard","evidence":"OPS-42"}
                                """))
                .andExpect(status().isConflict());
    }

    @Test
    void missingIncidentIsHttp404() throws Exception {
        UUID incidentId = UUID.randomUUID();
        when(repository.find(incidentId)).thenReturn(Optional.empty());

        mvc.perform(get("/api/dlt/incidents/{incidentId}", incidentId))
                .andExpect(status().isNotFound());
    }

    @Test
    void invalidOperatorRequestIsHttp400() throws Exception {
        mvc.perform(post("/api/dlt/incidents/{incidentId}/resolve", UUID.randomUUID())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"type":"DISCARDED_WITH_REASON","resolution":"","evidence":""}
                                """))
                .andExpect(status().isBadRequest());
    }

    @Test
    void resolvedIncidentCannotBeAssigned() throws Exception {
        UUID incidentId = UUID.randomUUID();
        doThrow(new IncidentStateConflictException("resolved incident"))
                .when(repository).assign(incidentId, "payments", Duration.ofMinutes(5));

        mvc.perform(post("/api/dlt/incidents/{incidentId}/assign", incidentId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"ownerTeam":"payments","sla":"PT5M"}
                                """))
                .andExpect(status().isConflict());
    }

    @Test
    void missingIncidentCannotBeAssigned() throws Exception {
        UUID incidentId = UUID.randomUUID();
        doThrow(new IncidentNotFoundException(incidentId))
                .when(repository).assign(incidentId, "payments", Duration.ofMinutes(5));

        mvc.perform(post("/api/dlt/incidents/{incidentId}/assign", incidentId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"ownerTeam":"payments","sla":"PT5M"}
                                """))
                .andExpect(status().isNotFound());
    }

    @Test
    void oversizedOwnerIsRejectedBeforeItReachesPostgres() throws Exception {
        mvc.perform(post("/api/dlt/incidents/{incidentId}/assign", UUID.randomUUID())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"ownerTeam":"%s","sla":"PT5M"}
                                """.formatted("x".repeat(121))))
                .andExpect(status().isBadRequest());
    }

    @Test
    void incidentMetadataDoesNotInlineRawPayloadOrStacktrace() throws Exception {
        UUID incidentId = UUID.randomUUID();
        when(repository.find(incidentId)).thenReturn(Optional.of(incident(incidentId)));

        mvc.perform(get("/api/dlt/incidents/{incidentId}", incidentId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.rawPayload").doesNotExist())
                .andExpect(jsonPath("$.exceptionStacktrace").doesNotExist())
                .andExpect(jsonPath("$.exceptionClass").value("ExampleException"))
                .andExpect(jsonPath("$.exceptionMessage").value("failure"));
    }

    @Test
    void incidentCollectionDoesNotInlineRawPayloadOrStacktrace() throws Exception {
        DltIncident incident = incident(UUID.randomUUID());
        when(repository.findAll(true)).thenReturn(List.of(incident));

        mvc.perform(get("/api/dlt/incidents"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].rawPayload").doesNotExist())
                .andExpect(jsonPath("$[0].exceptionStacktrace").doesNotExist());
    }

    private DltIncident incident(UUID incidentId) {
        Instant now = Instant.now();
        return new DltIncident(
                incidentId, UUID.randomUUID(), UUID.randomUUID(), "ORDER_CONFIRMED",
                "order-key", "order-events", 0, 42L, now.minusSeconds(10), "payment-consumer", 3,
                "ExampleException", "failure", "sensitive stacktrace", ErrorCategory.TRANSIENT,
                "sensitive payload".getBytes(), "payload-fingerprint", now.minusSeconds(5), now,
                "order-producer", "1", "payment-consumer", "1", 1, "trace-id",
                null, incidentId, null, null, "payments", now.plusSeconds(300),
                "NOT_REQUESTED", 0, null, null, null, null);
    }
}
