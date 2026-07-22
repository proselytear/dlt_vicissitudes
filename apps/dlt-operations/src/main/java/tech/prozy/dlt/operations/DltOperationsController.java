package tech.prozy.dlt.operations;

import jakarta.validation.Valid;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.net.URLEncoder;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

@RestController
@RequestMapping("/api/dlt")
public class DltOperationsController {
    private final DltIncidentRepository repository;
    private final ReplayService replayService;
    private final DltProperties properties;
    private final ReconciliationService reconciliationService;
    private final ReplayEligibility replayEligibility;
    private final ObjectMapper objectMapper;
    private final String grafanaUrl;

    public DltOperationsController(DltIncidentRepository repository, ReplayService replayService,
                                   DltProperties properties, ReconciliationService reconciliationService,
                                   ReplayEligibility replayEligibility, ObjectMapper objectMapper,
                                   @Value("${grafana.public-url:http://localhost:3000}") String grafanaUrl) {
        this.repository = repository;
        this.replayService = replayService;
        this.properties = properties;
        this.reconciliationService = reconciliationService;
        this.replayEligibility = replayEligibility;
        this.objectMapper = objectMapper;
        this.grafanaUrl = grafanaUrl;
    }

    @GetMapping("/incidents")
    public List<Map<String, Object>> incidents(@RequestParam(defaultValue = "true") boolean unresolvedOnly) {
        return repository.findAll(unresolvedOnly).stream().map(this::view).toList();
    }

    @GetMapping("/incidents/{incidentId}")
    public Map<String, Object> incident(@PathVariable UUID incidentId) {
        return view(requireIncident(incidentId));
    }

    @GetMapping("/incidents/summary")
    public Map<String, Object> summary() {
        Map<String, Object> summary = new LinkedHashMap<>(repository.summary());
        long ready = repository.findAll(true).stream()
                .filter(incident -> replayEligibility.check(incident, true).eligible())
                .count();
        summary.put("safeReplayReadyAssumingFixConfirmed", ready);
        return summary;
    }

    @PostMapping("/incidents/{incidentId}/assign")
    public Map<String, Object> assign(@PathVariable UUID incidentId,
                                      @Valid @RequestBody AssignIncidentRequest request) {
        Duration sla = request.sla() == null ? properties.defaultSla() : request.sla();
        repository.assign(incidentId, request.ownerTeam(), sla);
        return view(requireIncident(incidentId));
    }

    @PostMapping("/incidents/{incidentId}/dry-run")
    public ReplayResult dryRun(@PathVariable UUID incidentId,
                               @RequestBody(required = false) ReplayRequest request) {
        return replayService.dryRun(incidentId, request != null && request.fixConfirmed());
    }

    @PostMapping("/incidents/{incidentId}/replay")
    public ReplayResult replay(@PathVariable UUID incidentId,
                               @RequestBody(required = false) ReplayRequest request) {
        return replayService.replay(incidentId, request != null && request.fixConfirmed());
    }

    @PostMapping("/incidents/{incidentId}/replays/{replayId}/confirm-not-published")
    public Map<String, Object> confirmNotPublished(
            @PathVariable UUID incidentId,
            @PathVariable UUID replayId,
            @Valid @RequestBody ConfirmReplayNotPublishedRequest request
    ) {
        repository.confirmReplayNotPublished(incidentId, replayId, request.evidence());
        return view(requireIncident(incidentId));
    }

    @PostMapping("/incidents/{incidentId}/resolve")
    public Map<String, Object> resolve(@PathVariable UUID incidentId,
                                       @Valid @RequestBody ResolveIncidentRequest request) {
        repository.resolve(incidentId, request.type(), request.resolution(), request.evidence());
        return view(requireIncident(incidentId));
    }

    @PostMapping("/incidents/{incidentId}/reconcile")
    public Map<String, Object> reconcile(@PathVariable UUID incidentId,
                                         @RequestBody(required = false) ReconcileIncidentRequest request) {
        return view(reconciliationService.confirmProviderCapture(
                incidentId, request == null ? null : request.resolution()));
    }

    @PostMapping("/incidents/replay-batch")
    public List<ReplayResult> replayBatch(@RequestBody BatchReplayRequest request) {
        List<UUID> ids = request.incidentIds() == null
                ? repository.findAll(true).stream().map(DltIncident::incidentId).toList()
                : request.incidentIds();
        List<ReplayResult> results = new ArrayList<>();
        for (UUID id : ids.stream().limit(properties.replayBatchLimit()).toList()) {
            results.add(replayService.replay(id, request.fixConfirmed()));
        }
        return results;
    }

    @GetMapping("/incidents/{incidentId}/payload")
    public ResponseEntity<byte[]> payload(@PathVariable UUID incidentId) {
        DltIncident incident = requireIncident(incidentId);
        return ResponseEntity.ok()
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .header("Content-Disposition", "inline; filename=incident-" + incidentId + ".json")
                .body(incident.rawPayload());
    }

    @GetMapping("/incidents/{incidentId}/trace")
    public ResponseEntity<Void> trace(@PathVariable UUID incidentId,
                                      @RequestParam(defaultValue = "trace") String target) {
        DltIncident incident = requireIncident(incidentId);
        String traceId = incident.traceId() == null ? "missing" : incident.traceId();
        String state;
        if ("logs".equalsIgnoreCase(target)) {
            String expression = "{service_name=\"dlt-operations\"} |= `" + incident.incidentId() + "`";
            state = "{\"datasource\":\"loki\",\"queries\":[{\"refId\":\"A\",\"expr\":\""
                    + expression.replace("\"", "\\\"") + "\"}]}";
        } else {
            state = "{\"datasource\":\"tempo\",\"queries\":[{\"refId\":\"A\",\"query\":\""
                    + traceId + "\"}]}";
        }
        String url = grafanaUrl + "/explore?left=" + URLEncoder.encode(state, StandardCharsets.UTF_8);
        return ResponseEntity.status(302).location(URI.create(url)).build();
    }

    @PostMapping("/admin/reset")
    public Map<String, Object> reset() {
        repository.resetAllDemoData();
        return Map.of("reset", true);
    }

    private DltIncident requireIncident(UUID incidentId) {
        return repository.find(incidentId).orElseThrow(() -> new IncidentNotFoundException(incidentId));
    }

    private Map<String, Object> view(DltIncident incident) {
        Map<String, Object> view = new LinkedHashMap<>(objectMapper.convertValue(
                incident, new TypeReference<Map<String, Object>>() { }));
        view.remove("rawPayload");
        view.remove("exceptionStacktrace");
        ReplayEligibility.EligibilityResult eligibility = replayEligibility.check(incident, true);
        view.put("safeReplayReadyAssumingFixConfirmed", eligibility.eligible());
        view.put("safeReplayBlockersAssumingFixConfirmed", eligibility.blockers());
        return view;
    }
}
