package com.taskmesh.worker.registration;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.WorkerStatus;

import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import java.time.Duration;
import java.time.Instant;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

public final class WorkerRegistrationClient
        implements AutoCloseable {

    private static final String REGISTER_PATH =
            "/api/internal/workers/register";

    private static final long[] RETRY_DELAYS_MS = {
            250L, 500L, 1000L
    };

    private final URI endpoint;

    private final HttpClient httpClient;

    private final Sleeper sleeper;

    private final JsonMapper mapper =
            JsonMapper.builder().build();

    @FunctionalInterface
    interface Sleeper {

        void sleep(long milliseconds)
                throws InterruptedException;
    }

    public record RegistrationRequest(
            String workerId,
            UUID instanceId,
            String workerName,
            String hostname,
            String softwareVersion,
            int maxConcurrentJobs,
            int heartbeatIntervalSeconds,
            List<JobType> supportedJobTypes
    ) {

        public RegistrationRequest {

            supportedJobTypes =
                    List.copyOf(supportedJobTypes);
        }
    }

    public record RegistrationResponse(
            Long id,
            String workerId,
            UUID instanceId,
            String workerName,
            WorkerStatus status,
            int maxConcurrentJobs,
            int activeJobs,
            int heartbeatIntervalSeconds,
            List<JobType> supportedJobTypes,
            String registeredAt
    ) {}

    public static final class RegistrationException
            extends RuntimeException {

        public RegistrationException(String message) {

            super(message);
        }
    }

    public WorkerRegistrationClient(URI baseUri) {

        this(baseUri, Thread::sleep);
    }

    WorkerRegistrationClient(
            URI baseUri,
            Sleeper sleeper
    ) {

        this.endpoint = validateBaseUri(baseUri)
                .resolve(REGISTER_PATH);

        this.sleeper = Objects.requireNonNull(sleeper);

        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(2))
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
    }


    public RegistrationResponse register(
            RegistrationRequest registration,
            String secret
    ) {

        return send(
                "register",
                registration,
                registration,
                secret,
                null,
                WorkerStatus.REGISTERING
        );
    }

    public RegistrationResponse replace(
            RegistrationRequest registration,
            String secret,
            UUID previousInstanceId
    ) {

        Objects.requireNonNull(previousInstanceId);

        if (previousInstanceId.equals(registration.instanceId())) {
            throw new IllegalArgumentException(
                    "Replacement requires a new process instance"
            );
        }

        return send(
                "replace",
                registration,
                registration,
                secret,
                previousInstanceId,
                WorkerStatus.REGISTERING
        );
    }

    public RegistrationResponse ready(
            RegistrationRequest registration,
            String secret
    ) {

        return send(
                "ready",
                java.util.Map.of(
                        "instanceId",
                        registration.instanceId()
                ),
                registration,
                secret,
                null,
                WorkerStatus.ONLINE
        );
    }

    public RegistrationResponse offline(
            RegistrationRequest registration,
            String secret
    ) {

        return send(
                "offline",
                java.util.Map.of(
                        "instanceId",
                        registration.instanceId()
                ),
                registration,
                secret,
                null,
                WorkerStatus.OFFLINE
        );
    }

    private RegistrationResponse send(
            String action,
            Object body,
            RegistrationRequest registration,
            String secret,
            UUID previousInstanceId,
            WorkerStatus expectedStatus
    ) {

        validateRequest(registration, secret);

        final String json;

        try {

            json = mapper.writeValueAsString(body);

        } catch (RuntimeException exception) {

            throw new RegistrationException(
                    "Cannot encode worker registration"
            );
        }

        var builder = HttpRequest.newBuilder(
                        endpoint.resolve(
                                "/api/internal/workers/" + action
                        )
                )
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .header(
                        "X-TaskMesh-Worker-Id",
                        registration.workerId()
                )
                .header(
                        "X-TaskMesh-Worker-Secret",
                        secret
                );

        if (previousInstanceId != null) {

            builder.header(
                    "X-TaskMesh-Previous-Instance-Id",
                    previousInstanceId.toString()
            );
        }

        HttpRequest request = builder.POST(
                HttpRequest.BodyPublishers.ofString(json)
        ).build();

        for (int attempt = 0; ; attempt++) {

            checkInterrupted();

            final HttpResponse<String> response;

            try {

                response = httpClient.send(
                        request,
                        HttpResponse.BodyHandlers.ofString()
                );

            } catch (InterruptedException exception) {

                Thread.currentThread().interrupt();

                throw new RegistrationException(
                        "Worker registration interrupted"
                );

            } catch (IOException exception) {

                retryOrThrow(
                        attempt,
                        "Worker registration connection failed"
                );

                continue;
            }

            int status = response.statusCode();

            if (status == 200) {

                return decodeResponse(
                        response.body(),
                        registration,
                        expectedStatus
                );
            }

            if (isRetryableStatus(status)) {

                retryOrThrow(
                        attempt,
                        "Worker registration failed: HTTP " + status
                );

                continue;
            }

            throw new RegistrationException(
                    "Worker registration rejected: HTTP " + status
            );
        }
    }

    private RegistrationResponse decodeResponse(
            String json,
            RegistrationRequest request,
            WorkerStatus expectedStatus
    ) {

        final RegistrationResponse response;

        try {

            response = mapper.readValue(
                    json,
                    RegistrationResponse.class
            );

        } catch (RuntimeException exception) {

            throw new RegistrationException(
                    "Invalid worker registration response"
            );
        }

        if (response == null
                || response.id() == null
                || response.id() <= 0
                || !request.workerId().equals(
                        response.workerId()
                )
                || !request.instanceId().equals(
                        response.instanceId()
                )
                || !request.workerName().equals(
                        response.workerName()
                )
                || response.status() != expectedStatus
                || response.activeJobs() != 0
                || response.maxConcurrentJobs()
                        != request.maxConcurrentJobs()
                || response.heartbeatIntervalSeconds()
                        != request.heartbeatIntervalSeconds()
                || response.supportedJobTypes() == null
                || response.supportedJobTypes().size()
                        != request.supportedJobTypes().size()
                || !new HashSet<>(
                        response.supportedJobTypes()
                ).equals(
                        new HashSet<>(
                                request.supportedJobTypes()
                        )
                )
                || response.registeredAt() == null) {

            throw new RegistrationException(
                    "Worker registration response identity or state mismatch"
            );
        }

        try {

            Instant.parse(response.registeredAt());

        } catch (RuntimeException exception) {

            throw new RegistrationException(
                    "Invalid worker registration timestamp"
            );
        }

        return response;
    }

    private void retryOrThrow(
            int attempt,
            String message
    ) {

        if (attempt >= RETRY_DELAYS_MS.length) {

            throw new RegistrationException(
                    message + " after 4 attempts"
            );
        }

        checkInterrupted();

        try {

            sleeper.sleep(RETRY_DELAYS_MS[attempt]);

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            throw new RegistrationException(
                    "Worker registration retry interrupted"
            );
        }
    }

    private static boolean isRetryableStatus(int status) {

        return status == 408
                || status == 429
                || status == 500
                || status == 502
                || status == 503
                || status == 504;
    }

    private static void checkInterrupted() {

        if (Thread.currentThread().isInterrupted()) {

            throw new RegistrationException(
                    "Worker registration interrupted"
            );
        }
    }

    private static URI validateBaseUri(URI uri) {

        Objects.requireNonNull(uri);

        if (uri.getHost() == null
                || uri.getUserInfo() != null
                || uri.getQuery() != null
                || uri.getFragment() != null
                || (
                        !uri.getPath().isEmpty()
                        && !uri.getPath().equals("/")
                )) {

            throw new IllegalArgumentException(
                    "Invalid worker backend URI"
            );
        }

        String host = uri.getHost();

        boolean loopback =
                "localhost".equalsIgnoreCase(host)
                || "127.0.0.1".equals(host)
                || "[::1]".equals(host)
                || "::1".equals(host);

        if (!"https".equalsIgnoreCase(uri.getScheme())
                && !(
                        "http".equalsIgnoreCase(uri.getScheme())
                        && loopback
                )) {

            throw new IllegalArgumentException(
                    "Worker backend requires HTTPS outside loopback"
            );
        }

        return uri;
    }

    private static void validateRequest(
            RegistrationRequest request,
            String secret
    ) {

        Objects.requireNonNull(request);

        if (request.workerId() == null
                || !request.workerId().matches(
                        "[A-Za-z0-9][A-Za-z0-9._-]{0,99}"
                )
                || request.instanceId() == null
                || request.workerName() == null
                || request.workerName().isBlank()
                || request.workerName().length() > 150
                || (
                        request.hostname() != null
                        && request.hostname().length() > 255
                )
                || request.softwareVersion() == null
                || request.softwareVersion().isBlank()
                || request.softwareVersion().length() > 50
                || request.maxConcurrentJobs() < 1
                || request.maxConcurrentJobs() > 64
                || request.heartbeatIntervalSeconds() < 1
                || request.heartbeatIntervalSeconds() > 300
                || request.supportedJobTypes().isEmpty()
                || request.supportedJobTypes().size() > 6
                || new HashSet<>(
                        request.supportedJobTypes()
                ).size() != request.supportedJobTypes().size()) {

            throw new IllegalArgumentException(
                    "Invalid worker registration parameters"
            );
        }

        if (secret == null
                || !secret.matches("[a-f0-9]{64}")) {

            throw new IllegalArgumentException(
                    "Invalid worker registration credential"
            );
        }
    }

    @Override
    public void close() {

        httpClient.close();
    }
}
