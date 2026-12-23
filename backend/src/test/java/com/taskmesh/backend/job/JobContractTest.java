package com.taskmesh.backend.job;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.JobPriority;

import jakarta.validation.Validation;
import jakarta.validation.Validator;
import jakarta.validation.ValidatorFactory;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import org.springframework.http.MediaType;

import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import org.springframework.web.bind.annotation.*;

import jakarta.validation.Valid;

import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static com.taskmesh.backend.job.JobDtos.*;

import static org.junit.jupiter.api.Assertions.*;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;

import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class JobContractTest {

    private static ValidatorFactory factory;

    private static Validator validator;

    private static MockMvc mockMvc;

    @BeforeAll
    static void setup() {

        factory = Validation
                .buildDefaultValidatorFactory();

        validator = factory.getValidator();

        mockMvc = MockMvcBuilders
                .standaloneSetup(new ValidationProbeController())
                .setControllerAdvice(new JobExceptionHandler())
                .build();
    }

    @AfterAll
    static void cleanup() {

        factory.close();
    }

    private JobConfigRequest configuration(
            String name,
            String description,
            Integer timeout,
            Integer retries,
            Integer retryDelay
    ) {

        return new JobConfigRequest(
                name,
                description,
                JobType.SIMULATION,
                JobPriority.NORMAL,
                Map.of("durationMs", 500),
                timeout,
                retries,
                retryDelay
        );
    }

    private JobConfigRequest validConfiguration() {

        return configuration(
                "Simulation Job",
                "Job contract validation",
                300,
                3,
                10
        );
    }

    private Set<String> invalidFields(Object request) {

        return validator.validate(request)
                .stream()
                .map(violation ->
                        violation.getPropertyPath().toString()
                )
                .collect(Collectors.toSet());
    }

    @Test
    void shouldAcceptValidJobConfiguration() {

        assertTrue(
                invalidFields(validConfiguration()).isEmpty()
        );
    }

    @Test
    void shouldRejectInvalidJobName() {

        assertTrue(
                invalidFields(
                        configuration(" ", null, 300, 3, 10)
                ).contains("name")
        );

        assertTrue(
                invalidFields(
                        configuration(
                                "x".repeat(151),
                                null,
                                300,
                                3,
                                10
                        )
                ).contains("name")
        );
    }

    @Test
    void shouldRejectOversizedDescription() {

        assertTrue(
                invalidFields(
                        configuration(
                                "Job",
                                "x".repeat(2001),
                                300,
                                3,
                                10
                        )
                ).contains("description")
        );
    }

    @Test
    void shouldRequireEssentialConfigurationFields() {

        var request = new JobConfigRequest(
                "Job",
                null,
                null,
                null,
                null,
                null,
                null,
                null
        );

        assertEquals(
                Set.of(
                        "jobType",
                        "priority",
                        "payload",
                        "timeoutSeconds",
                        "maxRetries",
                        "retryDelaySeconds"
                ),
                invalidFields(request)
        );
    }

    @Test
    void shouldEnforceTimeoutBoundaries() {

        for (int timeout : new int[]{0, 86401}) {

            assertTrue(
                    invalidFields(
                            configuration(
                                    "Job", null, timeout, 3, 10
                            )
                    ).contains("timeoutSeconds")
            );
        }

        for (int timeout : new int[]{1, 86400}) {

            assertTrue(
                    invalidFields(
                            configuration(
                                    "Job", null, timeout, 3, 10
                            )
                    ).isEmpty()
            );
        }
    }

    @Test
    void shouldEnforceRetryBoundaries() {

        for (int retries : new int[]{-1, 11}) {

            assertTrue(
                    invalidFields(
                            configuration(
                                    "Job", null, 300, retries, 10
                            )
                    ).contains("maxRetries")
            );
        }

        for (int retries : new int[]{0, 10}) {

            assertTrue(
                    invalidFields(
                            configuration(
                                    "Job", null, 300, retries, 10
                            )
                    ).isEmpty()
            );
        }
    }

    @Test
    void shouldEnforceRetryDelayBoundaries() {

        for (int delay : new int[]{0, 3601}) {

            assertTrue(
                    invalidFields(
                            configuration(
                                    "Job", null, 300, 3, delay
                            )
                    ).contains("retryDelaySeconds")
            );
        }

        for (int delay : new int[]{1, 3600}) {

            assertTrue(
                    invalidFields(
                            configuration(
                                    "Job", null, 300, 3, delay
                            )
                    ).isEmpty()
            );
        }
    }

    @Test
    void shouldRequireValidExpectedVersion() {

        assertTrue(
                invalidFields(
                        new UpdateJobRequest(
                                validConfiguration(), -1L
                        )
                ).contains("expectedVersion")
        );

        assertTrue(
                invalidFields(
                        new UpdateJobRequest(
                                validConfiguration(), null
                        )
                ).contains("expectedVersion")
        );

        assertTrue(
                invalidFields(
                        new UpdateJobRequest(
                                validConfiguration(), 0L
                        )
                ).isEmpty()
        );

        assertTrue(
                invalidFields(
                        new JobLifecycleRequest(-1L)
                ).contains("expectedVersion")
        );
    }

    @Test
    void shouldValidateNestedUpdateConfiguration() {

        var request = new UpdateJobRequest(
                configuration("", null, 300, 3, 10),
                0L
        );

        assertTrue(
                invalidFields(request)
                        .contains("configuration.name")
        );

        assertTrue(
                invalidFields(
                        new UpdateJobRequest(null, 0L)
                ).contains("configuration")
        );
    }

    @Test
    void shouldReturnStructuredValidationErrors()
            throws Exception {

        mockMvc.perform(
                post("/test/jobs")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                    "name": "",
                                    "jobType": "SIMULATION",
                                    "priority": "NORMAL",
                                    "payload": {},
                                    "timeoutSeconds": 0,
                                    "maxRetries": 3,
                                    "retryDelaySeconds": 10
                                }
                                """)
        )
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode")
                        .value("VALIDATION_FAILED"))
                .andExpect(jsonPath("$.fieldErrors.name")
                        .exists())
                .andExpect(jsonPath("$.fieldErrors.timeoutSeconds")
                        .exists());
    }

    @Test
    void shouldRejectUnsupportedJobType()
            throws Exception {

        mockMvc.perform(
                post("/test/jobs")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                    "name": "Test Job",
                                    "jobType": "UNSUPPORTED",
                                    "priority": "NORMAL",
                                    "payload": {},
                                    "timeoutSeconds": 300,
                                    "maxRetries": 3,
                                    "retryDelaySeconds": 10
                                }
                                """)
        )
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode")
                        .value("INVALID_REQUEST_BODY"));
    }

    @Test
    void shouldReturnStructuredDomainConflict()
            throws Exception {

        mockMvc.perform(
                get("/test/jobs/conflict")
        )
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.status").value(409))
                .andExpect(jsonPath("$.errorCode")
                        .value("JOB_VERSION_CONFLICT"));
    }

    @RestController
    static class ValidationProbeController {

        @PostMapping("/test/jobs")
        public void validate(
                @Valid @RequestBody JobConfigRequest request
        ) {
        }

        @GetMapping("/test/jobs/conflict")
        public void conflict() {

            throw JobApiException.staleVersion();
        }
    }
}
