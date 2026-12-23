package com.taskmesh.backend.schedule;

import com.taskmesh.common.domain.ScheduleStatus;

import jakarta.validation.Valid;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import static com.taskmesh.backend.schedule.ScheduleDtos.*;

@RestController
public class ScheduleController {

    private final ScheduleService scheduleService;

    public ScheduleController(
            ScheduleService scheduleService
    ) {

        this.scheduleService = scheduleService;
    }

    @PostMapping("/api/jobs/{jobId}/schedules")
    @ResponseStatus(HttpStatus.CREATED)
    public ScheduleResponse create(
            @PathVariable Long jobId,
            @Valid @RequestBody ScheduleConfigRequest request
    ) {

        return scheduleService.create(jobId, request);
    }

    @GetMapping("/api/jobs/{jobId}/schedules")
    public SchedulePageResponse list(
            @PathVariable Long jobId,

            @RequestParam(required = false)
            ScheduleStatus status,

            @RequestParam(defaultValue = "0")
            int page,

            @RequestParam(defaultValue = "20")
            int size
    ) {

        return scheduleService.list(
                jobId, status, page, size
        );
    }

    @GetMapping("/api/schedules/{scheduleId}")
    public ScheduleResponse getById(
            @PathVariable Long scheduleId
    ) {

        return scheduleService.getById(scheduleId);
    }

    @PutMapping("/api/schedules/{scheduleId}")
    public ScheduleResponse update(
            @PathVariable Long scheduleId,
            @Valid @RequestBody UpdateScheduleRequest request
    ) {

        return scheduleService.update(scheduleId, request);
    }

    @PostMapping("/api/schedules/{scheduleId}/pause")
    public ScheduleResponse pause(
            @PathVariable Long scheduleId,
            @Valid @RequestBody ScheduleLifecycleRequest request
    ) {

        return scheduleService.transition(
                scheduleId, "pause", request
        );
    }

    @PostMapping("/api/schedules/{scheduleId}/resume")
    public ScheduleResponse resume(
            @PathVariable Long scheduleId,
            @Valid @RequestBody ScheduleLifecycleRequest request
    ) {

        return scheduleService.transition(
                scheduleId, "resume", request
        );
    }

    @PostMapping("/api/schedules/{scheduleId}/cancel")
    public ScheduleResponse cancel(
            @PathVariable Long scheduleId,
            @Valid @RequestBody ScheduleLifecycleRequest request
    ) {

        return scheduleService.transition(
                scheduleId, "cancel", request
        );
    }
}
