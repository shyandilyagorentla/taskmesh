package com.taskmesh.backend.job;

import jakarta.validation.Valid;

import com.taskmesh.common.domain.JobStatus;
import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.JobPriority;

import org.springframework.http.HttpStatus;

import org.springframework.web.bind.annotation.*;

import static com.taskmesh.backend.job.JobDtos.*;

@RestController
@RequestMapping("/api/jobs")
public class JobController {

    private final JobService jobService;

    public JobController(
            JobService jobService
    ) {

        this.jobService = jobService;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public JobResponse create(
            @Valid @RequestBody
            JobConfigRequest request
    ) {

        return jobService.create(request);
    }

    @GetMapping
    public JobPageResponse listJobs(

            @RequestParam(required = false)
            String search,

            @RequestParam(required = false)
            JobStatus status,

            @RequestParam(required = false)
            JobType jobType,

            @RequestParam(required = false)
            JobPriority priority,

            @RequestParam(required = false)
            Long createdBy,

            @RequestParam(defaultValue = "0")
            int page,

            @RequestParam(defaultValue = "20")
            int size,

            @RequestParam(defaultValue = "createdAt")
            String sortBy,

            @RequestParam(defaultValue = "DESC")
            String direction
    ) {

        return jobService.listJobs(
                new JobQuery(
                        search,
                        status,
                        jobType,
                        priority,
                        createdBy,
                        page,
                        size,
                        sortBy,
                        direction
                )
        );
    }

    @GetMapping("/{jobId}")
    public JobResponse getById(
            @PathVariable Long jobId
    ) {

        return jobService.getById(jobId);
    }

    @PutMapping("/{jobId}")
    public JobResponse update(
            @PathVariable Long jobId,

            @Valid @RequestBody
            UpdateJobRequest request
    ) {

        return jobService.update(
                jobId,
                request
        );
    }

    @PostMapping("/{jobId}/activate")
    public JobResponse activate(
            @PathVariable Long jobId,

            @Valid @RequestBody
            JobLifecycleRequest request
    ) {

        return jobService.transition(
                jobId,
                JobLifecycleAction.ACTIVATE,
                request
        );
    }


    @PostMapping("/{jobId}/pause")
    public JobResponse pause(
            @PathVariable Long jobId,

            @Valid @RequestBody
            JobLifecycleRequest request
    ) {

        return jobService.transition(
                jobId,
                JobLifecycleAction.PAUSE,
                request
        );
    }


    @PostMapping("/{jobId}/resume")
    public JobResponse resume(
            @PathVariable Long jobId,

            @Valid @RequestBody
            JobLifecycleRequest request
    ) {

        return jobService.transition(
                jobId,
                JobLifecycleAction.RESUME,
                request
        );
    }


    @PostMapping("/{jobId}/archive")
    public JobResponse archive(
            @PathVariable Long jobId,

            @Valid @RequestBody
            JobLifecycleRequest request
    ) {

        return jobService.transition(
                jobId,
                JobLifecycleAction.ARCHIVE,
                request
        );
    }
}
