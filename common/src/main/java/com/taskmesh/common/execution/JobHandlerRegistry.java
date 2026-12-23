package com.taskmesh.common.execution;

import com.taskmesh.common.domain.JobType;

import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

public final class JobHandlerRegistry {

    private final Map<JobType, JobHandler> handlers;

    public JobHandlerRegistry(
            Collection<? extends JobHandler> registrations
    ) {

        Objects.requireNonNull(registrations);

        Map<JobType, JobHandler> registered =
                new EnumMap<>(JobType.class);

        for (JobHandler handler : registrations) {

            Objects.requireNonNull(handler);

            JobType type =
                    Objects.requireNonNull(handler.type());

            JobHandler previous =
                    registered.putIfAbsent(type, handler);

            if (previous != null) {

                throw new IllegalArgumentException(
                        "Duplicate handler for job type: " + type
                );
            }
        }

        this.handlers =
                Collections.unmodifiableMap(registered);
    }

    public JobHandler resolve(JobType type) {

        Objects.requireNonNull(type);

        JobHandler handler = handlers.get(type);

        if (handler == null) {

            throw new JobHandlerException(
                    JobHandlerException.Code.HANDLER_NOT_FOUND,
                    "No registered handler for job type: " + type
            );
        }

        return handler;
    }

    public Set<JobType> supportedTypes() {

        return handlers.keySet();
    }

    public int size() {

        return handlers.size();
    }

    public void requireComplete() {

        Set<JobType> missing =
                EnumSet.allOf(JobType.class);

        missing.removeAll(handlers.keySet());

        if (!missing.isEmpty()) {

            throw new IllegalStateException(
                    "Missing job handlers: " + missing
            );
        }
    }
}
