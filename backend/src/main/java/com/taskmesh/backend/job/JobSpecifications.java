package com.taskmesh.backend.job;

import com.taskmesh.backend.entity.Job;

import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobStatus;
import com.taskmesh.common.domain.JobType;

import jakarta.persistence.criteria.Predicate;

import org.springframework.data.jpa.domain.Specification;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

public final class JobSpecifications {

    private JobSpecifications() {
    }

    public static Specification<Job> matching(
            Long ownerId,
            String search,
            JobStatus status,
            JobType jobType,
            JobPriority priority
    ) {

        return (root, query, builder) -> {

            List<Predicate> predicates =
                    new ArrayList<>();

            if (ownerId != null) {

                predicates.add(
                        builder.equal(
                                root.get("createdBy"),
                                ownerId
                        )
                );
            }

            if (search != null && !search.isBlank()) {

                String normalized = search
                        .trim()
                        .toLowerCase(Locale.ROOT);

                String escaped = escapeLike(normalized);

                predicates.add(
                        builder.like(
                                builder.lower(
                                        root.<String>get("name")
                                ),
                                "%" + escaped + "%",
                                '\\'
                        )
                );
            }

            if (status != null) {

                predicates.add(
                        builder.equal(
                                root.get("status"),
                                status
                        )
                );
            }

            if (jobType != null) {

                predicates.add(
                        builder.equal(
                                root.get("jobType"),
                                jobType
                        )
                );
            }

            if (priority != null) {

                predicates.add(
                        builder.equal(
                                root.get("priority"),
                                priority
                        )
                );
            }

            return builder.and(
                    predicates.toArray(Predicate[]::new)
            );
        };
    }

    private static String escapeLike(String value) {

        return value
                .replace("\\", "\\\\")
                .replace("%", "\\%")
                .replace("_", "\\_");
    }
}
