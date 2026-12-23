package com.taskmesh.common.domain;

public enum DependencyType {

    ON_SUCCESS,
    ON_COMPLETION;

    public boolean isSatisfiedBy(
            ExecutionStatus prerequisiteStatus
    ) {
        if (prerequisiteStatus == null) {
            return false;
        }

        return switch (this) {
            case ON_SUCCESS ->
                    prerequisiteStatus
                            == ExecutionStatus.SUCCEEDED;

            case ON_COMPLETION ->
                    prerequisiteStatus.isTerminal();
        };
    }
}
