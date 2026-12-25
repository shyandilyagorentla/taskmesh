package com.taskmesh.common.domain;

/**
 * Durable execution engine ownership.
 *
 * Ownership is established by a successful claim.
 * Subsequent attempts must remain within the same engine.
 */
public enum ExecutionEngine {

    LOCAL,

    DISTRIBUTED
}
