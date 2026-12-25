package com.taskmesh.common.domain;

/**
 * Determines how the delay between execution
 * attempts is calculated.
 */
public enum RetryStrategy {

    FIXED,

    EXPONENTIAL
}
