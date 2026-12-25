package com.taskmesh.common.domain;

/**
 * Management state of a dead-letter entry.
 *
 * REPLAYED means a replacement execution has been
 * created, not that the replacement has succeeded.
 */
public enum DeadLetterStatus {

    OPEN,

    REPLAYED
}
