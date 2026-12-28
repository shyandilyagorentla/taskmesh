package com.taskmesh.worker.registration;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.DisposableBean;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.core.annotation.Order;

import java.util.Objects;

@Order(1)
public final class WorkerLifecycleRuntime
        implements ApplicationRunner, DisposableBean {

    private static final Logger log =
            LoggerFactory.getLogger(
                    WorkerLifecycleRuntime.class
            );

    private final WorkerStartupRegistration startup;

    private final WorkerRegistrationClient client;

    private final String secret;

    private volatile boolean online;

    private volatile boolean offlineReported;

    private boolean stopping;

    private boolean offlineNotificationSuppressed;

    public WorkerLifecycleRuntime(
            WorkerStartupRegistration startup,
            WorkerRegistrationClient client,
            String secret
    ) {

        this.startup = Objects.requireNonNull(startup);

        this.client = Objects.requireNonNull(client);

        if (secret == null
                || !secret.matches("[a-f0-9]{64}")) {

            throw new IllegalArgumentException(
                    "Worker lifecycle requires a valid credential"
            );
        }

        this.secret = secret;
    }

    @Override
    public synchronized void run(
            ApplicationArguments arguments
    ) {

        if (stopping || offlineReported) {
            throw new IllegalStateException(
                    "Worker lifecycle is stopping"
            );
        }

        if (online) {
            return;
        }

        if (!startup.isRegistered()) {

            throw new IllegalStateException(
                    "Worker must register before reporting readiness"
            );
        }

        var response = client.ready(
                startup.request(),
                secret
        );

        online = true;

        log.info(
                "Worker ready: workerId={}, instanceId={}, status={}",
                response.workerId(),
                response.instanceId(),
                response.status()
        );
    }

    @Override
    public synchronized void destroy() {

        if (stopping) {
            return;
        }

        stopping = true;

        // The local runtime must no longer advertise
        // itself as available once shutdown begins.
        online = false;

        if (offlineReported) {
            return;
        }

        if (offlineNotificationSuppressed) {

            log.warn(
                    "Worker offline notification suppressed because shutdown was not confirmed"
            );

            return;
        }

        if (!startup.isRegistered()) {
            return;
        }

        try {

            var response = client.offline(
                    startup.request(),
                    secret
            );

            offlineReported = true;

            log.info(
                    "Worker offline: workerId={}, instanceId={}, status={}",
                    response.workerId(),
                    response.instanceId(),
                    response.status()
            );

        } catch (RuntimeException exception) {

            // Do not falsely claim the backend accepted
            // the offline transition.
            log.warn(
                    "Worker offline notification failed: workerId={}, instanceId={}, errorType={}",
                    startup.request().workerId(),
                    startup.instanceId(),
                    exception.getClass().getSimpleName()
            );
        }
    }

    /**
     * Called only after graceful runtime drain.
     *
     * Backend rejection is retryable because durable
     * result application or assignment cleanup may
     * still be outstanding.
     */
    public synchronized boolean tryReportDrainedOffline() {

        if (offlineReported) {
            return true;
        }

        if (stopping
                || !online
                || offlineNotificationSuppressed
                || !startup.isRegistered()) {

            return false;
        }

        try {

            client.offline(
                    startup.request(),
                    secret
            );

            offlineReported = true;

            online = false;

            log.info(
                    "Worker graceful drain completed: workerId={}, instanceId={}",
                    startup.request().workerId(),
                    startup.instanceId()
            );

            return true;

        } catch (RuntimeException exception) {

            /*
             * Do not mark the worker offline locally
             * until the backend acknowledges retirement.
             *
             * The execution runtime remains drained.
             */

            log.debug(
                    "Worker retirement not confirmed: errorType={}",
                    exception.getClass().getSimpleName()
            );

            return false;
        }
    }

    public synchronized void suppressOfflineNotification() {

        offlineNotificationSuppressed = true;
    }

    public boolean isOnline() {

        return online;
    }

    public boolean isOfflineReported() {

        return offlineReported;
    }
}
