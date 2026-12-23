package com.taskmesh.backend.event;

import com.taskmesh.backend.entity.OutboxEvent;
import com.taskmesh.backend.repository.OutboxEventRepository;
import com.taskmesh.common.domain.OutboxStatus;
import com.taskmesh.common.event.EventJsonCodec;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.errors.SerializationException;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static com.taskmesh.backend.event.OutboxClaimService.ClaimedEvent;
import static com.taskmesh.backend.event.OutboxPublicationStateService.FailureCode;

@Service
public class OutboxKafkaPublisher {

    public static final int ACK_TIMEOUT_SECONDS = 125;

    public static final int MIN_SEND_BUDGET_SECONDS = 145;

    public enum Result {
        PUBLISHED,
        FAILURE_RECORDED,
        STALE_OR_MISSING,
        INSUFFICIENT_CLAIM_TIME,
        INTERRUPTED
    }

    private final OutboxEventRepository repository;

    private final OutboxPublicationStateService publicationState;

    private final KafkaTemplate<String, String> kafkaTemplate;

    private final EventJsonCodec codec = new EventJsonCodec();

    public OutboxKafkaPublisher(
            OutboxEventRepository repository,
            OutboxPublicationStateService publicationState,
            KafkaTemplate<String, String> kafkaTemplate
    ) {

        this.repository = repository;
        this.publicationState = publicationState;
        this.kafkaTemplate = kafkaTemplate;
    }

    public Result publish(ClaimedEvent claim) {

        Objects.requireNonNull(claim);

        if (TransactionSynchronizationManager
                .isActualTransactionActive()) {

            throw new IllegalStateException(
                    "Kafka publication must run outside a database transaction"
            );
        }

        if (Thread.currentThread().isInterrupted()) {

            return Result.INTERRUPTED;
        }

        OutboxEvent stored = repository
                .findByEventId(claim.eventId())
                .orElse(null);

        if (!ownsClaim(stored, claim)) {

            return Result.STALE_OR_MISSING;
        }

        String topic;
        String key;
        String json;

        try {

            var envelope = OutboxEventEnvelopeMapper
                    .toEnvelope(stored);

            topic = stored.getTopic();
            key = stored.getPartitionKey();

            json = codec.encode(envelope);

        } catch (RuntimeException exception) {

            return recordFailure(
                    claim,
                    FailureCode.INVALID_EVENT,
                    false
            );
        }

        if (!publicationState.hasSendBudget(
                claim,
                MIN_SEND_BUDGET_SECONDS
        )) {

            return Result.INSUFFICIENT_CLAIM_TIME;
        }

        if (Thread.currentThread().isInterrupted()) {

            return Result.INTERRUPTED;
        }

        SendResult<String, String> sendResult;

        try {

            sendResult = kafkaTemplate
                    .send(topic, key, json)
                    .get(
                            ACK_TIMEOUT_SECONDS,
                            TimeUnit.SECONDS
                    );

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            return Result.INTERRUPTED;

        } catch (ExecutionException exception) {

            return handleSendFailure(
                    claim,
                    exception.getCause() == null
                            ? exception
                            : exception.getCause()
            );

        } catch (TimeoutException exception) {

            return recordFailure(
                    claim,
                    FailureCode.KAFKA_TIMEOUT,
                    true
            );

        } catch (RuntimeException exception) {

            return handleSendFailure(
                    claim,
                    exception
            );
        }

        RecordMetadata metadata = sendResult == null
                ? null
                : sendResult.getRecordMetadata();

        if (metadata == null
                || !topic.equals(metadata.topic())
                || metadata.partition() < 0
                || metadata.offset() < 0) {

            return recordFailure(
                    claim,
                    FailureCode.INVALID_ACKNOWLEDGMENT,
                    false
            );
        }

        // Deliberately outside the send exception handler.
        // Database acknowledgment failures are not Kafka failures.
        boolean acknowledged = publicationState.acknowledge(
                claim,
                metadata.partition(),
                metadata.offset()
        );

        return acknowledged
                ? Result.PUBLISHED
                : Result.STALE_OR_MISSING;
    }

    private static boolean ownsClaim(
            OutboxEvent stored,
            ClaimedEvent claim
    ) {

        return stored != null
                && stored.getStatus() == OutboxStatus.PROCESSING
                && Objects.equals(
                        stored.getClaimToken(),
                        claim.claimToken()
                )
                && Objects.equals(
                        stored.getClaimedBy(),
                        claim.publisherId()
                );
    }

    private Result handleSendFailure(
            ClaimedEvent claim,
            Throwable failure
    ) {

        if (Thread.currentThread().isInterrupted()
                || hasCause(
                        failure,
                        InterruptedException.class
                )
                || hasCause(
                        failure,
                        InterruptException.class
                )) {

            Thread.currentThread().interrupt();

            return Result.INTERRUPTED;
        }

        if (hasCause(failure, SerializationException.class)) {

            return recordFailure(
                    claim,
                    FailureCode.SERIALIZATION_FAILED,
                    false
            );
        }

        if (hasCause(failure, AuthorizationException.class)
                || hasCause(failure, AuthenticationException.class)
                || hasCause(failure, InvalidTopicException.class)
                || hasCause(failure, RecordTooLargeException.class)) {

            return recordFailure(
                    claim,
                    FailureCode.KAFKA_SEND_FAILED,
                    false
            );
        }

        if (hasCause(failure, TimeoutException.class)
                || hasCause(
                        failure,
                        org.apache.kafka.common.errors
                                .TimeoutException.class
                )) {

            return recordFailure(
                    claim,
                    FailureCode.KAFKA_TIMEOUT,
                    true
            );
        }

        if (hasCause(failure, RetriableException.class)) {

            return recordFailure(
                    claim,
                    FailureCode.KAFKA_UNAVAILABLE,
                    true
            );
        }

        return recordFailure(
                claim,
                FailureCode.KAFKA_SEND_FAILED,
                true
        );
    }

    private Result recordFailure(
            ClaimedEvent claim,
            FailureCode code,
            boolean retryable
    ) {

        int delay = retryable
                ? OutboxRetryPolicy.delaySeconds(
                        claim.publishAttempts()
                )
                : 0;

        boolean recorded = publicationState.fail(
                claim,
                code,
                retryable,
                delay
        );

        return recorded
                ? Result.FAILURE_RECORDED
                : Result.STALE_OR_MISSING;
    }

    private static boolean hasCause(
            Throwable failure,
            Class<? extends Throwable> type
    ) {

        Throwable current = failure;

        for (int depth = 0;
             current != null && depth < 16;
             depth++) {

            if (type.isInstance(current)) {
                return true;
            }

            current = current.getCause();
        }

        return false;
    }
}
