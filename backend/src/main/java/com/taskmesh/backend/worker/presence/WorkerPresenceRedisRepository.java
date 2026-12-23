package com.taskmesh.backend.worker.presence;

import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

public final class WorkerPresenceRedisRepository {

    public enum UpdateResult {

        ACCEPTED,

        DUPLICATE,

        STALE,

        CONFLICT
    }

    /*
     * Result codes:
     *
     *  1 = accepted
     *  0 = duplicate
     * -1 = stale
     * -2 = conflicting payload
     * -3 = inconsistent Redis state
     */

    static final RedisScript<Long> UPDATE_SCRIPT =
            RedisScript.of(
                    """
                    local incoming = ARGV[1]
                    local presenceTtl = ARGV[2]
                    local watermarkTtl = ARGV[3]

                    local current = redis.call('GET', KEYS[1])
                    local watermark = redis.call('GET', KEYS[2])

                    local function validSequence(value)

                        if not value or #value > 256 then
                            return false
                        end

                        local seq = string.sub(value, 1, 19)

                        return #seq == 19
                            and string.match(seq, '^%d+$') ~= nil
                            and string.sub(value, 20, 20) == '|'
                            and seq > '0000000000000000000'
                            and seq <= '9223372036854775807'
                    end

                    if not validSequence(incoming) then
                        return -3
                    end

                    if current then

                        if not watermark or current ~= watermark then
                            return -3
                        end

                        if redis.call('PTTL', KEYS[1]) < 0 then
                            return -3
                        end
                    end

                    if watermark then

                        if not validSequence(watermark) then
                            return -3
                        end

                        if redis.call('PTTL', KEYS[2]) < 0 then
                            return -3
                        end

                        local previousSeq =
                            string.sub(watermark, 1, 19)

                        local incomingSeq =
                            string.sub(incoming, 1, 19)

                        if incomingSeq < previousSeq then
                            return -1
                        end

                        if incomingSeq == previousSeq then

                            if incoming == watermark then
                                return 0
                            end

                            return -2
                        end
                    end

                    redis.call(
                        'SET',
                        KEYS[2],
                        incoming,
                        'PX',
                        watermarkTtl
                    )

                    redis.call(
                        'SET',
                        KEYS[1],
                        incoming,
                        'PX',
                        presenceTtl
                    )

                    return 1
                    """,
                    Long.class
            );

    static final RedisScript<String> READ_SCRIPT =
            RedisScript.of(
                    """
                    local current = redis.call('GET', KEYS[1])

                    if not current then
                        return false
                    end

                    local watermark = redis.call('GET', KEYS[2])

                    if not watermark or current ~= watermark then
                        return redis.error_reply(
                            'ERR inconsistent worker presence state'
                        )
                    end

                    if redis.call('PTTL', KEYS[1]) < 0
                        or redis.call('PTTL', KEYS[2]) < 0 then

                        return redis.error_reply(
                            'ERR invalid worker presence expiration'
                        )
                    end

                    return current
                    """,
                    String.class
            );

    private final StringRedisTemplate redis;

    private final WorkerPresenceRedisPolicy policy;

    public WorkerPresenceRedisRepository(
            StringRedisTemplate redis,
            WorkerPresenceRedisPolicy policy
    ) {

        this.redis = Objects.requireNonNull(redis);

        this.policy = Objects.requireNonNull(policy);
    }

    public UpdateResult update(
            WorkerPresenceSnapshot snapshot,
            int registeredHeartbeatIntervalSeconds
    ) {

        Objects.requireNonNull(snapshot);

        var keys = policy.keysFor(snapshot);

        var presenceTtl = policy.presenceTtl(
                registeredHeartbeatIntervalSeconds
        );

        String value =
                WorkerPresenceRedisCodec.encode(snapshot);

        Long result = redis.execute(
                UPDATE_SCRIPT,

                List.of(
                        keys.presenceKey(),
                        keys.watermarkKey()
                ),

                value,

                Long.toString(presenceTtl.toMillis()),

                Long.toString(
                        policy.watermarkTtl().toMillis()
                )
        );

        if (result == null) {

            throw new IllegalStateException(
                    "Redis presence update returned no result"
            );
        }

        if (result == 1L) {
            return UpdateResult.ACCEPTED;
        }

        if (result == 0L) {
            return UpdateResult.DUPLICATE;
        }

        if (result == -1L) {
            return UpdateResult.STALE;
        }

        if (result == -2L) {
            return UpdateResult.CONFLICT;
        }

        if (result == -3L) {

            throw new IllegalStateException(
                    "Inconsistent Redis presence state"
            );
        }

        throw new IllegalStateException(
                "Unexpected Redis presence update result"
        );
    }

    public Optional<WorkerPresenceSnapshot> find(
            String workerId,
            UUID workerInstanceId
    ) {

        var keys = policy.keysFor(
                workerId,
                workerInstanceId
        );

        String value = redis.execute(
                READ_SCRIPT,

                List.of(
                        keys.presenceKey(),
                        keys.watermarkKey()
                )
        );

        if (value == null) {

            return Optional.empty();
        }

        var snapshot =
                WorkerPresenceRedisCodec.decode(value);

        if (!snapshot.targets(
                workerId,
                workerInstanceId
        )) {

            throw new IllegalStateException(
                    "Stored worker presence identity mismatch"
            );
        }

        return Optional.of(snapshot);
    }
}
