import { createRequire } from "node:module";
import { resolve } from "node:path";
import { createHash } from "node:crypto";
import { performance } from "node:perf_hooks";

const requireModule = createRequire(
    resolve("frontend/package.json")
);

const { Client } = requireModule("@stomp/stompjs");

function require(condition, message) {
    if (!condition) {
        throw new Error(message);
    }
}

const sleep = ms => new Promise(
    resolve => setTimeout(resolve, ms)
);

const input = [];

for await (const chunk of process.stdin) {
    input.push(chunk);
}

const { token } = JSON.parse(
    Buffer.concat(input).toString("utf8")
);

require(
    typeof token === "string" && token.length > 0,
    "Administrator token missing"
);

require(
    typeof WebSocket === "function",
    "Native Node WebSocket unavailable"
);

async function runProfile(size) {

    const sessions = [];
    const errors = [];
    let closing = false;

    const started = performance.now();

    try {

        const connections = Array.from(
            { length: size },
            (_, index) => new Promise(
                (resolve, reject) => {

                    const session = {
                        index,
                        messages: 0,
                        payloads: new Set(),
                        connectMilliseconds: null,
                    };

                    const connectionStarted =
                        performance.now();

                    const client = new Client({
                        brokerURL:
                            "ws://127.0.0.1:18093/ws/operations",

                        connectHeaders: {
                            Authorization: `Bearer ${token}`,
                        },

                        reconnectDelay: 0,
                        connectionTimeout: 10000,
                        heartbeatIncoming: 0,
                        heartbeatOutgoing: 0,

                        debug: () => {},
                    });

                    session.client = client;
                    sessions.push(session);

                    const timeout = setTimeout(
                        () => reject(
                            new Error("Connection timeout")
                        ),
                        12000
                    );

                    client.onConnect = frame => {

                        console.error(JSON.stringify({
                            diagnostic: "STOMP_CONNECTED",
                            session: index,
                            heartbeat: frame.headers["heart-beat"],
                            version: frame.headers.version
                        }));

                        clearTimeout(timeout);

                        session.connectMilliseconds =
                            performance.now() - connectionStarted;

                        try {

                            client.subscribe(
                                "/topic/operations",
                                message => {

                                    try {

                                        const payload =
                                            JSON.parse(message.body);

                                        require(
                                            payload !== null &&
                                            typeof payload === "object" &&
                                            !Array.isArray(payload),
                                            "Invalid notification payload"
                                        );

                                        require(
                                            message.headers.destination ===
                                                "/topic/operations",
                                            "Unexpected destination"
                                        );

                                        const digest = createHash("sha256")
                                            .update(message.body)
                                            .digest("hex");

                                        session.messages++;
                                        session.payloads.add(digest);

                                    } catch {

                                        errors.push(
                                            `Session ${index}: invalid message`
                                        );
                                    }
                                },
                                { id: "operations", ack: "auto" }
                            );

                            resolve();

                        } catch {

                            reject(
                                new Error("Subscription failed")
                            );
                        }
                    };

                    client.onStompError = frame => {

                        console.error(JSON.stringify({
                            diagnostic: "STOMP_ERROR",
                            session: index,
                            message: String(
                                frame.headers.message || ""
                            ).replace(
                                /Bearer\\s+[^\\s]+/gi,
                                "[REDACTED]"
                            ).slice(0, 200)
                        }));

                        clearTimeout(timeout);

                        errors.push(
                            `Session ${index}: STOMP error`
                        );

                        reject(new Error("STOMP error"));
                    };

                    client.onWebSocketError = event => {

                        console.error(JSON.stringify({
                            diagnostic: "WEBSOCKET_ERROR",
                            session: index,
                            type: event.type
                        }));

                        clearTimeout(timeout);

                        errors.push(
                            `Session ${index}: WebSocket error`
                        );

                        reject(new Error("WebSocket error"));
                    };

                    client.onWebSocketClose = event => {

                        console.error(JSON.stringify({
                            diagnostic: "WEBSOCKET_CLOSE_DIAGNOSTIC",
                            session: index,
                            code: event.code,
                            reason: String(
                                event.reason || ""
                            ).replace(
                                /Bearer\\s+[^\\s]+/gi,
                                "[REDACTED]"
                            ).slice(0, 200),
                            wasClean: event.wasClean,
                            intentional: closing
                        }));

                        if (!closing) {

                            clearTimeout(timeout);

                            errors.push(
                                `Session ${index}: unexpected disconnect`
                            );

                            reject(
                                new Error("Unexpected disconnect")
                            );
                        }
                    };

                    client.activate();
                }
            )
        );

        await Promise.all(connections);

        console.error(
            `[PASS] ${size} authenticated STOMP sessions connected`
        );

        // Observe live worker heartbeat notifications.
        await sleep(30000);

        require(
            sessions.every(
                session => session.client.connected
            ),
            "A session disconnected during observation"
        );

        require(
            errors.length === 0,
            errors.join("; ")
        );

        require(
            sessions.every(
                session => session.messages > 0
            ),
            "One or more sessions received no notifications"
        );

        const commonPayloads = [
            ...sessions[0].payloads
        ].filter(
            digest => sessions.every(
                session => session.payloads.has(digest)
            )
        );

        require(
            commonPayloads.length > 0,
            "No common broadcast reached every subscriber"
        );

        const latencies = sessions.map(
            session => session.connectMilliseconds
        ).sort((a, b) => a - b);

        const percentile = p => latencies[
            Math.max(
                0,
                Math.ceil(latencies.length * p / 100) - 1
            )
        ];

        const result = {
            requestedSessions: size,
            connectedSessions: size,
            subscribedSessions: size,
            observationSeconds: 30,
            successfulSessions: sessions.length,
            sessionsReceivingMessages:
                sessions.filter(
                    session => session.messages > 0
                ).length,
            totalMessages: sessions.reduce(
                (sum, session) => sum + session.messages,
                0
            ),
            commonDistinctPayloads:
                commonPayloads.length,
            connectionP50Milliseconds:
                Number(percentile(50).toFixed(3)),
            connectionP95Milliseconds:
                Number(percentile(95).toFixed(3)),
            connectionP99Milliseconds:
                Number(percentile(99).toFixed(3)),
            connectionMaximumMilliseconds:
                Number(Math.max(...latencies).toFixed(3)),
            elapsedSeconds:
                Number(
                    ((performance.now() - started) / 1000)
                        .toFixed(3)
                ),
            errors: errors.length,
            passed: true,
        };

        console.error(
            `[PASS] ${size} sessions: ` +
            `${result.totalMessages} messages received`
        );

        return result;

    } finally {

        closing = true;

        await Promise.allSettled(
            sessions.map(
                session => session.client.deactivate({
                    force: true,
                })
            )
        );
    }
}

try {

    const profiles = [];

    for (const size of [5, 10, 20]) {
        profiles.push(await runProfile(size));
    }

    console.log(JSON.stringify({
        passed: true,
        authenticatedPrincipals: 1,
        endpoint: "/ws/operations",
        destination: "/topic/operations",
        profiles,
    }, null, 2));

} catch (error) {

    console.error("[FAIL]", error.message);
    process.exitCode = 1;
}
