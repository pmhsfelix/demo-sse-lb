package demo.chat

import org.springframework.boot.context.properties.ConfigurationProperties
import java.time.Duration

/**
 * All the knobs of the demo, under the `chat.` prefix (see application.yml).
 */
@ConfigurationProperties("chat")
data class ChatProperties(
    /** Human-friendly identity of this node (e.g. `node-a`). Shows up in logs, headers and events. */
    val nodeId: String,
    /** Which pub/sub backend to use. Only `postgres` for now. */
    val backend: String = "postgres",
    /** Messages sent to a new client that does not provide a Last-Event-ID. */
    val historySize: Int = 50,
    /** Recent messages kept in memory so reconnect storms do not hit the database. */
    val recentBufferSize: Int = 5_000,
    val maxUserLength: Int = 40,
    val maxTextLength: Int = 2_000,
    val sse: Sse = Sse(),
    val db: Db = Db(),
) {
    data class Db(
        val url: String = "jdbc:postgresql://localhost:5432/chat",
        val username: String = "chat",
        val password: String = "chat",
        val poolSize: Int = 20,
    )

    data class Sse(
        /** Connections are closed after this age (plus jitter) so clients rebalance across nodes. */
        val maxConnectionAge: Duration = Duration.ofMinutes(10),
        /** Interval between SSE comment heartbeats; keeps proxies happy and detects dead clients. */
        val heartbeatInterval: Duration = Duration.ofSeconds(15),
        /** Reconnect delay suggested to browsers via the SSE `retry:` field (jittered up to 2x). */
        val retry: Duration = Duration.ofSeconds(2),
        /** Per-client outbound queue; a client that falls this far behind is disconnected. */
        val clientQueueCapacity: Int = 1_000,
        val statsInterval: Duration = Duration.ofSeconds(30),
    )
}
