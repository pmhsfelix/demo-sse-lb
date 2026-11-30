package demo.chat.sse

import java.time.Instant

/**
 * Payload of the `hello` event, the first event on every SSE stream.
 * It tells the client (and anyone watching the demo) which node it landed on.
 */
data class HelloEvent(
    /** The node serving this stream, e.g. `node-a`. */
    val node: String,
    /** This connection's id, e.g. `node-a#42`; also used in the node's logs. */
    val clientId: String,
    /** The `user` query parameter, if any. */
    val user: String?,
    /** The Last-Event-ID the client resumed from, or `null` for a fresh connection. */
    val resumingAfter: Long?,
    /** Connections on this node, including this one, when it connected. */
    val clientsOnNode: Int,
    /** The pub/sub backend in use, e.g. `postgres`. */
    val backend: String,
    val serverTime: Instant = Instant.now(),
)
