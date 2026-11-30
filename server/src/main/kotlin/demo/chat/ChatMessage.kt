package demo.chat

import java.time.Instant

/**
 * A chat message as stored and distributed.
 *
 * [id] is globally ordered across all nodes; it is used as the SSE event id so a client
 * can resume from any node with `Last-Event-ID`.
 */
data class ChatMessage(
    val id: Long,
    val user: String,
    val text: String,
    /** The node that received the POST for this message. */
    val viaNode: String,
    val createdAt: Instant,
)

/** A message that was not yet published. */
data class NewMessage(
    val user: String,
    val text: String,
    val viaNode: String,
)
