package demo.chat.backend

import demo.chat.ChatMessage
import demo.chat.NewMessage

/**
 * The external system that makes all nodes share the same chat room.
 *
 * Contract every implementation must honour:
 *  - ids are positive and strictly increasing in the order messages become visible to
 *    [subscribe] and [readAfter] (so "after id X" is always a complete answer);
 *  - [subscribe] delivers every message with id > afterId exactly once, in id order,
 *    on a single thread, surviving temporary connection loss to the external system.
 *
 * A node holds exactly one subscription, regardless of how many SSE clients it serves.
 */
interface ChatBackend {
    /** Short name for logs and the status endpoint, e.g. "postgres". */
    val name: String

    fun publish(message: NewMessage): ChatMessage

    /** Messages with id > [afterId], oldest first, at most [limit]. */
    fun readAfter(afterId: Long, limit: Int): List<ChatMessage>

    /** The [limit] most recent messages, oldest first. */
    fun latest(limit: Int): List<ChatMessage>

    fun subscribe(afterId: Long, listener: (ChatMessage) -> Unit): Subscription

    interface Subscription : AutoCloseable
}
