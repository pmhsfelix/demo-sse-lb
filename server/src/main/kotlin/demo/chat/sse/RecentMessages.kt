package demo.chat.sse

import demo.chat.ChatMessage
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

/**
 * Bounded in-memory window over the most recent messages seen by this node.
 *
 * When a node dies, all its clients reconnect to the surviving node(s) at roughly the same time,
 * each with a Last-Event-ID. Serving those replays from memory avoids a thundering herd on the database.
 */
class RecentMessages(private val capacity: Int) {
    private val lock = ReentrantLock()
    private val buffer = ArrayDeque<ChatMessage>(capacity)

    /** Highest id known to this node (also valid when the buffer is empty). */
    @Volatile
    var lastId: Long = 0
        private set

    fun reset(messages: List<ChatMessage>, lastKnownId: Long) = lock.withLock {
        buffer.clear()
        messages.takeLast(capacity).forEach(buffer::addLast)
        lastId = maxOf(lastKnownId, buffer.lastOrNull()?.id ?: 0)
    }

    fun add(message: ChatMessage) = lock.withLock {
        if (buffer.size == capacity) buffer.removeFirst()
        buffer.addLast(message)
        lastId = message.id
    }

    fun latest(n: Int): List<ChatMessage> = lock.withLock { buffer.takeLast(n) }

    /**
     * Messages after [afterId], or `null` if the window does not reach back that far
     * (the caller must then go to the backend).
     */
    fun after(afterId: Long): List<ChatMessage>? = lock.withLock {
        val first = buffer.firstOrNull()
        when {
            afterId >= lastId -> emptyList()
            first != null && afterId >= first.id - 1 -> buffer.filter { it.id > afterId }
            else -> null
        }
    }
}
