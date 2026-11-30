package demo.chat.sse

import demo.chat.ChatMessage
import org.slf4j.MDC
import org.springframework.http.MediaType
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter
import java.time.Duration
import java.time.Instant
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.atomic.AtomicBoolean

/**
 * One SSE client connected to this node.
 *
 * It owns the [SseEmitter], a bounded outbound queue and a virtual thread that does all the writing.
 * The servlet request thread is released as soon as the controller returns the emitter, and a slow
 * client only ever blocks its own (cheap) writer thread, never the fan-out or the other clients.
 *
 * The writer first sends a `hello` event, then the [backlog] (history or Last-Event-ID replay),
 * then whatever is queued. Messages already sent are skipped by id, so the connection can be
 * registered for fan-out *before* the backlog is computed without losing or duplicating anything.
 *
 * Threading rule: only the writer thread touches the emitter (`send` and `complete`). Spring's
 * `complete()` takes the same lock as `send()`, and a `send()` to a client that stopped reading blocks
 * while holding it. So [close], which may run on the fan-out thread, a container thread or the shutdown
 * hook, never calls the emitter: it sets a flag and queues a [Outgoing.Close], and the writer ends the stream.
 */
class SseConnection(
    val id: String,
    private val settings: Settings,
    private val hello: HelloEvent,
    private val backlog: () -> List<ChatMessage>,
    resumeAfter: Long?,
    private val listener: Listener,
) {
    data class Settings(
        val nodeId: String,
        val maxAge: Duration,
        val retry: Duration,
        val queueCapacity: Int,
    )

    /** How the connection reports back to its owner. [onSent] runs on the writer, [onClosed] on the closing thread. */
    interface Listener {
        fun onSent(connection: SseConnection, message: ChatMessage)
        fun onClosed(connection: SseConnection, reason: String, connectedFor: Duration, messagesSent: Long)
    }

    private sealed interface Outgoing {
        data class Message(val message: ChatMessage) : Outgoing
        data object Heartbeat : Outgoing
        /** Wakes a writer waiting on an empty queue; see [close]. */
        data object Close : Outgoing
    }

    private val emitter = SseEmitter(settings.maxAge.jittered(0.2).toMillis())
    private val queue = ArrayBlockingQueue<Outgoing>(settings.queueCapacity)
    private val closed = AtomicBoolean(false)
    private val connectedAt = Instant.now()
    private var lastSentId = resumeAfter ?: 0 // writer thread only
    @Volatile private var messagesSent = 0L

    /** Starts streaming; the returned emitter is what the controller hands back to Spring MVC. */
    fun open(): SseEmitter {
        emitter.onCompletion { close("completed") }
        emitter.onTimeout { close("max connection age reached, client should reconnect") }
        emitter.onError { close("error: ${it.javaClass.simpleName}: ${it.message}") }
        Thread.ofVirtual().name("sse-$id").start(::writeLoop)
        return emitter
    }

    /** Non-blocking. `false` means the client is too far behind and should be closed. */
    fun offer(message: ChatMessage): Boolean = closed.get() || queue.offer(Outgoing.Message(message))

    /** Best effort: a client with a full queue gets no heartbeat, it is busy anyway. */
    fun heartbeat() {
        queue.offer(Outgoing.Heartbeat)
    }

    /**
     * Never blocks, may be called on any thread, any number of times; only the first call counts.
     * The listener is notified right away (so the hub stops fanning out to this connection);
     * the writer thread completes the emitter.
     *
     * If the queue is full, [Outgoing.Close] is not queued, and that is fine: a non-empty queue means
     * the writer is not waiting in `take()`, so it will check [closed] after its current item and stop.
     * The flag is set before the offer, so the writer cannot miss both.
     */
    fun close(reason: String) {
        if (!closed.compareAndSet(false, true)) return
        queue.offer(Outgoing.Close)
        listener.onClosed(this, reason, Duration.between(connectedAt, Instant.now()), messagesSent)
    }

    private fun writeLoop() {
        MDC.put("client", id)
        try {
            emitter.send(
                SseEmitter.event()
                    .name("hello")
                    .reconnectTime(settings.retry.jittered(1.0).toMillis())
                    .data(hello, MediaType.APPLICATION_JSON)
            )
            if (!closed.get()) backlog().forEach(::send)
            while (!closed.get()) {
                when (val item = queue.take()) {
                    is Outgoing.Message -> send(item.message)
                    Outgoing.Heartbeat -> emitter.send(SseEmitter.event().comment("heartbeat from ${settings.nodeId}"))
                    Outgoing.Close -> break
                }
            }
        } catch (_: InterruptedException) {
            close("writer interrupted")
        } catch (e: Exception) {
            close("write failed: ${e.javaClass.simpleName}: ${e.message}")
        } finally {
            // The only place the stream is ended. A no-op if Tomcat already finished the request.
            runCatching { emitter.complete() }
            MDC.remove("client")
        }
    }

    private fun send(message: ChatMessage) {
        if (message.id <= lastSentId) return
        emitter.send(
            SseEmitter.event()
                .id(message.id.toString())
                .name("message")
                .data(message, MediaType.APPLICATION_JSON)
        )
        lastSentId = message.id
        messagesSent++
        listener.onSent(this, message)
    }
}
