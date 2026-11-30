package demo.chat.sse

import demo.chat.ChatMessage
import demo.chat.ChatProperties
import demo.chat.backend.ChatBackend
import org.slf4j.LoggerFactory
import org.springframework.context.SmartLifecycle
import org.springframework.stereotype.Component
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter
import java.time.Duration
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

/**
 * The per-node fan-out point: one backend subscription in, N [SseConnection]s out.
 *
 * The hub owns what is node-wide (the connection registry, the recent-messages window used for
 * replay, heartbeats and counters). Everything about a single client lives in [SseConnection].
 */
@Component
class ChatHub(
    private val backend: ChatBackend,
    private val props: ChatProperties,
) : SmartLifecycle {

    private val connections = ConcurrentHashMap<String, SseConnection>()
    private val recent = RecentMessages(props.recentBufferSize)
    private val connectionSeq = AtomicLong()
    private val received = AtomicLong()
    private val delivered = AtomicLong()
    private val slowDisconnects = AtomicLong()
    private val startedAt = Instant.now()

    private val connectionSettings = SseConnection.Settings(
        nodeId = props.nodeId,
        maxAge = props.sse.maxConnectionAge,
        retry = props.sse.retry,
        queueCapacity = props.sse.clientQueueCapacity,
    )

    private val connectionListener = object : SseConnection.Listener {
        override fun onSent(connection: SseConnection, message: ChatMessage) {
            delivered.incrementAndGet()
        }

        override fun onClosed(connection: SseConnection, reason: String, connectedFor: Duration, messagesSent: Long) {
            connections.remove(connection.id)
            log.info(
                "Client {} disconnected after {}s, {} message(s) sent: {}; {} client(s) on this node",
                connection.id, connectedFor.toSeconds(), messagesSent, reason, connections.size,
            )
        }
    }

    private val scheduler = Executors.newSingleThreadScheduledExecutor(
        Thread.ofPlatform().name("hub-scheduler").daemon().factory()
    )

    @Volatile private var subscription: ChatBackend.Subscription? = null
    @Volatile private var running = false

    // ---------------------------------------------------------------- lifecycle

    // Subscribe while the context is being built, i.e. before the web server accepts connections.
    init {
        val initial = backend.latest(props.recentBufferSize)
        val lastId = initial.lastOrNull()?.id ?: 0
        recent.reset(initial, lastId)
        subscription = backend.subscribe(lastId, ::onMessage)
        log.info(
            "Hub ready on node '{}' with backend '{}': {} recent message(s) loaded, last message #{}",
            props.nodeId, backend.name, initial.size, lastId,
        )
    }

    override fun start() {
        scheduler.scheduleAtFixedRate(::heartbeat, props.sse.heartbeatInterval)
        scheduler.scheduleAtFixedRate(::logStats, props.sse.statsInterval)
        running = true
    }

    /**
     * Default phase: stops *before* the web server's graceful shutdown, so SSE streams are closed
     * right away and clients reconnect to another node instead of waiting for the shutdown timeout.
     */
    override fun stop() {
        running = false
        log.info("Hub stopping: closing {} client connection(s)", connections.size)
        subscription?.close()
        scheduler.shutdownNow()
        connections.values.forEach { it.close("node shutting down") }
    }

    override fun isRunning() = running

    // ---------------------------------------------------------------- connections

    fun connect(user: String?, lastEventId: Long?): SseEmitter {
        val id = "${props.nodeId}#${connectionSeq.incrementAndGet()}"
        val connection = SseConnection(
            id = id,
            settings = connectionSettings,
            hello = HelloEvent(
                node = props.nodeId,
                clientId = id,
                user = user,
                resumingAfter = lastEventId,
                clientsOnNode = connections.size + 1,
                backend = backend.name,
            ),
            backlog = { backlog(lastEventId) },
            resumeAfter = lastEventId,
            listener = connectionListener,
        )
        // Register before opening: from here on every published message is queued for this client,
        // and the backlog (computed afterwards by the connection) covers everything before.
        connections[id] = connection
        log.info(
            "Client {} connected (user={}, Last-Event-ID={}); {} client(s) on this node",
            id, user ?: "-", lastEventId ?: "-", connections.size,
        )
        return connection.open()
    }

    /** What a new connection must receive before live messages: recent history, or a Last-Event-ID replay. */
    private fun backlog(lastEventId: Long?): List<ChatMessage> {
        if (lastEventId == null) {
            return recent.latest(props.historySize)
                .also { log.debug("Sending {} history message(s) to new client", it.size) }
        }
        recent.after(lastEventId)?.let {
            log.info("Resuming after #{}: replaying {} message(s) from memory", lastEventId, it.size)
            return it
        }
        val replay = buildList {
            var cursor: Long = lastEventId
            while (true) {
                val page = backend.readAfter(cursor, REPLAY_PAGE)
                addAll(page)
                if (page.size < REPLAY_PAGE) break
                cursor = page.last().id
            }
        }
        log.info("Resuming after #{}: replaying {} message(s) from {}", lastEventId, replay.size, backend.name)
        return replay
    }

    // ---------------------------------------------------------------- fan-out

    /** Called by the backend subscription, in id order, on a single thread. */
    private fun onMessage(message: ChatMessage) {
        received.incrementAndGet()
        recent.add(message)
        log.debug("Fan-out #{} (via {}) to {} client(s)", message.id, message.viaNode, connections.size)
        for (connection in connections.values) {
            if (!connection.offer(message)) {
                slowDisconnects.incrementAndGet()
                log.warn(
                    "Client {} has {} messages queued; disconnecting it so it resumes via Last-Event-ID",
                    connection.id, props.sse.clientQueueCapacity,
                )
                connection.close("too slow")
            }
        }
    }

    private fun heartbeat() {
        connections.values.forEach(SseConnection::heartbeat)
    }

    private fun logStats() {
        log.info(
            "Stats: {} client(s), {} message(s) received from {}, {} event(s) delivered, {} slow disconnect(s), last message #{}",
            connections.size, received.get(), backend.name, delivered.get(), slowDisconnects.get(), recent.lastId,
        )
    }

    fun status() = mapOf(
        "node" to props.nodeId,
        "backend" to backend.name,
        "connectedClients" to connections.size,
        "lastMessageId" to recent.lastId,
        "messagesReceived" to received.get(),
        "eventsDelivered" to delivered.get(),
        "slowDisconnects" to slowDisconnects.get(),
        "startedAt" to startedAt,
    )

    // ---------------------------------------------------------------- helpers

    private fun ScheduledExecutorService.scheduleAtFixedRate(task: () -> Unit, every: Duration) =
        scheduleAtFixedRate({
            try {
                task()
            } catch (e: Exception) {
                log.error("Scheduled task failed", e)
            }
        }, every.toMillis(), every.toMillis(), TimeUnit.MILLISECONDS)

    companion object {
        private val log = LoggerFactory.getLogger(ChatHub::class.java)
        private const val REPLAY_PAGE = 1_000
    }
}
