package demo.chat.backend.postgres

import demo.chat.ChatMessage
import demo.chat.ChatProperties
import demo.chat.NewMessage
import demo.chat.backend.ChatBackend
import org.jdbi.v3.core.Handle
import org.jdbi.v3.core.Jdbi
import org.jdbi.v3.core.mapper.RowMapper
import org.postgresql.PGConnection
import org.slf4j.LoggerFactory
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.stereotype.Component
import java.sql.Connection
import java.sql.DriverManager
import java.time.Duration
import java.time.OffsetDateTime

/**
 * Postgres as both the message store and the pub/sub bus.
 *
 * Publishing: in a single transaction
 *  1. take a transaction-scoped advisory lock, so ids are assigned in commit order
 *     (without it, id 11 could become visible before id 10 and "after id X" queries would skip 10);
 *  2. insert the row;
 *  3. `pg_notify` the channel, delivered to listeners only if the transaction commits.
 *
 * Subscribing: one dedicated (non-pooled) connection per node runs `LISTEN` on a virtual thread.
 * Notifications are only a wake-up signal: the subscriber always reads `id > lastDelivered`
 * from the table. That makes missed notifications, reconnects and batching all the same code path,
 * and also avoids the 8000-byte NOTIFY payload limit.
 */
@Component
@ConditionalOnProperty(name = ["chat.backend"], havingValue = "postgres", matchIfMissing = true)
class PostgresChatBackend(
    private val jdbi: Jdbi,
    private val props: ChatProperties,
) : ChatBackend {

    override val name = "postgres"

    override fun publish(message: NewMessage): ChatMessage =
        jdbi.inTransaction<ChatMessage, RuntimeException> { handle ->
            // Serialize publishers so ids become visible in id order: without this, a transaction holding
            // id 10 can commit after one holding id 11, and every "id > X" reader (the subscriber, and
            // clients resuming with Last-Event-ID) would skip message 10 forever.
            // Must be taken *before* the insert, i.e. before nextval() hands out the id.
            // Transaction-scoped: released automatically on commit or rollback, never leaks on a pooled
            // connection. See "Why pg_advisory_xact_lock" in the README.
            handle.selectOne("select 1 from pg_advisory_xact_lock(?)", PUBLISH_LOCK_KEY)
            val saved = handle.createQuery(
                """
                insert into chat_message (author, text, via_node)
                values (:author, :text, :viaNode)
                returning $COLUMNS
                """.trimIndent()
            )
                .bind("author", message.user)
                .bind("text", message.text)
                .bind("viaNode", message.viaNode)
                .map(ROW_MAPPER)
                .one()
            handle.selectOne("select 1 from pg_notify(?, ?)", CHANNEL, saved.id.toString())
            saved
        }

    override fun readAfter(afterId: Long, limit: Int): List<ChatMessage> =
        jdbi.withHandle<List<ChatMessage>, RuntimeException> { handle ->
            handle.createQuery("select $COLUMNS from chat_message where id > :afterId order by id limit :limit")
                .bind("afterId", afterId)
                .bind("limit", limit)
                .map(ROW_MAPPER)
                .list()
        }

    override fun latest(limit: Int): List<ChatMessage> =
        jdbi.withHandle<List<ChatMessage>, RuntimeException> { handle ->
            handle.createQuery("select $COLUMNS from chat_message order by id desc limit :limit")
                .bind("limit", limit)
                .map(ROW_MAPPER)
                .list()
        }.asReversed()

    override fun subscribe(afterId: Long, listener: (ChatMessage) -> Unit): ChatBackend.Subscription {
        val subscription = ListenerLoop(afterId, listener)
        Thread.ofVirtual().name("pg-listener").start(subscription)
        return subscription
    }

    /** Runs a single-row `select 1 from fn(...)`, used for the void functions `pg_advisory_xact_lock` and `pg_notify`. */
    private fun Handle.selectOne(sql: String, vararg args: Any) {
        select(sql, *args).mapTo(Int::class.java).one()
    }

    private inner class ListenerLoop(
        @Volatile private var lastDelivered: Long,
        private val listener: (ChatMessage) -> Unit,
    ) : ChatBackend.Subscription, Runnable {

        @Volatile private var running = true
        @Volatile private var connection: Connection? = null

        override fun run() {
            log.info("Subscriber starting: LISTEN {} after message #{}", CHANNEL, lastDelivered)
            var backoff = INITIAL_BACKOFF
            while (running) {
                try {
                    // A dedicated connection, outside the pool: LISTEN state belongs to the session.
                    DriverManager.getConnection(props.db.url, props.db.username, props.db.password).use { conn ->
                        connection = conn
                        conn.createStatement().use { it.execute("LISTEN $CHANNEL") }
                        log.info("Subscriber connected to Postgres, listening on channel '{}'", CHANNEL)
                        backoff = INITIAL_BACKOFF
                        // Anything published while we were (re)connecting.
                        catchUp("connect")
                        val pg = conn.unwrap(PGConnection::class.java)
                        while (running) {
                            val notifications = pg.getNotifications(POLL_TIMEOUT.toMillis().toInt())
                            if (!notifications.isNullOrEmpty()) {
                                log.debug(
                                    "Got {} notification(s), latest for message #{}",
                                    notifications.size, notifications.last().parameter,
                                )
                                catchUp("notify")
                            } else {
                                // Safety net: also poll on timeout (cheap, indexed by primary key).
                                catchUp("poll")
                            }
                        }
                    }
                } catch (e: Exception) {
                    if (!running) break
                    log.warn("Subscriber lost its Postgres connection ({}); retrying in {}", e.message, backoff)
                    try {
                        Thread.sleep(backoff)
                    } catch (_: InterruptedException) {
                        break
                    }
                    backoff = minOf(backoff.multipliedBy(2), MAX_BACKOFF)
                } finally {
                    connection = null
                }
            }
            log.info("Subscriber stopped at message #{}", lastDelivered)
        }

        private fun catchUp(reason: String) {
            while (true) {
                val batch = readAfter(lastDelivered, CATCH_UP_BATCH)
                if (batch.isEmpty()) return
                log.debug("Delivering {} message(s) #{}..#{} ({})", batch.size, batch.first().id, batch.last().id, reason)
                for (message in batch) {
                    try {
                        listener(message)
                    } catch (e: Exception) {
                        log.error("Listener failed for message #{}", message.id, e)
                    }
                    lastDelivered = message.id
                }
                if (batch.size < CATCH_UP_BATCH) return
            }
        }

        override fun close() {
            running = false
            runCatching { connection?.close() }
        }
    }

    companion object {
        private val log = LoggerFactory.getLogger(PostgresChatBackend::class.java)
        const val CHANNEL = "chat_messages"
        private const val COLUMNS = "id, author, text, via_node, created_at"
        /**
         * Advisory lock key for publishing. Any constant works; it only needs to be unique among the
         * advisory locks used against this database (they share one 64-bit key space per database).
         */
        private const val PUBLISH_LOCK_KEY = 0x5E_C4A7L
        private const val CATCH_UP_BATCH = 500
        private val POLL_TIMEOUT = Duration.ofSeconds(5)
        private val INITIAL_BACKOFF = Duration.ofMillis(500)
        private val MAX_BACKOFF = Duration.ofSeconds(10)

        private val ROW_MAPPER = RowMapper { rs, _ ->
            ChatMessage(
                id = rs.getLong("id"),
                user = rs.getString("author"),
                text = rs.getString("text"),
                viaNode = rs.getString("via_node"),
                createdAt = rs.getObject("created_at", OffsetDateTime::class.java).toInstant(),
            )
        }
    }
}
