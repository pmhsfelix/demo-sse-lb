package demo.chat

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import tools.jackson.module.kotlin.jacksonObjectMapper
import tools.jackson.module.kotlin.readValue
import java.io.InputStream
import java.net.URI
import java.net.URLEncoder
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit

/**
 * End-to-end SSE scenario against a running deployment (by default the docker compose stack via nginx).
 *
 *   docker compose up -d --build
 *   cd server && ./gradlew loadTest -Dchat.clients=2000
 *
 * System properties: chat.baseUrl, chat.clients, chat.messages, chat.expectedNodes,
 * chat.reconnectFraction, chat.timeoutSeconds, chat.rampConcurrency.
 */
@Tag("load")
class SseLoadScenarioTest {

    private val baseUrl = System.getProperty("chat.baseUrl", "http://localhost:8080").trimEnd('/')
    private val clientCount = Integer.getInteger("chat.clients", 2000)
    private val messageCount = Integer.getInteger("chat.messages", 50)
    private val expectedNodes = Integer.getInteger("chat.expectedNodes", 2)
    private val reconnectFraction = System.getProperty("chat.reconnectFraction", "0.1").toDouble()
    private val timeout = Duration.ofSeconds(Integer.getInteger("chat.timeoutSeconds", 120).toLong())
    private val rampConcurrency = Integer.getInteger("chat.rampConcurrency", 200)

    private val json = jacksonObjectMapper()
    private val http = HttpClient.newBuilder()
        .version(HttpClient.Version.HTTP_1_1)
        .connectTimeout(Duration.ofSeconds(10))
        .executor(Executors.newVirtualThreadPerTaskExecutor())
        .build()

    /** Wall-clock (nanoTime) at which the POST for each message id returned. */
    private val postedAt = ConcurrentHashMap<Long, Long>()
    private val allClients = CopyOnWriteArrayList<TestSseClient>()

    @AfterEach
    fun closeAll() {
        allClients.forEach { it.close() }
    }

    @Test
    fun `thousands of clients spread over the nodes receive every message in order and resume after reconnecting`() {
        log("Target $baseUrl: $clientCount clients, $messageCount messages, expecting $expectedNodes node(s)")

        // ---- 1. connect
        val clients = connectAll((1..clientCount).map { "load-$it" to null })
        val byNode = clients.groupingBy { it.node }.eachCount().toSortedMap()
        log("Connected ${clients.size} clients; distribution by node: $byNode")
        assertThat(byNode.keys).describedAs("nodes serving SSE connections").hasSize(expectedNodes)

        // ---- 2. publish and check fan-out
        val phase1 = publish(messageCount, "phase-1")
        awaitDelivery(clients, phase1)
        clients.forEach { it.assertReceivedInOrder(phase1) }
        reportLatency("phase 1", clients, phase1)

        // ---- 3. drop some clients, publish while they are away, resume with Last-Event-ID
        val leaving = clients.shuffled().take((clientCount * reconnectFraction).toInt().coerceAtLeast(1))
        leaving.forEach { it.close() }
        log("Disconnected ${leaving.size} clients; publishing while they are away")
        val missed = publish(messageCount / 2 + 1, "phase-2")

        val resumed = connectAll(leaving.map { it.user to it.lastEventId })
        val previousNode = leaving.associate { it.user to it.node }
        val movedNodes = resumed.count { it.node != previousNode[it.user] }
        log("Resumed ${resumed.size} clients with Last-Event-ID; $movedNodes of them landed on a different node")

        val stayed = clients - leaving.toSet()
        awaitDelivery(resumed + stayed, missed)
        resumed.forEach { it.assertReceivedInOrder(missed) }
        stayed.forEach { it.assertReceivedInOrder(phase1 + missed) }
        if (expectedNodes > 1) {
            assertThat(movedNodes).describedAs("resumed clients that moved to another node").isPositive()
        }

        // ---- 4. node status
        repeat(expectedNodes * 2) {
            val status = http.send(get("/api/status"), HttpResponse.BodyHandlers.ofString())
            log("Status via LB: ${status.body()}")
        }
        log("Scenario passed")
    }

    // ------------------------------------------------------------------ steps

    private fun connectAll(specs: List<Pair<String, Long?>>): List<TestSseClient> {
        val ramp = Semaphore(rampConcurrency)
        val started = System.nanoTime()
        val clients = specs.map { (user, lastId) ->
            ramp.acquire()
            TestSseClient(user, lastId).also {
                allClients += it
                it.start { ramp.release() }
            }
        }
        clients.forEach {
            assertThat(it.hello.await(timeout.toSeconds(), TimeUnit.SECONDS))
                .describedAs("client ${it.user} got hello (error: ${it.error})").isTrue()
        }
        log("${clients.size} connections established in ${millisSince(started)}ms")
        return clients
    }

    private fun publish(count: Int, label: String): List<Long> {
        val servedBy = ConcurrentHashMap<String, Int>()
        val ids = Executors.newVirtualThreadPerTaskExecutor().use { pool ->
            (1..count).map { i ->
                pool.submit<Long> {
                    val body = json.writeValueAsString(mapOf("user" to "sender-${i % 5}", "text" to "$label message $i"))
                    val response = http.send(
                        HttpRequest.newBuilder(URI("$baseUrl/api/messages"))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(body))
                            .build(),
                        HttpResponse.BodyHandlers.ofString(),
                    )
                    assertThat(response.statusCode()).describedAs(response.body()).isEqualTo(201)
                    response.headers().firstValue("X-Served-By").ifPresent { servedBy.merge(it, 1, Int::plus) }
                    val id = (json.readValue<Map<String, Any>>(response.body())["id"] as Number).toLong()
                    postedAt[id] = System.nanoTime()
                    id
                }
            }.map { it.get() }
        }
        log("Published ${ids.size} $label messages; POSTs served by ${servedBy.toSortedMap()}")
        return ids.sorted()
    }

    private fun awaitDelivery(clients: Collection<TestSseClient>, ids: List<Long>) {
        val deadline = System.nanoTime() + timeout.toNanos()
        while (true) {
            val pending = clients.filter { !it.hasAll(ids) }
            if (pending.isEmpty()) return
            if (System.nanoTime() > deadline) {
                val sample = pending.take(5).joinToString { "${it.user}@${it.node} missing ${ids - it.receivedIds().toSet()}" }
                throw AssertionError("${pending.size} client(s) did not receive all messages, e.g. $sample")
            }
            Thread.sleep(100)
        }
    }

    private fun reportLatency(label: String, clients: List<TestSseClient>, ids: List<Long>) {
        val idSet = ids.toSet()
        val latencies = clients.flatMap { c ->
            c.received.filter { it.id in idSet }.map { (it.at - postedAt.getValue(it.id)).coerceAtLeast(0) / 1_000_000 }
        }.sorted()
        fun p(q: Double) = latencies[((latencies.size - 1) * q).toInt()]
        log("$label delivery latency after POST (${latencies.size} deliveries): p50=${p(0.5)}ms p99=${p(0.99)}ms max=${latencies.last()}ms")
    }

    // ------------------------------------------------------------------ SSE client

    data class Received(val id: Long, val at: Long)

    inner class TestSseClient(val user: String, private val resumeAfter: Long?) {
        val hello = CountDownLatch(1)
        val received = CopyOnWriteArrayList<Received>()
        @Volatile var node: String = "?"
        @Volatile var error: Throwable? = null
        @Volatile private var stream: InputStream? = null
        @Volatile private var closed = false

        val lastEventId: Long? get() = received.lastOrNull()?.id ?: resumeAfter

        fun receivedIds() = received.map { it.id }

        fun hasAll(ids: List<Long>): Boolean {
            val got = received.mapTo(HashSet()) { it.id }
            return ids.all { it in got }
        }

        /** Exactly [expected], in order, among the ids received after the history/backlog. */
        fun assertReceivedInOrder(expected: List<Long>) {
            val ids = receivedIds()
            assertThat(ids).describedAs("$user ids strictly increasing").isSortedAccordingTo(Comparator.naturalOrder())
            assertThat(ids).describedAs("$user has no duplicates").doesNotHaveDuplicates()
            assertThat(ids.filter { it in expected.toSet() }).describedAs("$user received all").isEqualTo(expected)
        }

        fun start(onSettled: () -> Unit) {
            Thread.ofVirtual().name("sse-test-$user").start {
                var settled = false
                val settle = { if (!settled) { settled = true; onSettled() } }
                try {
                    val builder = HttpRequest.newBuilder(
                        URI("$baseUrl/api/events?user=${URLEncoder.encode(user, Charsets.UTF_8)}")
                    ).header("Accept", "text/event-stream")
                    resumeAfter?.let { builder.header("Last-Event-ID", it.toString()) }
                    val response = http.send(builder.GET().build(), HttpResponse.BodyHandlers.ofInputStream())
                    check(response.statusCode() == 200) { "HTTP ${response.statusCode()}" }
                    stream = response.body()
                    readEvents(response.body()) { event, id, data ->
                        when (event) {
                            "hello" -> {
                                node = json.readValue<Map<String, Any?>>(data)["node"] as String
                                hello.countDown()
                                settle()
                            }
                            "message" -> received += Received(id!!.toLong(), System.nanoTime())
                        }
                    }
                } catch (e: Throwable) {
                    if (!closed) error = e
                } finally {
                    settle()
                }
            }
        }

        private fun readEvents(input: InputStream, onEvent: (String, String?, String) -> Unit) {
            var event = "message"
            var id: String? = null
            val data = StringBuilder()
            input.bufferedReader().forEachLine { line ->
                when {
                    line.isEmpty() -> {
                        if (data.isNotEmpty()) onEvent(event, id, data.toString())
                        event = "message"; id = null; data.setLength(0)
                    }
                    line.startsWith(":") -> Unit // heartbeat comment
                    line.startsWith("event:") -> event = line.substringAfter(':').trim()
                    line.startsWith("id:") -> id = line.substringAfter(':').trim()
                    line.startsWith("data:") -> {
                        if (data.isNotEmpty()) data.append('\n')
                        data.append(line.substringAfter(':').removePrefix(" "))
                    }
                }
            }
        }

        fun close() {
            closed = true
            runCatching { stream?.close() }
        }
    }

    // ------------------------------------------------------------------ utils

    private fun get(path: String) = HttpRequest.newBuilder(URI("$baseUrl$path")).GET().build()

    private fun millisSince(start: Long) = (System.nanoTime() - start) / 1_000_000

    private fun log(message: String) = println("[load-test] $message")
}
