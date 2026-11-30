package demo.chat.web

import demo.chat.ChatMessage
import demo.chat.ChatProperties
import demo.chat.NewMessage
import demo.chat.backend.ChatBackend
import demo.chat.sse.ChatHub
import jakarta.servlet.http.HttpServletResponse
import org.slf4j.LoggerFactory
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestHeader
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.ResponseStatus
import org.springframework.web.bind.annotation.RestController
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter

@RestController
@RequestMapping("/api")
class ChatController(
    private val hub: ChatHub,
    private val backend: ChatBackend,
    private val props: ChatProperties,
) {
    /**
     * The SSE stream. `Last-Event-ID` is sent automatically by browsers on reconnect;
     * the `lastEventId` query parameter allows resuming a brand new EventSource.
     */
    @GetMapping("/events", produces = [MediaType.TEXT_EVENT_STREAM_VALUE])
    fun events(
        @RequestParam(required = false) user: String?,
        @RequestHeader("Last-Event-ID", required = false) lastEventIdHeader: String?,
        @RequestParam("lastEventId", required = false) lastEventIdParam: String?,
        response: HttpServletResponse,
    ): SseEmitter {
        // Tell nginx not to buffer this response (belt and braces with proxy_buffering off).
        response.setHeader("X-Accel-Buffering", "no")
        response.setHeader("Cache-Control", "no-cache")
        val lastEventId = (lastEventIdHeader ?: lastEventIdParam)?.trim()?.toLongOrNull()
        return hub.connect(user?.take(props.maxUserLength), lastEventId)
    }

    @PostMapping("/messages")
    @ResponseStatus(HttpStatus.CREATED)
    fun post(@RequestBody body: PostMessageInputModel): ChatMessage {
        val user = body.user?.trim().orEmpty()
        val text = body.text?.trim().orEmpty()
        require(user.isNotEmpty() && user.length <= props.maxUserLength) {
            "user must have 1..${props.maxUserLength} characters"
        }
        require(text.isNotEmpty() && text.length <= props.maxTextLength) {
            "text must have 1..${props.maxTextLength} characters"
        }
        val message = backend.publish(NewMessage(user, text, props.nodeId))
        log.info("Published message #{} from '{}' ({} chars)", message.id, user, text.length)
        return message
    }

    /** Plain JSON history, e.g. for an initial page load. */
    @GetMapping("/messages")
    fun messages(
        @RequestParam(required = false) after: Long?,
        @RequestParam(defaultValue = "50") limit: Int,
    ): List<ChatMessage> {
        val n = limit.coerceIn(1, 500)
        return if (after == null) backend.latest(n) else backend.readAfter(after, n)
    }

    @GetMapping("/status")
    fun status() = hub.status()

    companion object {
        private val log = LoggerFactory.getLogger(ChatController::class.java)
    }
}
