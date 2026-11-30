package demo.chat.web

import demo.chat.ChatProperties
import jakarta.servlet.FilterChain
import jakarta.servlet.http.HttpServletRequest
import jakarta.servlet.http.HttpServletResponse
import org.slf4j.LoggerFactory
import org.slf4j.MDC
import org.slf4j.event.Level
import org.springframework.stereotype.Component
import org.springframework.web.filter.OncePerRequestFilter

/**
 * Stamps every response with the node that served it (`X-Served-By`) and logs each
 * non-streaming request. SSE connects/disconnects are logged by the hub instead.
 */
@Component
class NodeIdentityFilter(private val props: ChatProperties) : OncePerRequestFilter() {

    override fun doFilterInternal(request: HttpServletRequest, response: HttpServletResponse, chain: FilterChain) {
        val requestId = request.getHeader("X-Request-ID") ?: "-"
        MDC.put("req", requestId)
        response.setHeader("X-Served-By", props.nodeId)
        val start = System.nanoTime()
        try {
            chain.doFilter(request, response)
        } finally {
            if (!request.isAsyncStarted) {
                // The docker healthcheck polls /api/status every few seconds: keep it out of INFO.
                val level = if (request.requestURI == "/api/status") Level.DEBUG else Level.INFO
                log.atLevel(level).log(
                    "{} {} -> {} in {}ms (from {})",
                    request.method, request.requestURI, response.status,
                    (System.nanoTime() - start) / 1_000_000, request.getHeader("X-Forwarded-For") ?: request.remoteAddr,
                )
            }
            MDC.remove("req")
        }
    }

    companion object {
        private val log = LoggerFactory.getLogger("demo.chat.http")
    }
}
