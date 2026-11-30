package demo.chat.web

import org.slf4j.LoggerFactory
import org.jdbi.v3.core.JdbiException
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.RestControllerAdvice

@RestControllerAdvice
class ErrorHandling {
    @ExceptionHandler(IllegalArgumentException::class)
    fun badRequest(e: IllegalArgumentException) =
        ResponseEntity.status(HttpStatus.BAD_REQUEST).body(mapOf("error" to e.message))

    @ExceptionHandler(JdbiException::class)
    fun backendDown(e: JdbiException): ResponseEntity<Map<String, String?>> {
        log.error("Backend unavailable: {}", generateSequence<Throwable>(e) { it.cause }.last().message)
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(mapOf("error" to "backend unavailable"))
    }

    companion object {
        private val log = LoggerFactory.getLogger(ErrorHandling::class.java)
    }
}
