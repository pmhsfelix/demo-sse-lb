package demo.chat.sse

import java.time.Duration
import java.util.concurrent.ThreadLocalRandom

/** This duration plus a random 0..[fraction] extra, to avoid synchronized reconnect storms. */
internal fun Duration.jittered(fraction: Double): Duration =
    plusMillis((toMillis() * fraction * ThreadLocalRandom.current().nextDouble()).toLong())
