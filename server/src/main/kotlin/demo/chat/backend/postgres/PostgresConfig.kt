package demo.chat.backend.postgres

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import demo.chat.ChatProperties
import org.jdbi.v3.core.Jdbi
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

/**
 * Database wiring for the Postgres backend: a HikariCP pool for regular queries, wrapped by JDBI.
 * (The LISTEN connection is a dedicated one, opened by [PostgresChatBackend] outside the pool.)
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = ["chat.backend"], havingValue = "postgres", matchIfMissing = true)
class PostgresConfig {

    @Bean(destroyMethod = "close")
    fun chatDataSource(props: ChatProperties) = HikariDataSource(
        HikariConfig().apply {
            jdbcUrl = props.db.url
            username = props.db.username
            password = props.db.password
            maximumPoolSize = props.db.poolSize
            poolName = "chat-db-pool"
        }
    )

    @Bean
    fun jdbi(dataSource: HikariDataSource): Jdbi = Jdbi.create(dataSource)
}
