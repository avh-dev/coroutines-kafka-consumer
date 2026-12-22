package avh.ckc.demo.config

import com.fasterxml.jackson.databind.ObjectMapper
import dev.avh.threadstats.spring.ThreadStatsEndpoint
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation
import org.springframework.boot.actuate.endpoint.annotation.Selector
import org.springframework.boot.actuate.endpoint.web.WebEndpointResponse
import org.springframework.boot.actuate.endpoint.web.annotation.EndpointWebExtension
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.stereotype.Component
import org.springframework.util.MimeTypeUtils

@Component
@ConditionalOnProperty(prefix = "thread-stats", name = ["enabled"], havingValue = "true", matchIfMissing = true)
@EndpointWebExtension(endpoint = ThreadStatsEndpoint::class)
class ThreadStatsWebExtension(private val endpoint: ThreadStatsEndpoint) {
    private val json = ObjectMapper()

    // Armeria's wildcard route requires a slash after the endpoint ID.
    @ReadOperation(produces = ["text/plain"])
    fun read(): WebEndpointResponse<String> = endpoint.read(emptyArray())

    @ReadOperation(produces = ["application/json", "text/plain"])
    fun read(@Selector(match = Selector.Match.ALL_REMAINING) path: Array<String>): WebEndpointResponse<*> {
        val response = endpoint.read(path)
        // Armeria serializes JSON response bodies, including strings.
        return if (response.contentType == MimeTypeUtils.APPLICATION_JSON) {
            WebEndpointResponse(json.readTree(response.body), response.status, response.contentType)
        } else {
            response
        }
    }
}
