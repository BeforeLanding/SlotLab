package dev.slotlab.booking;

import dev.slotlab.support.MySqlIntegrationTestBase;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "slotlab.auth.demo-fixture-enabled=false"
)
class DemoAuthFixtureDisabledIT extends MySqlIntegrationTestBase {

    @LocalServerPort
    private int port;

    @Test
    void rejectsDemoBearerTokenWhenFixtureFlagIsDisabled() throws Exception {
        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/v1/pools/2/calendar?day=2027-01-06"))
                .timeout(Duration.ofSeconds(10))
                .header("Authorization", "Bearer member-101")
                .GET()
                .build();

        HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
        assertThat(resp.statusCode()).isEqualTo(401);
        assertThat(resp.body()).contains("UNAUTHORIZED");
    }
}
