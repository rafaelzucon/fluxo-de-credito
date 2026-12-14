package br.com.fluxocredito.notificacao;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.IntStream;

import io.awspring.cloud.sqs.listener.MessageListenerContainerRegistry;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.RestClient;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.localstack.LocalStackContainer;
import org.testcontainers.oracle.OracleContainer;
import org.testcontainers.utility.MountableFile;
import software.amazon.awssdk.services.sqs.SqsAsyncClient;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequestEntry;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import br.com.fluxocredito.notificacao.config.CircuitBreakers;
import br.com.fluxocredito.notificacao.dominio.Decisao;
import br.com.fluxocredito.notificacao.dominio.DecisaoCredito;

/**
 * Teste de integração do serviço de notificações com Oracle, LocalStack (SNS + SQS), Mailpit (SMTP) e WireMock
 * (provedor de push) reais via Testcontainers. Cobre o fan-out SNS → SQS, a idempotência por canal e o ciclo
 * completo do circuit breaker do push (abre, para o listener, retoma e entrega sem perder mensagens).
 */
@SpringBootTest(properties = {
        // tempos curtos para o ciclo do circuit breaker caber no teste
        "app.visibilidade-circuito-aberto=2s",
        "resilience4j.circuitbreaker.instances.push-provider.sliding-window-size=4",
        "resilience4j.circuitbreaker.instances.push-provider.minimum-number-of-calls=4",
        "resilience4j.circuitbreaker.instances.push-provider.wait-duration-in-open-state=5s",
        "resilience4j.circuitbreaker.instances.push-provider.permitted-number-of-calls-in-half-open-state=4"})
@Testcontainers(disabledWithoutDocker = true)
class FluxoNotificacaoIT {

    static final String CONTA = "000000000000";

    static final OracleContainer ORACLE = new OracleContainer("gvenzl/oracle-free:23-slim")
            .withUsername("notificacao")
            .withPassword("notificacao")
            .withStartupTimeout(Duration.ofMinutes(5));

    static final LocalStackContainer LOCALSTACK = new LocalStackContainer("localstack/localstack:4.14")
            .withServices("sns", "sqs")
            .withCopyFileToContainer(MountableFile.forHostPath("../docker/localstack/init-aws.sh"), "/tmp/init-aws.sh");

    static final GenericContainer<?> MAILPIT = new GenericContainer<>("axllent/mailpit:v1.33.1")
            .withExposedPorts(1025, 8025);

    static final GenericContainer<?> WIREMOCK = new GenericContainer<>("wiremock/wiremock:3.13.2")
            .withExposedPorts(8080)
            .withCopyFileToContainer(MountableFile.forHostPath("../docker/wiremock/mappings/push.json"),
                    "/home/wiremock/mappings/push.json")
            .waitingFor(Wait.forHttp("/__admin/mappings").forPort(8080));

    static {
        Startables.deepStart(ORACLE, LOCALSTACK, MAILPIT, WIREMOCK).join();
        // Mesmo script do docker compose: tópico SNS, filas com DLQ (maxReceiveCount 3) e assinaturas.
        Containers.executar(LOCALSTACK, "bash", "/tmp/init-aws.sh");
        // Visibility timeout curto na fila de push para o reenvio após falha não levar 30s.
        Containers.executar(LOCALSTACK, "awslocal", "sqs", "set-queue-attributes", "--queue-url", url("fila-push"),
                "--attributes", "VisibilityTimeout=2");
    }

    @DynamicPropertySource
    static void propriedades(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", ORACLE::getJdbcUrl);
        registry.add("spring.datasource.username", ORACLE::getUsername);
        registry.add("spring.datasource.password", ORACLE::getPassword);
        registry.add("spring.cloud.aws.endpoint", () -> LOCALSTACK.getEndpoint().toString());
        registry.add("spring.cloud.aws.region.static", LOCALSTACK::getRegion);
        registry.add("spring.cloud.aws.credentials.access-key", LOCALSTACK::getAccessKey);
        registry.add("spring.cloud.aws.credentials.secret-key", LOCALSTACK::getSecretKey);
        registry.add("spring.mail.host", MAILPIT::getHost);
        registry.add("spring.mail.port", () -> MAILPIT.getMappedPort(1025));
        registry.add("app.push.url", () -> "http://" + WIREMOCK.getHost() + ":" + WIREMOCK.getMappedPort(8080));
    }

    @Autowired
    SqsAsyncClient sqs;

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    JsonMapper json;

    @Autowired
    CircuitBreakerRegistry circuitBreakers;

    @Autowired
    MessageListenerContainerRegistry listeners;

    private final RestClient mailpit = RestClient.create("http://" + MAILPIT.getHost() + ":" + MAILPIT.getMappedPort(8025));
    private final RestClient wiremock = RestClient.create("http://" + WIREMOCK.getHost() + ":" + WIREMOCK.getMappedPort(8080));

    @BeforeEach
    void limparJournalDoWireMock() {
        wiremock.delete().uri("/__admin/requests").retrieve().toBodilessEntity();
    }

    @Test
    void decisaoPublicadaNoSnsChegaAoClientePorEmailEPush() {
        DecisaoCredito decisao = decisao(Decisao.NEGADA);

        Containers.executar(LOCALSTACK, "awslocal", "sns", "publish", "--topic-arn",
                "arn:aws:sns:" + LOCALSTACK.getRegion() + ":" + CONTA + ":decisao-credito",
                "--message", json.writeValueAsString(decisao));

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            List<JsonNode> emails = emailsPara(decisao.email());
            assertThat(emails).hasSize(1);
            assertThat(emails.getFirst().get("Subject").asString()).isEqualTo("Resposta da sua solicitação de crédito");
            assertThat(pushesComSucesso(decisao.solicitacaoId())).hasSize(1);
            assertThat(envios(decisao.solicitacaoId())).isEqualTo(2);
        });
        JsonNode push = pushesComSucesso(decisao.solicitacaoId()).getFirst();
        assertThat(push.get("titulo").asString()).isEqualTo("Crédito não aprovado");
        assertThat(push.get("mensagem").asString()).contains("Motivo: Score insuficiente");
    }

    @Test
    void mensagemDuplicadaNaFilaNaoReenviaOEmail() {
        DecisaoCredito decisao = decisao(Decisao.APROVADA);
        String corpo = json.writeValueAsString(decisao);

        enviar("fila-email", List.of(corpo, corpo));

        await().atMost(Duration.ofSeconds(30)).until(() -> emailsPara(decisao.email()).size() == 1);
        await().during(Duration.ofSeconds(4)).atMost(Duration.ofSeconds(6)).untilAsserted(() -> {
            assertThat(emailsPara(decisao.email())).hasSize(1);
            assertThat(envios(decisao.solicitacaoId())).isEqualTo(1);
        });
    }

    @Test
    void circuitoDoPushAbreParaOListenerEDepoisEntregaTudoSemPerderMensagens() {
        CircuitBreaker push = circuitBreakers.circuitBreaker(CircuitBreakers.PUSH_PROVIDER);
        String stubDeFalha = wiremock.post().uri("/__admin/mappings").contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("priority", 1,
                        "request", Map.of("method", "POST", "url", "/v1/push"),
                        "response", Map.of("status", 503)))
                .retrieve().body(JsonNode.class).get("id").asString();
        List<DecisaoCredito> decisoes = IntStream.range(0, 4).mapToObj(i -> decisao(Decisao.APROVADA)).toList();

        enviar("fila-push", decisoes.stream().map(json::writeValueAsString).toList());

        // provedor fora do ar: o circuito abre e o listener da fila-push é parado; o e-mail não é afetado
        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(100))
                .until(() -> push.getState() == CircuitBreaker.State.OPEN);
        await().atMost(Duration.ofSeconds(10)).until(() -> !listeners.getContainerById("fila-push").isRunning());
        assertThat(circuitBreakers.circuitBreaker(CircuitBreakers.EMAIL_PROVIDER).getState())
                .isEqualTo(CircuitBreaker.State.CLOSED);

        // provedor volta: MEIO-ABERTO reinicia o listener, as mensagens são reentregues e o circuito fecha
        wiremock.delete().uri("/__admin/mappings/{id}", stubDeFalha).retrieve().toBodilessEntity();

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            assertThat(push.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
            assertThat(listeners.getContainerById("fila-push").isRunning()).isTrue();
            for (DecisaoCredito d : decisoes) {
                assertThat(pushesComSucesso(d.solicitacaoId())).hasSize(1);
                assertThat(envios(d.solicitacaoId())).isEqualTo(1);
            }
        });
        assertThat(mensagensNaFila("fila-push-dlq")).isZero();
    }

    private static DecisaoCredito decisao(Decisao decisao) {
        String id = UUID.randomUUID().toString();
        return new DecisaoCredito(UUID.randomUUID().toString(), id, "cliente-it", "it-" + id + "@exemplo.com",
                "token-" + id, "CARTAO-GOLD", new BigDecimal("5000.00"), decisao,
                decisao == Decisao.APROVADA ? "Cliente elegível" : "Score insuficiente", Instant.now());
    }

    private void enviar(String fila, List<String> corpos) {
        List<SendMessageBatchRequestEntry> entradas = IntStream.range(0, corpos.size())
                .mapToObj(i -> SendMessageBatchRequestEntry.builder().id("m" + i).messageBody(corpos.get(i)).build())
                .toList();
        String queueUrl = sqs.getQueueUrl(r -> r.queueName(fila)).join().queueUrl();
        assertThat(sqs.sendMessageBatch(r -> r.queueUrl(queueUrl).entries(entradas)).join().failed()).isEmpty();
    }

    private List<JsonNode> emailsPara(String email) {
        JsonNode resposta = mailpit.get().uri("/api/v1/messages?limit=500").retrieve().body(JsonNode.class);
        return resposta.get("messages").valueStream()
                .filter(m -> email.equals(m.get("To").get(0).get("Address").asString()))
                .toList();
    }

    /** Corpos das requisições ao provedor de push, para a solicitação, que foram respondidas com 200. */
    private List<JsonNode> pushesComSucesso(String solicitacaoId) {
        JsonNode journal = wiremock.get().uri("/__admin/requests").retrieve().body(JsonNode.class);
        return journal.get("requests").valueStream()
                .filter(r -> r.get("responseDefinition").get("status").asInt() == 200)
                .map(r -> json.readTree(r.get("request").get("body").asString()))
                .filter(b -> solicitacaoId.equals(b.get("dados").get("solicitacaoId").asString()))
                .toList();
    }

    private int envios(String solicitacaoId) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM envio_notificacao WHERE solicitacao_id = ?", Integer.class,
                solicitacaoId);
    }

    private int mensagensNaFila(String fila) {
        String saida = Containers.executar(LOCALSTACK, "awslocal", "sqs", "get-queue-attributes", "--queue-url",
                url(fila), "--attribute-names", "ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible");
        JsonNode atributos = json.readTree(saida).get("Attributes");
        return atributos.get("ApproximateNumberOfMessages").asInt()
                + atributos.get("ApproximateNumberOfMessagesNotVisible").asInt();
    }

    private static String url(String fila) {
        return "http://localhost:4566/" + CONTA + "/" + fila;
    }
}
