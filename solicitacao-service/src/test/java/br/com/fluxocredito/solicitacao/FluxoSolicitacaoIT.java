package br.com.fluxocredito.solicitacao;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.RestClient;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.localstack.LocalStackContainer;
import org.testcontainers.oracle.OracleContainer;
import org.testcontainers.utility.MountableFile;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import br.com.fluxocredito.solicitacao.api.SolicitacaoAceitaResponse;
import br.com.fluxocredito.solicitacao.dominio.Decisao;
import br.com.fluxocredito.solicitacao.dominio.SolicitacaoRepository;
import br.com.fluxocredito.solicitacao.dominio.StatusSolicitacao;
import br.com.fluxocredito.solicitacao.eventos.DecisaoTomada;
import br.com.fluxocredito.solicitacao.eventos.SolicitacaoCriada;

/**
 * Teste de integração do serviço de solicitações com Oracle, Kafka e LocalStack (SNS + SQS) reais via
 * Testcontainers. O motor de crédito é simulado publicando DecisaoTomada direto no Kafka; a entrega no SNS é
 * verificada lendo a fila SQS assinada no tópico (criada pelo mesmo script do docker compose).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers(disabledWithoutDocker = true)
class FluxoSolicitacaoIT {

    static final OracleContainer ORACLE = new OracleContainer("gvenzl/oracle-free:23-slim")
            .withUsername("solicitacao")
            .withPassword("solicitacao")
            // a primeira inicialização descompacta o banco; em máquinas de CI com poucas CPUs passa de 1 minuto
            .withStartupTimeout(Duration.ofMinutes(5));

    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0");

    static final LocalStackContainer LOCALSTACK = new LocalStackContainer("localstack/localstack:4.14")
            .withServices("sns", "sqs")
            .withCopyFileToContainer(MountableFile.forHostPath("../docker/localstack/init-aws.sh"), "/tmp/init-aws.sh");

    static {
        // Sobe os três em paralelo (o Oracle é o mais lento) e cria tópico, filas e assinaturas do SNS.
        Startables.deepStart(ORACLE, KAFKA, LOCALSTACK).join();
        Containers.executar(LOCALSTACK, "bash", "/tmp/init-aws.sh");
    }

    @DynamicPropertySource
    static void propriedades(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", ORACLE::getJdbcUrl);
        registry.add("spring.datasource.username", ORACLE::getUsername);
        registry.add("spring.datasource.password", ORACLE::getPassword);
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.cloud.aws.endpoint", () -> LOCALSTACK.getEndpoint().toString());
        registry.add("spring.cloud.aws.region.static", LOCALSTACK::getRegion);
        registry.add("spring.cloud.aws.credentials.access-key", LOCALSTACK::getAccessKey);
        registry.add("spring.cloud.aws.credentials.secret-key", LOCALSTACK::getSecretKey);
        registry.add("app.sns.topico-decisao-arn",
                () -> "arn:aws:sns:" + LOCALSTACK.getRegion() + ":000000000000:decisao-credito");
    }

    @LocalServerPort
    int porta;

    @Autowired
    KafkaTemplate<String, String> kafka;

    @Autowired
    SolicitacaoRepository repository;

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    JsonMapper json;

    @Test
    void criaSolicitacaoGravaNoOracleEPublicaNoKafka() {
        ResponseEntity<SolicitacaoAceitaResponse> resposta = criarSolicitacao("cliente-it-1");

        assertThat(resposta.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        String id = resposta.getBody().solicitacaoId();
        assertThat(resposta.getHeaders().getLocation()).isEqualTo(URI.create("/api/v1/solicitacoes/" + id));
        assertThat(resposta.getBody().mensagem()).isEqualTo(SolicitacaoAceitaResponse.MENSAGEM_PADRAO);
        assertThat(repository.findById(id)).get()
                .extracting(s -> s.getStatus())
                .isEqualTo(StatusSolicitacao.PENDENTE);

        SolicitacaoCriada evento = json.readValue(aguardarNoKafka("solicitacao-criada", id).value(),
                SolicitacaoCriada.class);
        assertThat(evento.clienteId()).isEqualTo("cliente-it-1");
        assertThat(evento.produtoCodigo()).isEqualTo("CARTAO-GOLD");
    }

    @Test
    void decisaoDoMotorAtualizaStatusEPublicaNoSnsComFanOutParaAsFilas() throws Exception {
        String id = criarSolicitacao("cliente-it-2").getBody().solicitacaoId();

        publicarDecisao(id, Decisao.APROVADA, "Cliente elegível");

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(repository.findById(id).orElseThrow().getStatus()).isEqualTo(StatusSolicitacao.APROVADA));
        for (String fila : List.of("fila-email", "fila-push")) {
            JsonNode mensagem = aguardarNaFila(fila, id);
            assertThat(mensagem.get("decisao").asString()).isEqualTo("APROVADA");
            assertThat(mensagem.get("email").asString()).isEqualTo("cliente-it-2@exemplo.com");
            assertThat(mensagem.get("tokenDispositivo").asString()).isEqualTo("token-cliente-it-2");
        }
    }

    @Test
    void decisaoDuplicadaEContraditoriaEIgnoradaPelaChaveDeIdempotencia() throws Exception {
        String id = criarSolicitacao("cliente-it-3").getBody().solicitacaoId();
        publicarDecisao(id, Decisao.APROVADA, "Cliente elegível");
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(repository.findById(id).orElseThrow().getStatus()).isEqualTo(StatusSolicitacao.APROVADA));

        publicarDecisao(id, Decisao.NEGADA, "duplicada");

        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            assertThat(repository.findById(id).orElseThrow().getStatus()).isEqualTo(StatusSolicitacao.APROVADA);
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM chave_idempotencia WHERE chave = ?", Integer.class,
                    "decisao-tomada:" + id)).isEqualTo(1);
        });
    }

    @Test
    void payloadInvalidoVaiDiretoParaODeadLetterTopic() throws Exception {
        String chave = "invalido-" + UUID.randomUUID();

        kafka.send("decisao-tomada", chave, "{nao-e-json").get();

        assertThat(aguardarNoKafka("decisao-tomada-dlt", chave).value()).isEqualTo("{nao-e-json");
    }

    private ResponseEntity<SolicitacaoAceitaResponse> criarSolicitacao(String clienteId) {
        return RestClient.create("http://localhost:" + porta).post()
                .uri("/api/v1/solicitacoes")
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("clienteId", clienteId, "produtoCodigo", "CARTAO-GOLD", "valorSolicitado", 5000.00,
                        "email", clienteId + "@exemplo.com", "tokenDispositivo", "token-" + clienteId))
                .retrieve()
                .toEntity(SolicitacaoAceitaResponse.class);
    }

    private void publicarDecisao(String id, Decisao decisao, String motivo) throws Exception {
        var evento = new DecisaoTomada(UUID.randomUUID().toString(), id, decisao, motivo, Instant.now());
        kafka.send("decisao-tomada", id, json.writeValueAsString(evento)).get();
    }

    /** Lê a fila SQS (sem esconder as outras mensagens) até achar a decisão da solicitação. */
    private JsonNode aguardarNaFila(String fila, String solicitacaoId) {
        String url = "http://localhost:4566/000000000000/" + fila;
        long fim = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < fim) {
            String saida = Containers.executar(LOCALSTACK, "awslocal", "sqs", "receive-message", "--queue-url", url,
                    "--max-number-of-messages", "10", "--visibility-timeout", "0", "--wait-time-seconds", "2");
            if (!saida.isBlank()) {
                for (JsonNode m : json.readTree(saida).path("Messages")) {
                    JsonNode corpo = json.readTree(m.get("Body").asString());
                    if (solicitacaoId.equals(corpo.path("solicitacaoId").asString())) {
                        return corpo;
                    }
                }
            }
        }
        throw new AssertionError("Decisão da solicitação " + solicitacaoId + " não chegou em " + fila);
    }

    private static ConsumerRecord<String, String> aguardarNoKafka(String topico, String chave) {
        Map<String, Object> config = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "it-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        try (var consumer = new KafkaConsumer<String, String>(config)) {
            consumer.subscribe(List.of(topico));
            long fim = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (System.nanoTime() < fim) {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(500))) {
                    if (chave.equals(r.key())) {
                        return r;
                    }
                }
            }
        }
        throw new AssertionError("Nenhuma mensagem com chave " + chave + " em " + topico);
    }
}
