package br.com.fluxocredito.motor;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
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
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.json.JsonMapper;

import br.com.fluxocredito.motor.regras.RegraRestricaoCadastral;

/**
 * Teste de integração do motor com um Kafka real (Testcontainers): consome solicitacao-criada, decide pela cadeia
 * de regras e publica em decisao-tomada; payload inválido esgota o retry e cai em solicitacao-criada-dlt.
 */
@SpringBootTest(properties = "app.kafka.intervalo-retry=500ms")
@Testcontainers(disabledWithoutDocker = true)
class MotorCreditoIT {

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0");

    @DynamicPropertySource
    static void propriedades(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    @Autowired
    KafkaTemplate<String, String> kafka;

    @Autowired
    JsonMapper json;

    @Test
    void aprovaClienteElegivel() throws Exception {
        // "maria.silva": score 677 e limite de R$ 48.000 no simulador
        DecisaoTomada decisao = publicarEAguardarDecisao("maria.silva", "5000.00");

        assertThat(decisao.decisao()).isEqualTo("APROVADA");
        assertThat(decisao.motivo()).isEqualTo("Cliente elegível");
    }

    @Test
    void negaClienteComRestricaoCadastral() throws Exception {
        DecisaoTomada decisao = publicarEAguardarDecisao("restrito-42", "100.00");

        assertThat(decisao.decisao()).isEqualTo("NEGADA");
        assertThat(decisao.motivo()).isEqualTo(RegraRestricaoCadastral.MOTIVO);
    }

    @Test
    void payloadInvalidoEsgotaORetryEVaiParaODlt() throws Exception {
        String chave = "invalido-" + UUID.randomUUID();
        kafka.send("solicitacao-criada", chave, "{nao-e-json").get();

        ConsumerRecord<String, String> registro = aguardar("solicitacao-criada-dlt", chave, Duration.ofSeconds(60));

        assertThat(registro.value()).isEqualTo("{nao-e-json");
    }

    private DecisaoTomada publicarEAguardarDecisao(String clienteId, String valor) throws Exception {
        String solicitacaoId = UUID.randomUUID().toString();
        var solicitacao = new SolicitacaoCriada(UUID.randomUUID().toString(), solicitacaoId, clienteId, "CARTAO-GOLD",
                new BigDecimal(valor), Instant.now());
        kafka.send("solicitacao-criada", solicitacaoId, json.writeValueAsString(solicitacao)).get();

        ConsumerRecord<String, String> registro = aguardar("decisao-tomada", solicitacaoId, Duration.ofSeconds(30));
        DecisaoTomada decisao = json.readValue(registro.value(), DecisaoTomada.class);
        assertThat(decisao.solicitacaoId()).isEqualTo(solicitacaoId);
        return decisao;
    }

    /** Lê o tópico desde o início até encontrar a mensagem com a chave informada. */
    private static ConsumerRecord<String, String> aguardar(String topico, String chave, Duration limite) {
        Map<String, Object> config = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "it-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        try (var consumer = new KafkaConsumer<String, String>(config)) {
            consumer.subscribe(List.of(topico));
            long fim = System.nanoTime() + limite.toNanos();
            while (System.nanoTime() < fim) {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(500))) {
                    if (chave.equals(r.key())) {
                        return r;
                    }
                }
            }
        }
        throw new AssertionError("Nenhuma mensagem com chave " + chave + " em " + topico + " após " + limite);
    }
}
