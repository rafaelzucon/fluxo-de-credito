package br.com.fluxocredito.solicitacao.infra.kafka;

import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.json.JsonMapper;

import br.com.fluxocredito.solicitacao.aplicacao.porta.PublicadorSolicitacaoCriada;
import br.com.fluxocredito.solicitacao.config.AppProperties;
import br.com.fluxocredito.solicitacao.eventos.SolicitacaoCriada;

/**
 * Adapter: implementa a porta PublicadorSolicitacaoCriada sobre o KafkaTemplate. Não conhece o circuit breaker;
 * ele é aplicado pelo decorator PublicadorSolicitacaoCriadaComCircuitBreaker (montado em PublicadoresConfig).
 */
public class PublicadorSolicitacaoCriadaKafka implements PublicadorSolicitacaoCriada {

    private final KafkaTemplate<String, String> kafka;
    private final JsonMapper json;
    private final String topico;
    private final Duration timeout;

    public PublicadorSolicitacaoCriadaKafka(KafkaTemplate<String, String> kafka, JsonMapper json, AppProperties props) {
        this.kafka = kafka;
        this.json = json;
        this.topico = props.kafka().topicoSolicitacaoCriada();
        this.timeout = props.kafka().timeoutPublicacao();
    }

    /** @throws FalhaPublicacaoException se o Kafka não confirmar a publicação dentro do timeout */
    @Override
    public void publicar(SolicitacaoCriada evento) {
        try {
            kafka.send(topico, evento.solicitacaoId(), json.writeValueAsString(evento))
                    .get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new FalhaPublicacaoException("Publicação interrompida", e);
        } catch (ExecutionException | TimeoutException e) {
            throw new FalhaPublicacaoException("Falha ao publicar SolicitacaoCriada " + evento.solicitacaoId(), e);
        }
    }
}
