package br.com.fluxocredito.solicitacao.infra.sns;

import software.amazon.awssdk.services.sns.SnsClient;
import software.amazon.awssdk.services.sns.model.PublishRequest;
import tools.jackson.databind.json.JsonMapper;

import br.com.fluxocredito.solicitacao.aplicacao.porta.PublicadorDecisaoCredito;
import br.com.fluxocredito.solicitacao.config.AppProperties;
import br.com.fluxocredito.solicitacao.eventos.DecisaoCredito;

/**
 * Adapter: implementa a porta PublicadorDecisaoCredito sobre o SnsClient (fan-out para as filas de e-mail e
 * push). O circuit breaker sns-publisher é aplicado pelo decorator PublicadorDecisaoComCircuitBreaker.
 */
public class PublicadorDecisaoSns implements PublicadorDecisaoCredito {

    private final SnsClient sns;
    private final JsonMapper json;
    private final String topicoArn;

    public PublicadorDecisaoSns(SnsClient sns, JsonMapper json, AppProperties props) {
        this.sns = sns;
        this.json = json;
        this.topicoArn = props.sns().topicoDecisaoArn();
    }

    @Override
    public void publicar(DecisaoCredito decisao) {
        sns.publish(PublishRequest.builder()
                .topicArn(topicoArn)
                .message(json.writeValueAsString(decisao))
                .build());
    }
}
