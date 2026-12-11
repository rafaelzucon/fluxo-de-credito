package br.com.fluxocredito.solicitacao.aplicacao.porta;

import br.com.fluxocredito.solicitacao.eventos.SolicitacaoCriada;

/**
 * Porta de saída: publica o evento SolicitacaoCriada para o motor de crédito. A camada de aplicação depende
 * só desta interface; o adaptador Kafka e o decorator de circuit breaker ficam na infraestrutura.
 */
public interface PublicadorSolicitacaoCriada {

    /**
     * @throws io.github.resilience4j.circuitbreaker.CallNotPermittedException se o circuito kafka-producer estiver aberto
     * @throws RuntimeException se o broker não confirmar a publicação
     */
    void publicar(SolicitacaoCriada evento);
}
