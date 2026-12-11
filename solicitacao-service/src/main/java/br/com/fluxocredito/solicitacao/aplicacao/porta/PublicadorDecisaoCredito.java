package br.com.fluxocredito.solicitacao.aplicacao.porta;

import br.com.fluxocredito.solicitacao.eventos.DecisaoCredito;

/**
 * Porta de saída: publica a decisão de crédito para o serviço de notificações. A camada de aplicação depende
 * só desta interface; o adaptador SNS e o decorator de circuit breaker ficam na infraestrutura.
 */
public interface PublicadorDecisaoCredito {

    /**
     * @throws io.github.resilience4j.circuitbreaker.CallNotPermittedException se o circuito sns-publisher estiver aberto
     * @throws RuntimeException se o tópico não aceitar a mensagem
     */
    void publicar(DecisaoCredito decisao);
}
