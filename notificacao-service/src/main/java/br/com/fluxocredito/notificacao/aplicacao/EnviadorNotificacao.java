package br.com.fluxocredito.notificacao.aplicacao;

import br.com.fluxocredito.notificacao.dominio.Canal;
import br.com.fluxocredito.notificacao.dominio.DecisaoCredito;

/**
 * Strategy e porta de saída: envia a decisão ao cliente por um canal. Os adapters (EnviadorEmail, EnviadorPush)
 * chegam ao ProcessadorNotificacao envolvidos pelo decorator EnviadorNotificacaoComCircuitBreaker.
 */
public interface EnviadorNotificacao {

    Canal canal();

    /**
     * @throws io.github.resilience4j.circuitbreaker.CallNotPermittedException se o circuito do provedor estiver aberto
     */
    void enviar(DecisaoCredito decisao);
}
