package br.com.fluxocredito.solicitacao.infra.resiliencia;

import java.util.Objects;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;

import br.com.fluxocredito.solicitacao.aplicacao.porta.PublicadorDecisaoCredito;
import br.com.fluxocredito.solicitacao.eventos.DecisaoCredito;

/**
 * Decorator: envolve qualquer PublicadorDecisaoCredito com o circuit breaker sns-publisher. Com o circuito
 * aberto, lança CallNotPermittedException sem chamar o publicador decorado; o KafkaConfig trata essa exceção
 * com retry bloqueante e o ControleConsumidorDecisao pausa os consumers.
 */
public class PublicadorDecisaoComCircuitBreaker implements PublicadorDecisaoCredito {

    private final PublicadorDecisaoCredito decorado;
    private final CircuitBreaker circuitBreaker;

    public PublicadorDecisaoComCircuitBreaker(PublicadorDecisaoCredito decorado, CircuitBreaker circuitBreaker) {
        this.decorado = Objects.requireNonNull(decorado);
        this.circuitBreaker = Objects.requireNonNull(circuitBreaker);
    }

    @Override
    public void publicar(DecisaoCredito decisao) {
        circuitBreaker.executeRunnable(() -> decorado.publicar(decisao));
    }
}
