package br.com.fluxocredito.solicitacao.infra.resiliencia;

import java.util.Objects;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;

import br.com.fluxocredito.solicitacao.aplicacao.porta.PublicadorSolicitacaoCriada;
import br.com.fluxocredito.solicitacao.eventos.SolicitacaoCriada;

/**
 * Decorator: envolve qualquer PublicadorSolicitacaoCriada com o circuit breaker kafka-producer. Com o circuito
 * aberto, lança CallNotPermittedException sem chamar o publicador decorado.
 */
public class PublicadorSolicitacaoCriadaComCircuitBreaker implements PublicadorSolicitacaoCriada {

    private final PublicadorSolicitacaoCriada decorado;
    private final CircuitBreaker circuitBreaker;

    public PublicadorSolicitacaoCriadaComCircuitBreaker(PublicadorSolicitacaoCriada decorado,
                                                        CircuitBreaker circuitBreaker) {
        this.decorado = Objects.requireNonNull(decorado);
        this.circuitBreaker = Objects.requireNonNull(circuitBreaker);
    }

    @Override
    public void publicar(SolicitacaoCriada evento) {
        circuitBreaker.executeRunnable(() -> decorado.publicar(evento));
    }
}
