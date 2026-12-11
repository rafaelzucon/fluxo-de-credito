package br.com.fluxocredito.notificacao.infra.resiliencia;

import java.util.Objects;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;

import br.com.fluxocredito.notificacao.aplicacao.EnviadorNotificacao;
import br.com.fluxocredito.notificacao.dominio.Canal;
import br.com.fluxocredito.notificacao.dominio.DecisaoCredito;

/**
 * Decorator: envolve qualquer EnviadorNotificacao com o circuit breaker do seu canal (Canal.circuitBreaker()).
 * Com o circuito aberto, lança CallNotPermittedException sem chamar o provedor; o ConsumidorFilas estende o
 * visibility timeout e o ControleListeners para o listener do canal.
 */
public class EnviadorNotificacaoComCircuitBreaker implements EnviadorNotificacao {

    private final EnviadorNotificacao decorado;
    private final CircuitBreaker circuitBreaker;

    public EnviadorNotificacaoComCircuitBreaker(EnviadorNotificacao decorado, CircuitBreakerRegistry registry) {
        this.decorado = Objects.requireNonNull(decorado);
        this.circuitBreaker = registry.circuitBreaker(decorado.canal().circuitBreaker());
    }

    @Override
    public Canal canal() {
        return decorado.canal();
    }

    @Override
    public void enviar(DecisaoCredito decisao) {
        circuitBreaker.executeRunnable(() -> decorado.enviar(decisao));
    }
}
