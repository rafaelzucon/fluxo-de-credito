package br.com.fluxocredito.notificacao.infra.resiliencia;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.junit.jupiter.api.Test;

import br.com.fluxocredito.notificacao.Fixtures;
import br.com.fluxocredito.notificacao.aplicacao.EnviadorNotificacao;
import br.com.fluxocredito.notificacao.config.CircuitBreakers;
import br.com.fluxocredito.notificacao.dominio.Canal;
import br.com.fluxocredito.notificacao.dominio.Decisao;
import br.com.fluxocredito.notificacao.dominio.DecisaoCredito;

class EnviadorNotificacaoComCircuitBreakerTest {

    private final CircuitBreakerRegistry registry = CircuitBreakerRegistry.ofDefaults();
    private final EnviadorNotificacao email = enviador(Canal.EMAIL);
    private final EnviadorNotificacao push = enviador(Canal.PUSH);
    private final EnviadorNotificacao emailProtegido = new EnviadorNotificacaoComCircuitBreaker(email, registry);
    private final EnviadorNotificacao pushProtegido = new EnviadorNotificacaoComCircuitBreaker(push, registry);
    private final DecisaoCredito decisao = Fixtures.decisao(Decisao.APROVADA);

    @Test
    void mantemOCanalEDelega() {
        assertThat(emailProtegido.canal()).isEqualTo(Canal.EMAIL);

        emailProtegido.enviar(decisao);

        verify(email).enviar(decisao);
    }

    @Test
    void usaOCircuitoDoCanal() {
        doThrow(new IllegalStateException("smtp fora")).when(email).enviar(any());

        assertThatThrownBy(() -> emailProtegido.enviar(decisao)).isInstanceOf(IllegalStateException.class);

        assertThat(registry.circuitBreaker(CircuitBreakers.EMAIL_PROVIDER).getMetrics().getNumberOfFailedCalls())
                .isEqualTo(1);
        assertThat(registry.circuitBreaker(CircuitBreakers.PUSH_PROVIDER).getMetrics().getNumberOfFailedCalls())
                .isZero();
    }

    @Test
    void circuitoAbertoNaoChamaOProvedorEIsolaOsCanais() {
        registry.circuitBreaker(CircuitBreakers.PUSH_PROVIDER).transitionToOpenState();

        assertThatThrownBy(() -> pushProtegido.enviar(decisao)).isInstanceOf(CallNotPermittedException.class);
        verify(push, never()).enviar(any());

        emailProtegido.enviar(decisao);
        verify(email).enviar(decisao);
    }

    private static EnviadorNotificacao enviador(Canal canal) {
        EnviadorNotificacao e = mock(EnviadorNotificacao.class);
        when(e.canal()).thenReturn(canal);
        return e;
    }
}
