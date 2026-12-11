package br.com.fluxocredito.solicitacao.infra.resiliencia;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import br.com.fluxocredito.solicitacao.Fixtures;
import br.com.fluxocredito.solicitacao.aplicacao.porta.PublicadorDecisaoCredito;
import br.com.fluxocredito.solicitacao.aplicacao.porta.PublicadorSolicitacaoCriada;
import br.com.fluxocredito.solicitacao.config.CircuitBreakers;
import br.com.fluxocredito.solicitacao.dominio.Decisao;
import br.com.fluxocredito.solicitacao.eventos.DecisaoCredito;
import br.com.fluxocredito.solicitacao.eventos.SolicitacaoCriada;

class PublicadoresComCircuitBreakerTest {

    private final CircuitBreakerRegistry registry = CircuitBreakerRegistry.ofDefaults();

    @Nested
    class SolicitacaoCriadaNoKafka {

        private final PublicadorSolicitacaoCriada decorado = mock(PublicadorSolicitacaoCriada.class);
        private final CircuitBreaker circuitBreaker = registry.circuitBreaker(CircuitBreakers.KAFKA_PRODUCER);
        private final PublicadorSolicitacaoCriada publicador =
                new PublicadorSolicitacaoCriadaComCircuitBreaker(decorado, circuitBreaker);
        private final SolicitacaoCriada evento = SolicitacaoCriada.de(Fixtures.solicitacao());

        @Test
        void delegaAoPublicadorDecorado() {
            publicador.publicar(evento);

            verify(decorado).publicar(evento);
            assertThat(circuitBreaker.getMetrics().getNumberOfSuccessfulCalls()).isEqualTo(1);
        }

        @Test
        void falhaDoDecoradoContaNoCircuitoEPropaga() {
            doThrow(new IllegalStateException("broker")).when(decorado).publicar(any());

            assertThatThrownBy(() -> publicador.publicar(evento)).isInstanceOf(IllegalStateException.class);
            assertThat(circuitBreaker.getMetrics().getNumberOfFailedCalls()).isEqualTo(1);
        }

        @Test
        void circuitoAbertoFalhaRapidoSemChamarODecorado() {
            circuitBreaker.transitionToOpenState();

            assertThatThrownBy(() -> publicador.publicar(evento)).isInstanceOf(CallNotPermittedException.class);
            verifyNoInteractions(decorado);
        }
    }

    @Nested
    class DecisaoNoSns {

        private final PublicadorDecisaoCredito decorado = mock(PublicadorDecisaoCredito.class);
        private final CircuitBreaker circuitBreaker = registry.circuitBreaker(CircuitBreakers.SNS_PUBLISHER);
        private final PublicadorDecisaoCredito publicador =
                new PublicadorDecisaoComCircuitBreaker(decorado, circuitBreaker);
        private final DecisaoCredito decisao = DecisaoCredito.de(Fixtures.solicitacao(),
                Fixtures.decisao("s-1", Decisao.APROVADA));

        @Test
        void delegaAoPublicadorDecorado() {
            publicador.publicar(decisao);

            verify(decorado).publicar(decisao);
        }

        @Test
        void falhaDoDecoradoContaNoCircuitoEPropaga() {
            doThrow(new IllegalStateException("sns")).when(decorado).publicar(any());

            assertThatThrownBy(() -> publicador.publicar(decisao)).isInstanceOf(IllegalStateException.class);
            assertThat(circuitBreaker.getMetrics().getNumberOfFailedCalls()).isEqualTo(1);
        }

        @Test
        void circuitoAbertoFalhaRapidoSemChamarODecorado() {
            circuitBreaker.transitionToOpenState();

            assertThatThrownBy(() -> publicador.publicar(decisao)).isInstanceOf(CallNotPermittedException.class);
            verifyNoInteractions(decorado);
        }
    }
}
