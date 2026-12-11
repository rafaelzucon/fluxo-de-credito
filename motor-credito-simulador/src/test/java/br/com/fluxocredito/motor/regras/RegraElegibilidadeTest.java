package br.com.fluxocredito.motor.regras;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;

import br.com.fluxocredito.motor.FatoresElegibilidade;
import br.com.fluxocredito.motor.SolicitacaoCriada;

class RegraElegibilidadeTest {

    private final SolicitacaoCriada solicitacao = new SolicitacaoCriada("e-1", "s-1", "c", "CARTAO-GOLD",
            new BigDecimal("5000"), Instant.parse("2026-11-11T12:00:00Z"));
    private final FatoresElegibilidade fatores = new FatoresElegibilidade(700, new BigDecimal("10000"), false);

    @Test
    void primeiraRegraQueNegaInterrompeACadeia() {
        var aprova = new RegraFixa(null);
        var nega = new RegraFixa("motivo A");
        var naoDeveRodar = new RegraFixa("motivo B");

        Optional<String> motivo = RegraElegibilidade.encadear(List.of(aprova, nega, naoDeveRodar))
                .avaliar(solicitacao, fatores);

        assertThat(motivo).contains("motivo A");
        assertThat(aprova.chamadas).isEqualTo(1);
        assertThat(nega.chamadas).isEqualTo(1);
        assertThat(naoDeveRodar.chamadas).isZero();
    }

    @Test
    void cadeiaSemNegacaoTerminaVazia() {
        var a = new RegraFixa(null);
        var b = new RegraFixa(null);

        assertThat(RegraElegibilidade.encadear(List.of(a, b)).avaliar(solicitacao, fatores)).isEmpty();
        assertThat(a.chamadas).isEqualTo(1);
        assertThat(b.chamadas).isEqualTo(1);
    }

    @Test
    void reencadearSubstituiACadeiaAnterior() {
        var a = new RegraFixa(null);
        var b = new RegraFixa("b");

        RegraElegibilidade.encadear(List.of(a, b));
        RegraElegibilidade.encadear(List.of(a));

        assertThat(a.avaliar(solicitacao, fatores)).isEmpty();
        assertThat(b.chamadas).isZero();
    }

    @Test
    void regrasConcretas() {
        var restrito = new FatoresElegibilidade(900, new BigDecimal("10000"), true);
        var scoreBaixo = new FatoresElegibilidade(RegraScoreMinimo.SCORE_MINIMO - 1, new BigDecimal("10000"), false);
        var limiteBaixo = new FatoresElegibilidade(900, new BigDecimal("4999.99"), false);

        assertThat(new RegraRestricaoCadastral().verificar(solicitacao, restrito)).contains(RegraRestricaoCadastral.MOTIVO);
        assertThat(new RegraRestricaoCadastral().verificar(solicitacao, fatores)).isEmpty();
        assertThat(new RegraScoreMinimo().verificar(solicitacao, scoreBaixo)).contains(RegraScoreMinimo.MOTIVO);
        assertThat(new RegraScoreMinimo().verificar(solicitacao, fatores)).isEmpty();
        assertThat(new RegraLimiteDisponivel().verificar(solicitacao, limiteBaixo)).contains(RegraLimiteDisponivel.MOTIVO);
        assertThat(new RegraLimiteDisponivel().verificar(solicitacao, fatores)).isEmpty();
    }

    /** Regra de teste que nega com um motivo fixo (ou aprova, se o motivo for nulo) e conta as chamadas. */
    private static final class RegraFixa extends RegraElegibilidade {

        private final String motivo;
        private int chamadas;

        RegraFixa(String motivo) {
            this.motivo = motivo;
        }

        @Override
        protected Optional<String> verificar(SolicitacaoCriada solicitacao, FatoresElegibilidade fatores) {
            chamadas++;
            return Optional.ofNullable(motivo);
        }
    }
}
