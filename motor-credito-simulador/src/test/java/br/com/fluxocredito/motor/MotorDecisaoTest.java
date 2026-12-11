package br.com.fluxocredito.motor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;

import org.junit.jupiter.api.Test;

import br.com.fluxocredito.motor.regras.RegraLimiteDisponivel;
import br.com.fluxocredito.motor.regras.RegraRestricaoCadastral;
import br.com.fluxocredito.motor.regras.RegraScoreMinimo;

class MotorDecisaoTest {

    private static final Instant AGORA = Instant.parse("2026-11-11T12:00:00Z");

    private final ConsultaFatoresElegibilidade fatores = mock(ConsultaFatoresElegibilidade.class);
    private final MotorDecisao motor = new MotorDecisao(fatores,
            List.of(new RegraRestricaoCadastral(), new RegraScoreMinimo(), new RegraLimiteDisponivel()),
            Clock.fixed(AGORA, ZoneOffset.UTC));

    @Test
    void aprovaClienteElegivel() {
        when(fatores.consultar("c")).thenReturn(new FatoresElegibilidade(700, new BigDecimal("10000"), false));

        DecisaoTomada d = motor.decidir(solicitacao("5000"));

        assertThat(d.decisao()).isEqualTo("APROVADA");
        assertThat(d.motivo()).isEqualTo("Cliente elegível");
        assertThat(d.solicitacaoId()).isEqualTo("s-1");
        assertThat(d.decididoEm()).isEqualTo(AGORA);
    }

    @Test
    void valorIgualAoLimiteEAprovado() {
        when(fatores.consultar("c")).thenReturn(new FatoresElegibilidade(RegraScoreMinimo.SCORE_MINIMO,
                new BigDecimal("5000"), false));

        assertThat(motor.decidir(solicitacao("5000.00")).decisao()).isEqualTo("APROVADA");
    }

    @Test
    void restricaoCadastralTemPrioridade() {
        when(fatores.consultar("c")).thenReturn(new FatoresElegibilidade(100, BigDecimal.ONE, true));

        assertNegada(motor.decidir(solicitacao("5000")), RegraRestricaoCadastral.MOTIVO);
    }

    @Test
    void scoreAbaixoDoMinimo() {
        when(fatores.consultar("c")).thenReturn(new FatoresElegibilidade(RegraScoreMinimo.SCORE_MINIMO - 1,
                new BigDecimal("10000"), false));

        assertNegada(motor.decidir(solicitacao("5000")), RegraScoreMinimo.MOTIVO);
    }

    @Test
    void valorAcimaDoLimite() {
        when(fatores.consultar("c")).thenReturn(new FatoresElegibilidade(800, new BigDecimal("4999.99"), false));

        assertNegada(motor.decidir(solicitacao("5000")), RegraLimiteDisponivel.MOTIVO);
    }

    @Test
    void cadeiaVaziaNaoEPermitida() {
        assertThatThrownBy(() -> new MotorDecisao(fatores, List.of(), Clock.systemUTC()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static void assertNegada(DecisaoTomada d, String motivo) {
        assertThat(d.decisao()).isEqualTo("NEGADA");
        assertThat(d.motivo()).isEqualTo(motivo);
    }

    private static SolicitacaoCriada solicitacao(String valor) {
        return new SolicitacaoCriada("e-1", "s-1", "c", "CARTAO-GOLD", new BigDecimal(valor), AGORA);
    }
}
