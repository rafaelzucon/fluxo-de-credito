package br.com.fluxocredito.solicitacao.dominio;

import static br.com.fluxocredito.solicitacao.Fixtures.AGORA;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import br.com.fluxocredito.solicitacao.Fixtures;

class SolicitacaoTest {

    @Test
    void builderCriaSolicitacaoPendente() {
        Solicitacao s = Fixtures.solicitacao();

        assertThat(s.getId()).isNotBlank();
        assertThat(s.getStatus()).isEqualTo(StatusSolicitacao.PENDENTE);
        assertThat(s.getCriadoEm()).isEqualTo(AGORA);
        assertThat(s.getAtualizadoEm()).isEqualTo(AGORA);
        assertThat(s.getMotivoDecisao()).isNull();
    }

    @Test
    void builderGeraIdsDiferentes() {
        assertThat(Fixtures.solicitacao().getId()).isNotEqualTo(Fixtures.solicitacao().getId());
    }

    @Test
    void builderExigeCamposObrigatorios() {
        assertThatThrownBy(() -> Fixtures.builder().clienteId(null).build())
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("clienteId");
        assertThatThrownBy(() -> Fixtures.builder().criadoEm(null).build())
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("criadoEm");
    }

    @Test
    void builderRejeitaValorNaoPositivo() {
        assertThatThrownBy(() -> Fixtures.builder().valorSolicitado(BigDecimal.ZERO).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Fixtures.builder().valorSolicitado(new BigDecimal("-1")).build())
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void marcaPendentePublicacaoEDepoisPublicada() {
        Solicitacao s = Fixtures.solicitacao();

        s.marcarPendentePublicacao(AGORA.plusSeconds(1));
        assertThat(s.getStatus()).isEqualTo(StatusSolicitacao.PENDENTE_PUBLICACAO);

        s.marcarPublicada(AGORA.plusSeconds(2));
        assertThat(s.getStatus()).isEqualTo(StatusSolicitacao.PENDENTE);
        assertThat(s.getAtualizadoEm()).isEqualTo(AGORA.plusSeconds(2));
    }

    @Test
    void naoVoltaParaPendenteDepoisDeDecidida() {
        Solicitacao s = Fixtures.solicitacao();
        s.marcarPendentePublicacao(AGORA);
        // a decisão pode chegar antes do job de republicação marcar a solicitação como publicada
        s.registrarDecisao(Decisao.APROVADA, "ok", AGORA);

        s.marcarPublicada(AGORA.plusSeconds(1));
        s.marcarPendentePublicacao(AGORA.plusSeconds(1));

        assertThat(s.getStatus()).isEqualTo(StatusSolicitacao.APROVADA);
    }

    @Test
    void registraDecisaoNegada() {
        Solicitacao s = Fixtures.solicitacao();

        s.registrarDecisao(Decisao.NEGADA, "Score insuficiente", AGORA.plusSeconds(3));

        assertThat(s.getStatus()).isEqualTo(StatusSolicitacao.NEGADA);
        assertThat(s.getMotivoDecisao()).isEqualTo("Score insuficiente");
        assertThat(s.getAtualizadoEm()).isEqualTo(AGORA.plusSeconds(3));
    }

    @Test
    void aceitaDecisaoEmPendentePublicacao() {
        Solicitacao s = Fixtures.solicitacao();
        s.marcarPendentePublicacao(AGORA);

        s.registrarDecisao(Decisao.APROVADA, "Cliente elegível", AGORA.plusSeconds(1));

        assertThat(s.getStatus()).isEqualTo(StatusSolicitacao.APROVADA);
    }

    @ParameterizedTest
    @EnumSource(Decisao.class)
    void solicitacaoDecididaNaoMudaDeResultado(Decisao primeira) {
        Solicitacao s = Fixtures.solicitacao();
        s.registrarDecisao(primeira, "primeira", AGORA.plusSeconds(1));

        for (Decisao segunda : Decisao.values()) {
            assertThatThrownBy(() -> s.registrarDecisao(segunda, "segunda", AGORA.plusSeconds(2)))
                    .isInstanceOf(DecisaoJaRegistradaException.class)
                    .hasMessageContaining(s.getId());
        }
        assertThat(s.getStatus()).isEqualTo(primeira.paraStatus());
        assertThat(s.getMotivoDecisao()).isEqualTo("primeira");
        assertThat(s.getAtualizadoEm()).isEqualTo(AGORA.plusSeconds(1));
    }

    @Test
    void somenteStatusPendentesRecebemDecisao() {
        assertThat(StatusSolicitacao.PENDENTE.podeReceberDecisao()).isTrue();
        assertThat(StatusSolicitacao.PENDENTE_PUBLICACAO.podeReceberDecisao()).isTrue();
        assertThat(StatusSolicitacao.APROVADA.podeReceberDecisao()).isFalse();
        assertThat(StatusSolicitacao.NEGADA.podeReceberDecisao()).isFalse();
    }
}
