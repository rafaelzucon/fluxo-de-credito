package br.com.fluxocredito.notificacao.dominio;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import br.com.fluxocredito.notificacao.Fixtures;

class ModeloMensagemTest {

    @Nested
    class Email {

        private final ModeloMensagem modelo = new ModeloMensagemEmail();

        @Test
        void aprovada() {
            MensagemCliente m = modelo.montar(Fixtures.decisao(Decisao.APROVADA));

            assertThat(m.titulo()).isEqualTo("Sua solicitação de crédito foi aprovada");
            assertThat(m.corpo())
                    .startsWith("Olá,")
                    .contains("CARTAO-GOLD", "R$", "5.000,00", "foi aprovada", "Protocolo: sol-1.")
                    .endsWith("Este é um e-mail automático. Por favor, não responda.")
                    .doesNotContain("Motivo");
        }

        @Test
        void negadaInformaOMotivo() {
            MensagemCliente m = modelo.montar(Fixtures.decisao(Decisao.NEGADA));

            assertThat(m.titulo()).isEqualTo("Resposta da sua solicitação de crédito");
            assertThat(m.corpo()).contains("não foi aprovada", "Motivo: Score insuficiente", "Protocolo: sol-1.");
        }
    }

    @Nested
    class Push {

        private final ModeloMensagem modelo = new ModeloMensagemPush();

        @Test
        void aprovadaCurta() {
            MensagemCliente m = modelo.montar(Fixtures.decisao(Decisao.APROVADA));

            assertThat(m.titulo()).isEqualTo("Crédito aprovado");
            assertThat(m.corpo())
                    .contains("CARTAO-GOLD", "5.000,00", "aprovado", "Protocolo: sol-1.")
                    .doesNotContain("Olá", "\n", "Motivo");
        }

        @Test
        void negadaCurtaInformaOMotivo() {
            MensagemCliente m = modelo.montar(Fixtures.decisao(Decisao.NEGADA));

            assertThat(m.titulo()).isEqualTo("Crédito não aprovado");
            assertThat(m.corpo()).contains("não aprovado", "Motivo: Score insuficiente", "Protocolo: sol-1.");
        }

        @Test
        void eMaisCurtaQueOEmail() {
            DecisaoCredito d = Fixtures.decisao(Decisao.NEGADA);

            assertThat(modelo.montar(d).corpo().length())
                    .isLessThan(new ModeloMensagemEmail().montar(d).corpo().length());
        }
    }
}
