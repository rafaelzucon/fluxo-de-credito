package br.com.fluxocredito.notificacao.infra.email;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.mail.MailSendException;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;

import br.com.fluxocredito.notificacao.Fixtures;
import br.com.fluxocredito.notificacao.config.AppProperties;
import br.com.fluxocredito.notificacao.dominio.Canal;
import br.com.fluxocredito.notificacao.dominio.Decisao;
import br.com.fluxocredito.notificacao.dominio.ModeloMensagemEmail;

class EnviadorEmailTest {

    private final JavaMailSender mailSender = mock(JavaMailSender.class);
    private final EnviadorEmail enviador = new EnviadorEmail(mailSender,
            new AppProperties(null, new AppProperties.Email("nao-responda@teste.com"), null, null),
            new ModeloMensagemEmail());

    @Test
    void enviaEmailAoClienteComOModeloDoCanal() {
        enviador.enviar(Fixtures.decisao(Decisao.APROVADA));

        var email = ArgumentCaptor.forClass(SimpleMailMessage.class);
        verify(mailSender).send(email.capture());
        assertThat(email.getValue().getFrom()).isEqualTo("nao-responda@teste.com");
        assertThat(email.getValue().getTo()).containsExactly("cliente@exemplo.com");
        assertThat(email.getValue().getSubject()).isEqualTo("Sua solicitação de crédito foi aprovada");
        assertThat(email.getValue().getText()).startsWith("Olá,").contains("Protocolo: sol-1.");
        assertThat(enviador.canal()).isEqualTo(Canal.EMAIL);
    }

    @Test
    void falhaDoSmtpPropaga() {
        doThrow(new MailSendException("smtp fora")).when(mailSender).send(any(SimpleMailMessage.class));

        assertThatThrownBy(() -> enviador.enviar(Fixtures.decisao(Decisao.NEGADA)))
                .isInstanceOf(MailSendException.class);
    }
}
