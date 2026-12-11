package br.com.fluxocredito.notificacao.infra.email;

import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;

import br.com.fluxocredito.notificacao.aplicacao.EnviadorNotificacao;
import br.com.fluxocredito.notificacao.config.AppProperties;
import br.com.fluxocredito.notificacao.dominio.Canal;
import br.com.fluxocredito.notificacao.dominio.DecisaoCredito;
import br.com.fluxocredito.notificacao.dominio.MensagemCliente;
import br.com.fluxocredito.notificacao.dominio.ModeloMensagem;

/**
 * Adapter + Strategy do canal e-mail sobre o JavaMailSender. O circuit breaker email-provider é aplicado pelo
 * decorator EnviadorNotificacaoComCircuitBreaker (montado em EnviadoresConfig).
 */
public class EnviadorEmail implements EnviadorNotificacao {

    private final JavaMailSender mailSender;
    private final String remetente;
    private final ModeloMensagem modelo;

    public EnviadorEmail(JavaMailSender mailSender, AppProperties props, ModeloMensagem modelo) {
        this.mailSender = mailSender;
        this.remetente = props.email().remetente();
        this.modelo = modelo;
    }

    @Override
    public Canal canal() {
        return Canal.EMAIL;
    }

    @Override
    public void enviar(DecisaoCredito decisao) {
        MensagemCliente mensagem = modelo.montar(decisao);
        var email = new SimpleMailMessage();
        email.setFrom(remetente);
        email.setTo(decisao.email());
        email.setSubject(mensagem.titulo());
        email.setText(mensagem.corpo());
        mailSender.send(email);
    }
}
