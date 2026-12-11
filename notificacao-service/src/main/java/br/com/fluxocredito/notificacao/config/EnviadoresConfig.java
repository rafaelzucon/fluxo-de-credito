package br.com.fluxocredito.notificacao.config;

import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.web.client.RestClient;

import br.com.fluxocredito.notificacao.aplicacao.EnviadorNotificacao;
import br.com.fluxocredito.notificacao.dominio.ModeloMensagemEmail;
import br.com.fluxocredito.notificacao.dominio.ModeloMensagemPush;
import br.com.fluxocredito.notificacao.infra.email.EnviadorEmail;
import br.com.fluxocredito.notificacao.infra.push.EnviadorPush;
import br.com.fluxocredito.notificacao.infra.resiliencia.EnviadorNotificacaoComCircuitBreaker;

/**
 * Composição das estratégias de envio: cada canal é o adapter do provedor, com o seu modelo de mensagem
 * (Template Method), envolvido pelo decorator de circuit breaker. Só os decorators são beans, então o
 * ProcessadorNotificacao recebe exatamente um enviador protegido por canal.
 */
@Configuration(proxyBeanMethods = false)
public class EnviadoresConfig {

    @Bean
    EnviadorNotificacao enviadorEmail(JavaMailSender mailSender, AppProperties props, CircuitBreakerRegistry registry) {
        return new EnviadorNotificacaoComCircuitBreaker(
                new EnviadorEmail(mailSender, props, new ModeloMensagemEmail()), registry);
    }

    @Bean
    EnviadorNotificacao enviadorPush(@Qualifier("pushRestClient") RestClient restClient,
                                     CircuitBreakerRegistry registry) {
        return new EnviadorNotificacaoComCircuitBreaker(new EnviadorPush(restClient, new ModeloMensagemPush()), registry);
    }
}
