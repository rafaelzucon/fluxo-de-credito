package br.com.fluxocredito.solicitacao.config;

import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import software.amazon.awssdk.services.sns.SnsClient;
import tools.jackson.databind.json.JsonMapper;

import br.com.fluxocredito.solicitacao.aplicacao.porta.PublicadorDecisaoCredito;
import br.com.fluxocredito.solicitacao.aplicacao.porta.PublicadorSolicitacaoCriada;
import br.com.fluxocredito.solicitacao.infra.kafka.PublicadorSolicitacaoCriadaKafka;
import br.com.fluxocredito.solicitacao.infra.resiliencia.PublicadorDecisaoComCircuitBreaker;
import br.com.fluxocredito.solicitacao.infra.resiliencia.PublicadorSolicitacaoCriadaComCircuitBreaker;
import br.com.fluxocredito.solicitacao.infra.sns.PublicadorDecisaoSns;

/**
 * Composição das portas de saída: cada bean é o adapter de infraestrutura envolvido pelo decorator de circuit
 * breaker. Só os decorators são beans, para que a aplicação nunca receba um publicador desprotegido.
 */
@Configuration(proxyBeanMethods = false)
public class PublicadoresConfig {

    @Bean
    PublicadorSolicitacaoCriada publicadorSolicitacaoCriada(KafkaTemplate<String, String> kafka, JsonMapper json,
                                                            AppProperties props, CircuitBreakerRegistry registry) {
        return new PublicadorSolicitacaoCriadaComCircuitBreaker(
                new PublicadorSolicitacaoCriadaKafka(kafka, json, props),
                registry.circuitBreaker(CircuitBreakers.KAFKA_PRODUCER));
    }

    @Bean
    PublicadorDecisaoCredito publicadorDecisaoCredito(SnsClient sns, JsonMapper json, AppProperties props,
                                                      CircuitBreakerRegistry registry) {
        return new PublicadorDecisaoComCircuitBreaker(
                new PublicadorDecisaoSns(sns, json, props),
                registry.circuitBreaker(CircuitBreakers.SNS_PUBLISHER));
    }
}
