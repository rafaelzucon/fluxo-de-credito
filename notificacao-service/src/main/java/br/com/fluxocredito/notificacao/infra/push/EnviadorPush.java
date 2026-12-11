package br.com.fluxocredito.notificacao.infra.push;

import java.util.Map;

import org.springframework.http.MediaType;
import org.springframework.web.client.RestClient;

import br.com.fluxocredito.notificacao.aplicacao.EnviadorNotificacao;
import br.com.fluxocredito.notificacao.dominio.Canal;
import br.com.fluxocredito.notificacao.dominio.DecisaoCredito;
import br.com.fluxocredito.notificacao.dominio.MensagemCliente;
import br.com.fluxocredito.notificacao.dominio.ModeloMensagem;

/**
 * Adapter + Strategy do canal push sobre o provedor HTTP. O circuit breaker push-provider é aplicado pelo
 * decorator EnviadorNotificacaoComCircuitBreaker (montado em EnviadoresConfig).
 */
public class EnviadorPush implements EnviadorNotificacao {

    static final String CAMINHO = "/v1/push";

    private final RestClient restClient;
    private final ModeloMensagem modelo;

    public EnviadorPush(RestClient restClient, ModeloMensagem modelo) {
        this.restClient = restClient;
        this.modelo = modelo;
    }

    @Override
    public Canal canal() {
        return Canal.PUSH;
    }

    @Override
    public void enviar(DecisaoCredito decisao) {
        MensagemCliente mensagem = modelo.montar(decisao);
        var push = new NotificacaoPush(decisao.tokenDispositivo(), mensagem.titulo(), mensagem.corpo(),
                Map.of("solicitacaoId", decisao.solicitacaoId(), "decisao", decisao.decisao().name()));
        restClient.post()
                .uri(CAMINHO)
                .contentType(MediaType.APPLICATION_JSON)
                .body(push)
                .retrieve()
                .toBodilessEntity();
    }
}
