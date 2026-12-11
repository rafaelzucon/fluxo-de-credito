package br.com.fluxocredito.motor;

import java.time.Clock;
import java.util.List;
import java.util.UUID;

import org.springframework.stereotype.Component;

import br.com.fluxocredito.motor.regras.RegraElegibilidade;

/**
 * Regras de decisão do simulador do motor de crédito. As regras formam uma Chain of Responsibility, montada na
 * ordem de {@code @Order}: a primeira que negar define o motivo; se nenhuma negar, a solicitação é aprovada.
 * Para incluir uma regra, basta criar um {@code @Component} que estenda RegraElegibilidade com a ordem desejada.
 */
@Component
public class MotorDecisao {

    static final String MOTIVO_APROVACAO = "Cliente elegível";

    private final ConsultaFatoresElegibilidade fatores;
    private final RegraElegibilidade cadeia;
    private final Clock clock;

    public MotorDecisao(ConsultaFatoresElegibilidade fatores, List<RegraElegibilidade> regras, Clock clock) {
        this.fatores = fatores;
        this.cadeia = RegraElegibilidade.encadear(regras);
        this.clock = clock;
    }

    public DecisaoTomada decidir(SolicitacaoCriada solicitacao) {
        FatoresElegibilidade f = fatores.consultar(solicitacao.clienteId());
        return cadeia.avaliar(solicitacao, f)
                .map(motivo -> decisao(solicitacao, "NEGADA", motivo))
                .orElseGet(() -> decisao(solicitacao, "APROVADA", MOTIVO_APROVACAO));
    }

    private DecisaoTomada decisao(SolicitacaoCriada solicitacao, String decisao, String motivo) {
        return new DecisaoTomada(UUID.randomUUID().toString(), solicitacao.solicitacaoId(), decisao, motivo,
                clock.instant());
    }
}
