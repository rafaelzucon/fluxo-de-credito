package br.com.fluxocredito.motor.regras;

import java.util.Optional;

import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import br.com.fluxocredito.motor.FatoresElegibilidade;
import br.com.fluxocredito.motor.SolicitacaoCriada;

/** Terceiro elo: valor solicitado acima do limite disponível é negado (igual ao limite é aprovado). */
@Component
@Order(3)
public class RegraLimiteDisponivel extends RegraElegibilidade {

    public static final String MOTIVO = "Valor acima do limite disponível";

    @Override
    protected Optional<String> verificar(SolicitacaoCriada solicitacao, FatoresElegibilidade fatores) {
        return solicitacao.valorSolicitado().compareTo(fatores.limiteDisponivel()) > 0
                ? Optional.of(MOTIVO)
                : Optional.empty();
    }
}
