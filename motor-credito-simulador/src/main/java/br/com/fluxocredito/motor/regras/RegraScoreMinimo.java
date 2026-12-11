package br.com.fluxocredito.motor.regras;

import java.util.Optional;

import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import br.com.fluxocredito.motor.FatoresElegibilidade;
import br.com.fluxocredito.motor.SolicitacaoCriada;

/** Segundo elo: score abaixo do mínimo é negado. */
@Component
@Order(2)
public class RegraScoreMinimo extends RegraElegibilidade {

    public static final int SCORE_MINIMO = 500;
    public static final String MOTIVO = "Score insuficiente";

    @Override
    protected Optional<String> verificar(SolicitacaoCriada solicitacao, FatoresElegibilidade fatores) {
        return fatores.score() < SCORE_MINIMO ? Optional.of(MOTIVO) : Optional.empty();
    }
}
