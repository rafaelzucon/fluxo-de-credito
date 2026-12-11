package br.com.fluxocredito.motor.regras;

import java.util.Optional;

import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import br.com.fluxocredito.motor.FatoresElegibilidade;
import br.com.fluxocredito.motor.SolicitacaoCriada;

/** Primeiro elo: cliente com restrição cadastral é negado, independentemente de score e limite. */
@Component
@Order(1)
public class RegraRestricaoCadastral extends RegraElegibilidade {

    public static final String MOTIVO = "Restrição cadastral";

    @Override
    protected Optional<String> verificar(SolicitacaoCriada solicitacao, FatoresElegibilidade fatores) {
        return fatores.restricaoCadastral() ? Optional.of(MOTIVO) : Optional.empty();
    }
}
