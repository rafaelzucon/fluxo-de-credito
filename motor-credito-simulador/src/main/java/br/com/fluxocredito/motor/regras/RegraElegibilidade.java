package br.com.fluxocredito.motor.regras;

import java.util.List;
import java.util.Optional;

import br.com.fluxocredito.motor.FatoresElegibilidade;
import br.com.fluxocredito.motor.SolicitacaoCriada;

/**
 * Chain of Responsibility: cada regra verifica um critério de elegibilidade. Se a regra nega, a cadeia para e
 * devolve o motivo; se aprova, passa a solicitação para a próxima. Chegar ao fim da cadeia significa aprovação.
 */
public abstract class RegraElegibilidade {

    private RegraElegibilidade proxima;

    /**
     * Monta a cadeia na ordem da lista (no Spring, a ordem de {@code @Order}) e devolve o primeiro elo.
     *
     * @throws IllegalArgumentException se a lista estiver vazia
     */
    public static RegraElegibilidade encadear(List<? extends RegraElegibilidade> regras) {
        if (regras.isEmpty()) {
            throw new IllegalArgumentException("A cadeia de regras de elegibilidade não pode estar vazia");
        }
        for (int i = 0; i < regras.size(); i++) {
            RegraElegibilidade atual = regras.get(i);
            atual.proxima = i + 1 < regras.size() ? regras.get(i + 1) : null;
        }
        return regras.getFirst();
    }

    /** @return o motivo da negação, ou vazio se nenhuma regra da cadeia negou */
    public final Optional<String> avaliar(SolicitacaoCriada solicitacao, FatoresElegibilidade fatores) {
        Optional<String> motivo = verificar(solicitacao, fatores);
        if (motivo.isPresent() || proxima == null) {
            return motivo;
        }
        return proxima.avaliar(solicitacao, fatores);
    }

    /** @return o motivo da negação se esta regra nega a solicitação; vazio para seguir para a próxima regra */
    protected abstract Optional<String> verificar(SolicitacaoCriada solicitacao, FatoresElegibilidade fatores);
}
