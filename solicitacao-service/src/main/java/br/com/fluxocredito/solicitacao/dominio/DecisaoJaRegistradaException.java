package br.com.fluxocredito.solicitacao.dominio;

/**
 * Uma decisão chegou para uma solicitação que já foi decidida. Não adianta tentar de novo: o consumer de
 * decisao-tomada exclui esta exceção do retry e a mensagem vai direto para o dead letter topic.
 */
public class DecisaoJaRegistradaException extends RuntimeException {

    public DecisaoJaRegistradaException(String solicitacaoId, StatusSolicitacao statusAtual, Decisao recebida) {
        super("Solicitação %s já está %s; decisão %s descartada".formatted(solicitacaoId, statusAtual, recebida));
    }
}
