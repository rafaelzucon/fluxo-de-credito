package br.com.fluxocredito.notificacao.dominio;

import java.math.BigDecimal;
import java.text.NumberFormat;
import java.util.Locale;

/**
 * Template Method: {@link #montar(DecisaoCredito)} define a sequência fixa (formatar o valor, escolher o texto
 * pela decisão, acrescentar o rodapé) e cada canal preenche os passos com o seu formato.
 */
public abstract class ModeloMensagem {

    private static final Locale PT_BR = Locale.of("pt", "BR");

    public final MensagemCliente montar(DecisaoCredito decisao) {
        String valor = formatarValor(decisao.valorSolicitado());
        String corpo = switch (decisao.decisao()) {
            case APROVADA -> corpoAprovada(decisao, valor);
            case NEGADA -> corpoNegada(decisao, valor);
        };
        return new MensagemCliente(titulo(decisao), corpo + rodape(decisao));
    }

    /** Passo obrigatório: texto da aprovação. */
    protected abstract String corpoAprovada(DecisaoCredito decisao, String valorFormatado);

    /** Passo obrigatório: texto da negação, com o motivo. */
    protected abstract String corpoNegada(DecisaoCredito decisao, String valorFormatado);

    /** Hook: título padrão; o canal pode encurtar ou personalizar. */
    protected String titulo(DecisaoCredito decisao) {
        return switch (decisao.decisao()) {
            case APROVADA -> "Sua solicitação de crédito foi aprovada";
            case NEGADA -> "Resposta da sua solicitação de crédito";
        };
    }

    /** Hook: rodapé padrão com o protocolo. */
    protected String rodape(DecisaoCredito decisao) {
        return " Protocolo: " + decisao.solicitacaoId() + ".";
    }

    private static String formatarValor(BigDecimal valor) {
        return NumberFormat.getCurrencyInstance(PT_BR).format(valor);
    }
}
