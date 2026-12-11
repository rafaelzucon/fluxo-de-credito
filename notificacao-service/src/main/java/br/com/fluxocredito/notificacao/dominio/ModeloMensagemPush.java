package br.com.fluxocredito.notificacao.dominio;

/** Formato do push: título e corpo curtos para caber na notificação do celular. */
public class ModeloMensagemPush extends ModeloMensagem {

    @Override
    protected String titulo(DecisaoCredito d) {
        return switch (d.decisao()) {
            case APROVADA -> "Crédito aprovado";
            case NEGADA -> "Crédito não aprovado";
        };
    }

    @Override
    protected String corpoAprovada(DecisaoCredito d, String valor) {
        return "%s de %s aprovado.".formatted(d.produtoCodigo(), valor);
    }

    @Override
    protected String corpoNegada(DecisaoCredito d, String valor) {
        return "%s de %s não aprovado. Motivo: %s.".formatted(d.produtoCodigo(), valor, d.motivo());
    }
}
