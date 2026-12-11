package br.com.fluxocredito.notificacao.dominio;

/** Formato do e-mail: texto completo, com saudação, quebras de linha e aviso de e-mail automático. */
public class ModeloMensagemEmail extends ModeloMensagem {

    @Override
    protected String corpoAprovada(DecisaoCredito d, String valor) {
        return "Olá,\n\nBoa notícia! Sua solicitação do produto %s no valor de %s foi aprovada."
                .formatted(d.produtoCodigo(), valor);
    }

    @Override
    protected String corpoNegada(DecisaoCredito d, String valor) {
        return "Olá,\n\nSua solicitação do produto %s no valor de %s não foi aprovada neste momento.\nMotivo: %s."
                .formatted(d.produtoCodigo(), valor, d.motivo());
    }

    @Override
    protected String rodape(DecisaoCredito d) {
        return "\n\nProtocolo: %s.\n\nEste é um e-mail automático. Por favor, não responda.".formatted(d.solicitacaoId());
    }
}
