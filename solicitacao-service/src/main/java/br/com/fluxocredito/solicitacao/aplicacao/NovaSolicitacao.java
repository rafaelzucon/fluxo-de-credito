package br.com.fluxocredito.solicitacao.aplicacao;

import java.math.BigDecimal;

/** Comando de criação de solicitação. Desacopla a camada de aplicação do contrato HTTP (NovaSolicitacaoRequest). */
public record NovaSolicitacao(
        String clienteId,
        String produtoCodigo,
        BigDecimal valorSolicitado,
        String email,
        String tokenDispositivo) {
}
