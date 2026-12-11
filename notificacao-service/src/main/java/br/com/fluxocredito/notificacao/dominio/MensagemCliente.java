package br.com.fluxocredito.notificacao.dominio;

/** Texto enviado ao cliente. É montado por um ModeloMensagem, que define o formato de cada canal. */
public record MensagemCliente(String titulo, String corpo) {
}
