package br.com.fluxocredito.solicitacao.dominio;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

@Entity
@Table(name = "solicitacao")
public class Solicitacao {

    @Id
    @Column(length = 36)
    private String id;

    @Column(name = "cliente_id", nullable = false)
    private String clienteId;

    @Column(name = "produto_codigo", nullable = false)
    private String produtoCodigo;

    @Column(name = "valor_solicitado", nullable = false, precision = 15, scale = 2)
    private BigDecimal valorSolicitado;

    @Column(nullable = false)
    private String email;

    @Column(name = "token_dispositivo", nullable = false)
    private String tokenDispositivo;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private StatusSolicitacao status;

    @Column(name = "motivo_decisao")
    private String motivoDecisao;

    @Column(name = "criado_em", nullable = false)
    private Instant criadoEm;

    @Column(name = "atualizado_em", nullable = false)
    private Instant atualizadoEm;

    @Version
    private Long versao;

    protected Solicitacao() {
    }

    public static Builder builder() {
        return new Builder();
    }

    public void marcarPendentePublicacao(Instant agora) {
        if (status == StatusSolicitacao.PENDENTE) {
            status = StatusSolicitacao.PENDENTE_PUBLICACAO;
            atualizadoEm = agora;
        }
    }

    public void marcarPublicada(Instant agora) {
        if (status == StatusSolicitacao.PENDENTE_PUBLICACAO) {
            status = StatusSolicitacao.PENDENTE;
            atualizadoEm = agora;
        }
    }

    /**
     * Registra a decisão do motor de crédito. Só é aceita enquanto a solicitação aguarda decisão
     * (PENDENTE ou PENDENTE_PUBLICACAO): uma solicitação já decidida não muda de resultado.
     *
     * @throws DecisaoJaRegistradaException se a solicitação já foi decidida
     */
    public void registrarDecisao(Decisao decisao, String motivo, Instant agora) {
        Objects.requireNonNull(decisao);
        if (!status.podeReceberDecisao()) {
            throw new DecisaoJaRegistradaException(id, status, decisao);
        }
        status = decisao.paraStatus();
        motivoDecisao = motivo;
        atualizadoEm = agora;
    }

    public String getId() {
        return id;
    }

    public String getClienteId() {
        return clienteId;
    }

    public String getProdutoCodigo() {
        return produtoCodigo;
    }

    public BigDecimal getValorSolicitado() {
        return valorSolicitado;
    }

    public String getEmail() {
        return email;
    }

    public String getTokenDispositivo() {
        return tokenDispositivo;
    }

    public StatusSolicitacao getStatus() {
        return status;
    }

    public String getMotivoDecisao() {
        return motivoDecisao;
    }

    public Instant getCriadoEm() {
        return criadoEm;
    }

    public Instant getAtualizadoEm() {
        return atualizadoEm;
    }

    /**
     * Builder: monta uma solicitação nova, sempre com id gerado, status PENDENTE e atualizadoEm = criadoEm.
     * Valida os campos obrigatórios e o valor no build(), para que nenhuma instância inválida exista.
     */
    public static final class Builder {

        private String clienteId;
        private String produtoCodigo;
        private BigDecimal valorSolicitado;
        private String email;
        private String tokenDispositivo;
        private Instant criadoEm;

        private Builder() {
        }

        public Builder clienteId(String clienteId) {
            this.clienteId = clienteId;
            return this;
        }

        public Builder produtoCodigo(String produtoCodigo) {
            this.produtoCodigo = produtoCodigo;
            return this;
        }

        public Builder valorSolicitado(BigDecimal valorSolicitado) {
            this.valorSolicitado = valorSolicitado;
            return this;
        }

        public Builder email(String email) {
            this.email = email;
            return this;
        }

        public Builder tokenDispositivo(String tokenDispositivo) {
            this.tokenDispositivo = tokenDispositivo;
            return this;
        }

        public Builder criadoEm(Instant criadoEm) {
            this.criadoEm = criadoEm;
            return this;
        }

        public Solicitacao build() {
            var s = new Solicitacao();
            s.id = UUID.randomUUID().toString();
            s.clienteId = Objects.requireNonNull(clienteId, "clienteId");
            s.produtoCodigo = Objects.requireNonNull(produtoCodigo, "produtoCodigo");
            s.valorSolicitado = Objects.requireNonNull(valorSolicitado, "valorSolicitado");
            if (valorSolicitado.signum() <= 0) {
                throw new IllegalArgumentException("valorSolicitado deve ser positivo: " + valorSolicitado);
            }
            s.email = Objects.requireNonNull(email, "email");
            s.tokenDispositivo = Objects.requireNonNull(tokenDispositivo, "tokenDispositivo");
            s.criadoEm = Objects.requireNonNull(criadoEm, "criadoEm");
            s.atualizadoEm = criadoEm;
            s.status = StatusSolicitacao.PENDENTE;
            return s;
        }
    }
}
