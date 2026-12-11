package br.com.fluxocredito.solicitacao.aplicacao;

import java.time.Clock;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import br.com.fluxocredito.solicitacao.aplicacao.porta.PublicadorDecisaoCredito;
import br.com.fluxocredito.solicitacao.dominio.Solicitacao;
import br.com.fluxocredito.solicitacao.dominio.SolicitacaoNaoEncontradaException;
import br.com.fluxocredito.solicitacao.dominio.SolicitacaoRepository;
import br.com.fluxocredito.solicitacao.eventos.DecisaoCredito;
import br.com.fluxocredito.solicitacao.eventos.DecisaoTomada;
import br.com.fluxocredito.solicitacao.infra.idempotencia.RegistroIdempotencia;

/**
 * Processa a DecisaoTomada numa única transação: grava a chave de idempotência (UNIQUE), atualiza o status
 * e publica a decisão pela porta PublicadorDecisaoCredito (SNS protegido pelo circuit breaker sns-publisher).
 * Se a publicação falhar ou o circuito estiver aberto, o rollback libera a chave para a próxima tentativa.
 * Uma decisão para solicitação já decidida lança DecisaoJaRegistradaException, que vai direto para o DLT.
 */
@Service
public class ProcessadorDecisao {

    private static final Logger log = LoggerFactory.getLogger(ProcessadorDecisao.class);

    private final RegistroIdempotencia idempotencia;
    private final SolicitacaoRepository repository;
    private final PublicadorDecisaoCredito publicador;
    private final Clock clock;

    public ProcessadorDecisao(RegistroIdempotencia idempotencia, SolicitacaoRepository repository,
                              PublicadorDecisaoCredito publicador, Clock clock) {
        this.idempotencia = idempotencia;
        this.repository = repository;
        this.publicador = publicador;
        this.clock = clock;
    }

    @Transactional
    public void processar(DecisaoTomada decisao) {
        String chave = "decisao-tomada:" + decisao.solicitacaoId();
        if (!idempotencia.registrar(chave)) {
            log.info("Decisão da solicitação {} já processada; mensagem duplicada ignorada", decisao.solicitacaoId());
            return;
        }
        Solicitacao solicitacao = repository.findById(decisao.solicitacaoId())
                .orElseThrow(() -> new SolicitacaoNaoEncontradaException(decisao.solicitacaoId()));
        solicitacao.registrarDecisao(decisao.decisao(), decisao.motivo(), clock.instant());
        repository.saveAndFlush(solicitacao);
        publicador.publicar(DecisaoCredito.de(solicitacao, decisao));
        log.info("Solicitação {} atualizada para {} e decisão publicada", solicitacao.getId(), solicitacao.getStatus());
    }
}
