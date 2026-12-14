package br.com.fluxocredito.solicitacao;

import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.GenericContainer;

/** Utilitário dos testes de integração para executar comandos dentro de um container. */
final class Containers {

    private Containers() {
    }

    /** Executa o comando e devolve o stdout; falha o teste se o comando terminar com erro. */
    static String executar(GenericContainer<?> container, String... comando) {
        try {
            ExecResult resultado = container.execInContainer(comando);
            if (resultado.getExitCode() != 0) {
                throw new IllegalStateException("Comando %s falhou (%d): %s".formatted(String.join(" ", comando),
                        resultado.getExitCode(), resultado.getStderr()));
            }
            return resultado.getStdout();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
