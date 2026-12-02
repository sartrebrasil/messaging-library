package com.example.messaging.spi;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Chama uma ação quando um prazo local vence, para os adapters cujo broker não tem lease (JMS, RabbitMQ): o
 * receiver conta o prazo e devolve a mensagem. Um por receiver; a ação roda numa virtual thread.
 *
 * <p>O agendador conta pelo relógio monotônico e pode acordar antes do prazo pelo {@link Instant#now()}: aí
 * reagenda, senão a mensagem ficaria presa até a session ou o channel fechar. Quem recebe a ação confere, com o
 * próprio lock, se o prazo ainda é o da mensagem: um prazo estendido tem outro timer, e o antigo chega velho.</p>
 */
public final class ExpiryTimer implements AutoCloseable {

    private final ScheduledExecutorService scheduler;

    public ExpiryTimer(String threadPrefix) {
        this.scheduler = Executors.newSingleThreadScheduledExecutor(Thread.ofVirtual().name(threadPrefix, 0).factory());
    }

    /** Roda {@code onDue} depois de {@code at}. Sem efeito depois de {@link #close()}. */
    public void schedule(Instant at, Runnable onDue) {
        long delay = Math.max(0, Duration.between(Instant.now(), at).toNanos());
        try {
            scheduler.schedule(() -> Thread.startVirtualThread(() -> fire(at, onDue)), delay, TimeUnit.NANOSECONDS);
        } catch (RejectedExecutionException e) {
            // fechado: o close do receiver devolve as mensagens
        }
    }

    private void fire(Instant at, Runnable onDue) {
        if (Instant.now().isBefore(at)) {
            schedule(at, onDue);
        } else {
            onDue.run();
        }
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
    }
}
