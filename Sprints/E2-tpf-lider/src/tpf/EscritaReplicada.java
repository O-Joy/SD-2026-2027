package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * Caminho de escrita replicada (Pessoa D, pontos 16, 17 e 18).
 *
 * 1. enviar(): o chunk selado entra no catálogo como SELADO, o ReplicaRegistry escolhe e reserva
 *    R réplicas e o STORE é publicado em tpf-r-<id> de cada uma.
 * 2. onAck(): valida o ACK; se for válido, conta a cópia no catálogo (DURAVEL a partir de
 *    max(W_MIN, ⌊R/2⌋+1) cópias).
 * 3. fimDaRonda(): ACK_TIMEOUT_MS depois de cada ronda, liberta as reservas das réplicas que não
 *    responderam e, se faltarem cópias, faz outra ronda só para as que faltam (até MAX_RONDAS).
 *
 * Threads: enviar() corre na thread que sela (dentro do LeaderBot.registar), onAck() na thread
 * do hub WebSocket e fimDaRonda() na thread "rondas". Por isso todos estes métodos são
 * synchronized (o mapa 'envios' só é usado com o lock deste objeto).
 */
public class EscritaReplicada {

    /** O que o líder sabe sobre o envio de um chunk. */
    private static final class Envio {
        final String chunkId;
        final long tamanho;                                // bytes do .bin
        String store;                                      // mensagem STORE (null quando acaba)
        final Set<String> tentadas = new HashSet<>();      // todas as réplicas a quem foi enviado STORE
        final Set<String> pendentes = new HashSet<>();     // enviado nesta ronda e ainda sem ACK
        int ronda = 0;
        ScheduledFuture<?> timeout;

        Envio(String chunkId, long tamanho, String store) {
            this.chunkId = chunkId;
            this.tamanho = tamanho;
            this.store = store;
        }
    }

    private final Catalog catalog;
    private final ReplicaRegistry registry;
    private final PubSubHub hub;
    private final RegistoLog registoLog;
    private final Map<String, Envio> envios = new HashMap<>();
    private final Set<String> reparacoesEmCurso = new HashSet<>();

    private final ScheduledExecutorService rondas = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "rondas");
        t.setDaemon(true);
        return t;
    });

    public EscritaReplicada(Catalog catalog, ReplicaRegistry registry, PubSubHub hub, RegistoLog registoLog) {
        this.catalog = catalog;
        this.registry = registry;
        this.hub = hub;
        this.registoLog = registoLog;
    }

    // ------------------------------------------------------------------ ponto 16

    /** Chamado logo depois de o chunk ser selado e gravado em selados/. */
    public synchronized void enviar(Sealed s, long lsnDe, long lsnAte) throws IOException {
        long tamanho = s.ciphertext().length;
        catalog.adicionar(s.chunkId(), lsnDe, lsnAte, tamanho);

        Base64.Encoder b64 = Base64.getEncoder();
        String store = "STORE;" + s.chunkId() + ";"
                + b64.encodeToString(s.cabecalho().getBytes(StandardCharsets.UTF_8)) + ";"
                + b64.encodeToString(s.ciphertext());

        Envio envio = new Envio(s.chunkId(), tamanho, store);
        envios.put(s.chunkId(), envio);
        novaRonda(envio, Wire.R);
    }

    // escolhe e reserva 'emFalta' réplicas (excluindo as já tentadas), publica o STORE
    // e agenda o fim da ronda para daqui a ACK_TIMEOUT_MS
    private void novaRonda(Envio envio, int emFalta) {
        envio.ronda++;
        List<String> escolhidas = registry.reserveAndChoose(envio.chunkId, envio.tamanho, emFalta, envio.tentadas);

        if (escolhidas.size() < emFalta) {
            evento("SUBREPLICADO", envio.chunkId + " ronda=" + envio.ronda
                    + " pedidas=" + emFalta + " escolhidas=" + escolhidas.size());
        }
        for (String id : escolhidas) {
            envio.tentadas.add(id);
            envio.pendentes.add(id);
            hub.publish("tpf-r-" + id, envio.store);
            evento("STORE", envio.chunkId + " -> " + id + " ronda=" + envio.ronda);
        }
        String chunkId = envio.chunkId;
        envio.timeout = rondas.schedule(() -> fimDaRonda(chunkId), Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    // ------------------------------------------------------------------ ponto 17

    /** ACK;<id>;<chunkId>;<sha256>, com o id autenticado da ligação que o enviou. */
    public synchronized void onAck(String idAutenticado, String mensagem) {
        String[] p = mensagem.split(";");
        if (p.length != 4) {
            evento("ACK-REJEITADO", "mal formado de " + idAutenticado + ": " + mensagem);
            return;
        }
        String idAck = p[1], chunkId = p[2], hash = p[3];

        if (!idAck.equals(idAutenticado)) {
            evento("ACK-REJEITADO", chunkId + " id do ACK " + idAck + " != id da ligação " + idAutenticado);
            return;
        }
        if (!hash.equals(chunkId)) {
            evento("ACK-REJEITADO", chunkId + " de " + idAutenticado + ": hash " + hash + " != chunkId");
            return;
        }
        Envio envio = envios.get(chunkId);
        if (envio == null || !envio.tentadas.contains(idAutenticado)) {
            evento("ACK-REJEITADO", chunkId + " de " + idAutenticado + ": não lhe foi enviado STORE deste chunk");
            return;
        }

        // ACK válido. Se ainda estava pendente, a reserva passa a usado;
        // se chegou depois do fim da ronda, a reserva já foi libertada.
        if (envio.pendentes.remove(idAutenticado)) {
            registry.confirmarReserva(idAutenticado, envio.tamanho);
            reparacoesEmCurso.remove(chunkId + ":" + idAutenticado);
        }
        try {
            boolean passouADuravel = catalog.confirmar(chunkId, idAutenticado);
            int copias = catalog.copias(chunkId);
            evento("ACK", chunkId + " de " + idAutenticado + " copias=" + copias + "/" + Wire.R);
            if (passouADuravel) {
                evento("DURAVEL", chunkId + " copias=" + copias + " (mínimo " + Wire.minAcksParaDuravel(Wire.R) + ")");
            }
            if (copias >= Wire.R && envio.store != null) {
                terminar(envio);                           // já tem as R cópias: não é preciso esperar
            }
            
        } catch (IOException e) {
            evento("ERRO", "catálogo: " + e.getMessage());
        }
    }

    // ------------------------------------------------------------------ ponto 18

    // corre na thread "rondas", ACK_TIMEOUT_MS depois de cada ronda
    private synchronized void fimDaRonda(String chunkId) {
        Envio envio = envios.get(chunkId);
        if (envio == null || envio.store == null) return;   // já terminou

        // as réplicas que não responderam a tempo devolvem o espaço reservado
        for (String id : envio.pendentes) registry.libertar(id, envio.tamanho);
        envio.pendentes.clear();

        int copias = catalog.copias(chunkId);
        if (copias >= Wire.R) {
            terminar(envio);
        } else if (envio.ronda < Wire.MAX_RONDAS) {
            // continua mesmo que o chunk já seja DURAVEL: o objetivo são R cópias
            evento("RONDA", chunkId + " ronda=" + (envio.ronda + 1) + " copias=" + copias + " em falta=" + (Wire.R - copias));
            novaRonda(envio, Wire.R - copias);
        } else {
            evento("SUBREPLICADO", chunkId + " copias=" + copias + "/" + Wire.R + " depois de " + envio.ronda + " rondas");
            terminar(envio);
        }
    }

    // acabou o envio deste chunk: cancela o timeout e liberta a mensagem STORE (que é grande).
    // A entrada fica no mapa para ainda aceitar ACK atrasados das réplicas tentadas.
    private void terminar(Envio envio) {
        if (envio.timeout != null) envio.timeout.cancel(false);
        for (String id : envio.pendentes) registry.libertar(id, envio.tamanho);
        envio.pendentes.clear();
        envio.store = null;
    }


    // --- COLAR AQUI OS 4 MÉTODOS (Pessoa C) ---

    /**
     * Envia um STORE de reparação para um destino já reservado em ReplicaRegistry.
     * Regista o envio em 'envios' para o ACK seguir exatamente o mesmo caminho da E2-03.
     */
    public synchronized void enviarReparacao(Sealed s, String destino) {
        String chunkId = s.chunkId();
        long tamanho = s.ciphertext().length;

        Base64.Encoder b64 = Base64.getEncoder();
        String store = "STORE;" + chunkId + ";"
                + b64.encodeToString(s.cabecalho().getBytes(StandardCharsets.UTF_8)) + ";"
                + b64.encodeToString(s.ciphertext());

        Envio envio = envios.computeIfAbsent(chunkId, id -> new Envio(id, tamanho, null));
        envio.tentadas.add(destino);
        envio.pendentes.add(destino);
        reparacoesEmCurso.add(chunkId + ":" + destino);

        hub.publish("tpf-r-" + destino, store);
        rondas.schedule(() -> fimDaReparacao(chunkId, destino), Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    private synchronized void fimDaReparacao(String chunkId, String destino) {
        reparacoesEmCurso.remove(chunkId + ":" + destino);
        Envio envio = envios.get(chunkId);
        if (envio != null && envio.pendentes.remove(destino)) {
            registry.libertar(destino, envio.tamanho);
        }
    }

    /** Réplicas que ainda têm um STORE pendente (em curso) para este chunk. */
    public synchronized Set<String> pendentesDe(String chunkId) {
        Envio envio = envios.get(chunkId);
        return envio == null ? Set.of() : Set.copyOf(envio.pendentes);
    }

    /** Número de reparações em curso a aguardar ACK (para o /estado). */
    public synchronized int reparacoesEmCurso() {
        return reparacoesEmCurso.size();
    }


    private void evento(String tipo, String detalhe) {
        System.out.println("[" + tipo + "] " + detalhe);
        try {
            registoLog.registarEvento(Instant.now().toString(), tipo, detalhe);
        } catch (IOException e) {
            System.err.println("Erro ao registar evento " + tipo + ": " + e.getMessage());
        }
    }
}