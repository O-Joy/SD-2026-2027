package tpf;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;

/**
 * O que o líder sabe de cada réplica: estado, quota, usados, reservados e último HB.
 *
 * Threads que entram aqui:
 *   - thread do PubSubHub (WebSocket)  -> onHeartbeat
 *   - thread "monitor" (agendada)      -> atualizarEstados
 *   - thread que sela (D)              -> reserveAndChoose
 *   - thread dos ACK / timeouts (D)    -> confirmarReserva, libertar
 *   - thread do JDA                    -> snapshot (/estado), remover (/replica-remover)
 * Por isso TODOS os métodos públicos são synchronized no mesmo objeto (this).
 */
public class ReplicaRegistry {

    /** Dados de uma réplica. Só é lido/alterado com o lock do registry. */
    private static final class InfoReplica {
        final HeartbeatMonitor monitor;
        long quota;
        long usados;
        long reservados;

        InfoReplica(HeartbeatMonitor monitor) { this.monitor = monitor; }

        long livre() { return quota - usados - reservados; }
    }

    /** Cópia imutável para mostrar no /estado (não expõe o estado interno). */
    public record Vista(String id, HeartbeatMonitor.Estado estado, long usados, long quota,
                        long reservados, long livre, long ultimoHbMs) {}

    // TreeMap: iteração por id, ajuda a que logs e /estado saiam sempre pela mesma ordem
    private final Map<String, InfoReplica> replicas = new TreeMap<>();
    private final Consumer<String> log;

    public ReplicaRegistry(Consumer<String> log) {
        this.log = log;
    }

    // ------------------------------------------------------------------ heartbeats

    /** HB;<id>;<usados>;<quota> — o id já é o id AUTENTICADO da ligação. */
    public synchronized void onHeartbeat(String id, long usados, long quota, long agoraMs) {
        InfoReplica r = replicas.get(id);
        if (r == null) {
            r = new InfoReplica(new HeartbeatMonitor(id, agoraMs, log));
            replicas.put(id, r);
            log.accept("ESTADO " + id + " NOVA -> VIVA");
        }
        r.quota = quota;
        r.usados = usados;
        r.monitor.onHeartbeat(agoraMs);
    }

    /** Chamado periodicamente: aplica SUSPEITA_MS e MORTA_MS a todas as réplicas. */
    public synchronized void atualizarEstados(long agoraMs) {
        for (InfoReplica r : replicas.values()) {
            r.monitor.atualizarEstado(agoraMs);
        }
    }

    // ------------------------------------------------------------------ reservas

    /**
     * Escolhe até 'count' réplicas para o chunk e reserva 'tamanho' em cada uma.
     * Construir candidatos + escolher + reservar é UMA secção crítica: se dois chunks
     * forem selados ao mesmo tempo, o 2.º já vê os reservados do 1.º.
     */
    public synchronized List<String> reserveAndChoose(String chunkId, long tamanho, int count, Set<String> exclude) {
        List<Placement.Candidato> candidatos = new ArrayList<>();
        for (Map.Entry<String, InfoReplica> e : replicas.entrySet()) {
            InfoReplica r = e.getValue();
            if (r.monitor.estado() == HeartbeatMonitor.Estado.MORTA) continue;
            candidatos.add(new Placement.Candidato(e.getKey(), r.livre()));
        }

        List<String> escolhidas = Placement.choose(chunkId, tamanho, count, candidatos, exclude);

        if (!Wire.FALHA1_SEM_RESERVA) {                   // Falha 1: escolhe mas não reserva
            for (String id : escolhidas) {
                replicas.get(id).reservados += tamanho;
            }
        }
        return escolhidas;
    }

    /** Chegou um ACK válido: o espaço deixa de estar reservado e passa a usado. */
    public synchronized void confirmarReserva(String id, long tamanho) {
        InfoReplica r = replicas.get(id);
        if (r == null) return;
        r.reservados = Math.max(0, r.reservados - tamanho);
        r.usados += tamanho;
    }

    /** O ACK não chegou em ACK_TIMEOUT_MS: devolve o espaço reservado. */
    public synchronized void libertar(String id, long tamanho) {
        InfoReplica r = replicas.get(id);
        if (r == null) return;
        r.reservados = Math.max(0, r.reservados - tamanho);
    }

    // ------------------------------------------------------------------ outros

    /** /replica-remover: deixa de ser candidata. */
    public synchronized boolean remover(String id) {
        boolean existia = replicas.remove(id) != null;
        if (existia) log.accept("ESTADO " + id + " removida");
        return existia;
    }

    public synchronized HeartbeatMonitor.Estado estado(String id) {
        InfoReplica r = replicas.get(id);
        return r == null ? null : r.monitor.estado();
    }

    public synchronized int contarVivas() {
        int n = 0;
        for (InfoReplica r : replicas.values()) {
            if (r.monitor.estado() == HeartbeatMonitor.Estado.VIVA) n++;
        }
        return n;
    }

    /** Fotografia consistente de todas as réplicas, para o /estado. */
    public synchronized List<Vista> snapshot() {
        List<Vista> lista = new ArrayList<>();
        for (Map.Entry<String, InfoReplica> e : replicas.entrySet()) {
            InfoReplica r = e.getValue();
            lista.add(new Vista(e.getKey(), r.monitor.estado(), r.usados, r.quota,
                    r.reservados, r.livre(), r.monitor.ultimoHbMs()));
        }
        return Collections.unmodifiableList(lista);
    }
    
    /** Tempo de resposta estimado dos últimos HB (ms), para ordenar réplicas no FETCH. */
    public synchronized long tempoRespostaMs(String id, long agoraMs) {
        InfoReplica r = replicas.get(id);
        return r == null ? Long.MAX_VALUE : r.monitor.tempoRespostaMs(agoraMs);
    }
}

