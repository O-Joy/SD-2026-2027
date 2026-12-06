package tpf;

import java.util.function.Consumer;

/**
 * Detetor de falhas de UMA réplica (adaptado do HeartbeatMonitor do E1-COMINDIR04).
 *
 *   VIVA --(SUSPEITA_MS sem HB)--> SUSPEITA --(MORTA_MS sem HB)--> MORTA
 *   qualquer estado --(HB)--> VIVA
 *
 * Diferenças para o COMINDIR04: há 3 estados em vez de 2, não há incarnação/número de HB
 * (o HB das réplicas não os tem) e o "agora" vem por parâmetro, para se poder testar sem esperar.
 * Todas as chamadas são feitas pelo ReplicaRegistry, dentro do lock dele.
 */
public final class HeartbeatMonitor {

    public enum Estado { VIVA, SUSPEITA, MORTA }

    private final String replicaId;
    private final long suspeitaMs;
    private final long mortaMs;
    private final Consumer<String> log;     // recebe "ESTADO <id> <antigo> -> <novo>"

    private Estado estado = Estado.VIVA;     // só é criado quando chega o 1.º HB
    private long ultimoHbMs;
    private long tempoMedioHbMs = Wire.PERIODO_HB_MS;

    public HeartbeatMonitor(String replicaId, long agoraMs, Consumer<String> log) {
        this(replicaId, agoraMs, Wire.SUSPEITA_MS, Wire.MORTA_MS, log);
    }

    public HeartbeatMonitor(String replicaId, long agoraMs, long suspeitaMs, long mortaMs, Consumer<String> log) {
        this.replicaId = replicaId;
        this.ultimoHbMs = agoraMs;
        this.suspeitaMs = suspeitaMs;
        this.mortaMs = mortaMs;
        this.log = log;
    }

   /** Chegou um HB desta réplica: volta (ou fica) VIVA e atualiza o tempo de resposta estimado. */
    public synchronized void onHeartbeat(long agoraMs) {
        long intervalo = Math.max(0, agoraMs - ultimoHbMs);
        if (intervalo > 0) {
            tempoMedioHbMs = (tempoMedioHbMs * 3 + intervalo) / 4;
        }
        ultimoHbMs = agoraMs;
        mudarPara(Estado.VIVA);
    }

    /** Tempo de resposta estimado (ms) com base nos últimos HB e no silêncio atual. */
    public synchronized long tempoRespostaMs(long agoraMs) {
        long silencio = Math.max(0, agoraMs - ultimoHbMs);
        return Math.max(tempoMedioHbMs, silencio);
    }

    /** Chamado periodicamente pela thread do monitor. Devolve o estado depois de aplicar os prazos. */
    public synchronized Estado atualizarEstado(long agoraMs) {
        long silencio = agoraMs - ultimoHbMs;
        if (silencio >= mortaMs) {
            mudarPara(Estado.MORTA);
        } else if (silencio >= suspeitaMs) {
            mudarPara(Estado.SUSPEITA);
        }
        return estado;
    }

    private void mudarPara(Estado novo) {
        if (novo == estado) return;
        Estado antigo = estado;
        estado = novo;
        log.accept("ESTADO " + replicaId + " " + antigo + " -> " + novo);
    }

    public synchronized Estado estado() { return estado; }

    public synchronized long ultimoHbMs() { return ultimoHbMs; }
}
