package tpf;

import java.io.IOException;
import java.security.GeneralSecurityException;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Recuperação parcial (/recuperar) e obtenção verificada de chunks a partir das réplicas.
 * Nunca lê selados/ nem registos.log.
 */
public class Recovery {

    public record OrigemSealed(Sealed sealed, String replica) {}

    public record ResultadoChunk(byte[] textoClaro, String replicaUsada, List<String> falhasIntegridade) {
        public boolean sucesso() { return textoClaro != null; }
    }

    public record ResultadoRecuperacao(
            List<Registo> registos,
            Set<String> replicasUsadas,
            List<String> falhasIntegridade,
            List<String> intervalosEmFalta
    ) {}

    private final byte[] masterKey;
    private final Catalog catalog;
    private final ReplicaRegistry registry;
    private final PubSubHub hub;
    private final RegistoLog registoLog;

    private final AtomicLong seqPedido = new AtomicLong(1);
    private final Map<String, CompletableFuture<Wire.Data>> pendentes = new ConcurrentHashMap<>();

    public Recovery(byte[] masterKey, Catalog catalog, ReplicaRegistry registry,
                    PubSubHub hub, RegistoLog registoLog) {
        this.masterKey = masterKey;
        this.catalog = catalog;
        this.registry = registry;
        this.hub = hub;
        this.registoLog = registoLog;
    }

    // ------------------------------------------------------------------ entrada DATA

    /** Chamado pelo LeaderBot quando chega DATA em tpf-lider (id já autenticado pelo hub). */
    public void onData(String idAutenticado, String mensagem) {
        Wire.Data data;
        try {
            data = Wire.Data.decode(mensagem);
        } catch (IllegalArgumentException e) {
            evento("ERRO", "DATA mal formado de " + idAutenticado + ": " + e.getMessage());
            return;
        }
        if (!data.replica().equals(idAutenticado)) {
            evento("ERRO", "DATA com replica=" + data.replica() + " na ligação de " + idAutenticado);
            return;
        }
        CompletableFuture<Wire.Data> futuro = pendentes.remove(data.pedido());
        if (futuro != null) {
            futuro.complete(data);
        }
        // se futuro == null, a resposta chegou atrasada e é descartada
    }

    // ------------------------------------------------------------------ /recuperar

    public List<Registo> recuperar(long lsnDe, long lsnAte) {
        return recuperarDetalhado(lsnDe, lsnAte).registos();
    }

    public ResultadoRecuperacao recuperarDetalhado(long lsnDe, long lsnAte) {
        List<Catalog.Info> chunks = catalog.chunksEntre(lsnDe, lsnAte);

        List<Registo> registos = new ArrayList<>();
        Set<String> replicasUsadas = new LinkedHashSet<>();
        List<String> falhasIntegridade = new ArrayList<>();
        List<String> intervalosEmFalta = new ArrayList<>();

        for (Catalog.Info info : chunks) {
            ResultadoChunk res = pedirChunkDetalhado(info.chunkId());
            falhasIntegridade.addAll(res.falhasIntegridade());

            if (!res.sucesso()) {
                long de = Math.max(lsnDe, info.lsnDe());
                long ate = Math.min(lsnAte, info.lsnAte());
                String intervalo = de + "-" + ate;
                intervalosEmFalta.add(intervalo);
                evento("ERRO", "recuperar sem cópia válida para " + info.chunkId() + " (LSN " + intervalo + ")");
                continue;
            }

            replicasUsadas.add(res.replicaUsada());

            try {
                Chunk chunk = Chunk.ler(res.textoClaro());
                for (Registo r : chunk.getRegistos()) {
                    if (r.lsn() >= lsnDe && r.lsn() <= lsnAte) {
                        registos.add(r);
                    }
                }
            } catch (IOException e) {
                evento("ERRO", "desserializar chunk " + info.chunkId() + ": " + e.getMessage());
                long de = Math.max(lsnDe, info.lsnDe());
                long ate = Math.min(lsnAte, info.lsnAte());
                intervalosEmFalta.add(de + "-" + ate);
            }
        }

        registos.sort(Comparator.comparingLong(Registo::lsn));
        return new ResultadoRecuperacao(registos, replicasUsadas, falhasIntegridade, intervalosEmFalta);
    }

    // ------------------------------------------------------------------ pedirChunk (usado por C e D)

    /** Obtém e decifra um chunk a partir das réplicas, ou devolve null se nenhuma cópia for válida. */
    public byte[] pedirChunk(String chunkId) {
        return pedirChunkDetalhado(chunkId).textoClaro();
    }

    public ResultadoChunk pedirChunkDetalhado(String chunkId) {
        List<String> candidatas = candidatasOrdenadas(chunkId, false);
        List<String> falhas = new ArrayList<>();

        for (String replica : candidatas) {
            Wire.Data data = enviarFetch(replica, chunkId);
            if (data == null) {
                // sem resposta em ACK_TIMEOUT_MS -> tenta a seguinte SEM registar INTEGRIDADE
                continue;
            }

            // 1. Verificar SHA-256(dados) == chunkId ANTES de decifrar
            if (!hashConfere(chunkId, data)) {
                evento("INTEGRIDADE", chunkId + ";" + replica);
                falhas.add(chunkId + " em " + replica + " (hash inválido)");
                continue;
            }

            // 2. Só depois abrir com ChunkCrypto.open (versão de chave, aad, tag GCM)
            Sealed sealed = new Sealed(chunkId, data.versaoChave(), data.salt(), data.nonce(), data.dados());
            try {
                byte[] claro = ChunkCrypto.open(masterKey, sealed);
                return new ResultadoChunk(claro, replica, falhas);
            } catch (GeneralSecurityException e) {
                evento("INTEGRIDADE", chunkId + ";" + replica);
                falhas.add(chunkId + " em " + replica + " (autenticação GCM falhou)");
            }
        }

        return new ResultadoChunk(null, null, falhas);
    }

    /**
     * Obtém um chunk cifrado por FETCH a uma réplica VIVA (usado pelo Reconciler quando
     * o ficheiro não existe em selados/). Verifica o hash antes de devolver.
     */
    public OrigemSealed pedirChunkCifrado(String chunkId) {
        List<String> vivas = candidatasOrdenadas(chunkId, true);

        for (String replica : vivas) {
            Wire.Data data = enviarFetch(replica, chunkId);
            if (data == null) continue;

            if (!hashConfere(chunkId, data)) {
                evento("INTEGRIDADE", chunkId + ";" + replica);
                continue;
            }

            Sealed sealed = new Sealed(chunkId, data.versaoChave(), data.salt(), data.nonce(), data.dados());
            return new OrigemSealed(sealed, replica);
        }
        return null;
    }

    // ------------------------------------------------------------------ auxiliares

    private List<String> candidatasOrdenadas(String chunkId, boolean apenasVivas) {
        Catalog.Info info = catalog.obter(chunkId);
        if (info == null) return List.of();

        long agora = System.currentTimeMillis();
        List<String> candidatas = new ArrayList<>();
        for (String id : info.replicas()) {
            HeartbeatMonitor.Estado st = registry.estado(id);
            if (st == null || st == HeartbeatMonitor.Estado.MORTA) continue;
            if (apenasVivas && st != HeartbeatMonitor.Estado.VIVA) continue;
            candidatas.add(id);
        }

        // ordena pelo tempo de resposta dos últimos heartbeats (mais rápida primeiro)
        candidatas.sort(Comparator
                .comparingLong((String id) -> registry.tempoRespostaMs(id, agora))
                .thenComparing(Comparator.naturalOrder()));
        return candidatas;
    }

    private Wire.Data enviarFetch(String replica, String chunkId) {
        String pedido = "f-" + seqPedido.getAndIncrement();
        CompletableFuture<Wire.Data> futuro = new CompletableFuture<>();
        pendentes.put(pedido, futuro);

        hub.publish("tpf-r-" + replica, new Wire.Fetch(pedido, chunkId).encode());
        try {
            return futuro.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        } catch (ExecutionException e) {
            return null;
        } finally {
            pendentes.remove(pedido);
        }
    }

    private boolean hashConfere(String chunkId, Wire.Data data) {
        if (!chunkId.equals(data.chunkId())) return false;
        try {
            return ChunkCrypto.sha256Hex(data.dados()).equals(chunkId);
        } catch (GeneralSecurityException e) {
            return false;
        }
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