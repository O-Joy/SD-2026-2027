package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.GeneralSecurityException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Reconciliador (Sprint E2-04): mantém as R cópias de cada chunk ao longo do tempo.
 *
 * ronda() corre a cada RECONCILIACAO_MS, na thread "reconciliador", e faz por esta ordem:
 *   1. repararSubreplicados()  - Pessoa C
 *   2. removerExcesso()        - Pessoa B
 *   3. desafiarPosse()         - Pessoa C
 *   4. publicarManifesto()     - Pessoa B
 *
 * onInventario() é chamado pela thread do hub sempre que chega um INVENTARIO.
 *
 * O catálogo é sempre lido com catalog.todos(), que tira uma fotografia com o lock do catálogo.
 * Como o ACK também atualiza o catálogo com esse lock, o reconciliador nunca lê uma linha a meio
 * de um ACK: vê o catálogo antes do ACK ou depois dele.
 */
public class Reconciler {

    private final Catalog catalog;
    private final ReplicaRegistry registry;
    private final PubSubHub hub;
    private final RegistoLog registoLog;
    private final byte[] masterKey;
    private final Path ficheiroVersao;                       // manifesto-versao.txt
    private final Supplier<Map<String, Long>> versoesAnunciadas;   // versão do manifesto de cada réplica (HB)

    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "reconciliador");
        t.setDaemon(true);
        return t;
    });

    private volatile boolean iniciado = false;

    // estado do manifesto (só alterado em publicarManifesto, que é synchronized)
    private long versao;                                     // última versão publicada (persistida)
    private long alteracoesPublicadas = -1;                  // catalog.alteracoes() da última publicação
    private long ultimaPublicacaoMs = 0;

    public Reconciler(Catalog catalog, ReplicaRegistry registry, PubSubHub hub, RegistoLog registoLog,
                      byte[] masterKey, Path ficheiroVersao, Supplier<Map<String, Long>> versoesAnunciadas)
            throws IOException {
        this.catalog = catalog;
        this.registry = registry;
        this.hub = hub;
        this.registoLog = registoLog;
        this.masterKey = masterKey;
        this.ficheiroVersao = ficheiroVersao;
        this.versoesAnunciadas = versoesAnunciadas;
        this.versao = Files.exists(ficheiroVersao)
                ? Long.parseLong(Files.readString(ficheiroVersao, StandardCharsets.UTF_8).trim())
                : 0;
    }

    /** Começa as rondas e passa a aceitar INVENTARIO. */
    public void iniciar() {
        if (iniciado) return;
        iniciado = true;
        executor.scheduleAtFixedRate(this::ronda, Wire.RECONCILIACAO_MS, Wire.RECONCILIACAO_MS, TimeUnit.MILLISECONDS);
    }

    // ------------------------------------------------------------------ ronda

    void ronda() {
        // cada passo tem o seu try: um erro num passo não impede os outros nem mata a thread
        try { repararSubreplicados(); } catch (RuntimeException e) { erro("repararSubreplicados", e); }
        try { removerExcesso(); }       catch (RuntimeException e) { erro("removerExcesso", e); }
        try { desafiarPosse(); }        catch (RuntimeException e) { erro("desafiarPosse", e); }
        try { publicarManifesto(); }    catch (RuntimeException e) { erro("publicarManifesto", e); }
    }

    /** Pessoa C: repor as cópias em falta (SUBREPLICADO, REPARACAO). */
    void repararSubreplicados() {
        // TODO (Pessoa C)
    }

    /** Pessoa C: desafios de posse (POSSE?, POSSE_FALHOU). */
    void desafiarPosse() {
        // TODO (Pessoa C)
    }

    // ------------------------------------------------------------------ excesso

    /**
     * Se um chunk tem mais de R cópias em réplicas não MORTA: regista EXCESSO e envia DELETE às
     * réplicas com menos espaço livre até restarem R. Cada cópia apagada sai do catálogo e regista
     * REMOVIDO. O DELETE só é enviado a réplicas VIVA (uma SUSPEITA pode não o receber).
     */
    void removerExcesso() {
        int r = Wire.R;
        Map<String, ReplicaRegistry.Vista> vistas = new HashMap<>();
        for (ReplicaRegistry.Vista v : registry.snapshot()) vistas.put(v.id(), v);

        for (Catalog.Info c : catalog.todos()) {
            int naoMortas = 0;
            List<ReplicaRegistry.Vista> vivas = new ArrayList<>();
            for (String id : c.replicas()) {
                ReplicaRegistry.Vista v = vistas.get(id);
                if (v == null || v.estado() == HeartbeatMonitor.Estado.MORTA) continue;
                naoMortas++;
                if (v.estado() == HeartbeatMonitor.Estado.VIVA) vivas.add(v);
            }
            int excesso = naoMortas - r;
            if (excesso <= 0) continue;

            evento("EXCESSO", c.chunkId() + ";" + naoMortas);
            vivas.sort(Comparator.comparingLong(ReplicaRegistry.Vista::livre).thenComparing(ReplicaRegistry.Vista::id));
            for (int i = 0; i < excesso && i < vivas.size(); i++) {
                String id = vivas.get(i).id();
                hub.publish("tpf-r-" + id, new Wire.Delete(c.chunkId()).encode());
                try {
                    catalog.removerReplica(c.chunkId(), id);
                } catch (IOException e) {
                    erro("catálogo ao remover " + c.chunkId() + " de " + id, e);
                }
                evento("REMOVIDO", c.chunkId() + ";" + id);
            }
        }
    }

    // ------------------------------------------------------------------ manifesto

    /**
     * Publica o manifesto se o catálogo mudou desde a última publicação ou se já passou MANIFESTO_MS:
     * serializa o catálogo, cifra-o com ChunkCrypto, incrementa a versão (persistida em
     * manifesto-versao.txt antes de enviar) e envia MANIFESTO a todas as réplicas VIVA.
     */
    synchronized void publicarManifesto() {
        long agora = System.currentTimeMillis();
        long alteracoes = catalog.alteracoes();              // lido ANTES de serializar
        boolean mudou = alteracoes != alteracoesPublicadas;
        if (!mudou && agora - ultimaPublicacaoMs < Wire.MANIFESTO_MS) return;

        List<String> vivas = new ArrayList<>();
        for (ReplicaRegistry.Vista v : registry.snapshot()) {
            if (v.estado() == HeartbeatMonitor.Estado.VIVA) vivas.add(v.id());
        }
        if (vivas.isEmpty()) return;                         // ninguém para o guardar: não gasta uma versão

        Sealed s;
        try {
            s = ChunkCrypto.seal(masterKey, catalog.paraManifesto());
        } catch (GeneralSecurityException e) {
            erro("cifrar o manifesto", e);
            return;
        }

        // a versão nova fica acima da nossa e de qualquer versão anunciada pelas réplicas no HB
        // (por exemplo, depois de uma recuperação total), senão as réplicas rejeitavam-na
        long maiorAnunciada = 0;
        for (long v : versoesAnunciadas.get().values()) maiorAnunciada = Math.max(maiorAnunciada, v);
        long nova = Math.max(versao, maiorAnunciada) + 1;
        try {
            gravarVersao(nova);
        } catch (IOException e) {
            erro("gravar manifesto-versao.txt", e);
            return;
        }
        versao = nova;

        String msg = new Wire.Manifesto(nova, s.chunkId(), s.keyVersion(), s.salt(), s.nonce(), s.ciphertext()).encode();
        for (String id : vivas) {
            hub.publish("tpf-r-" + id, msg);
        }
        alteracoesPublicadas = alteracoes;
        ultimaPublicacaoMs = agora;
        evento("MANIFESTO", String.valueOf(nova));
    }

    /** Última versão do manifesto publicada (para o /estado e a recuperação). */
    public synchronized long versaoManifesto() {
        return versao;
    }

    // ------------------------------------------------------------------ inventário

    /**
     * Chamado em cada INVENTARIO (o id já é o autenticado). Acrescenta ao catálogo as cópias de chunks
     * conhecidos que ainda não estavam lá e envia DELETE dos chunks que o catálogo não conhece.
     * Regista REGRESSO se a réplica estava MORTA. As cópias a mais são tiradas na ronda seguinte
     * (removerExcesso).
     */
    public void onInventario(String replica, List<String> chunkIds) {
        if (!iniciado) {
            System.out.println("[INVENTARIO] de " + replica + " ignorado: o reconciliador ainda não começou");
            return;
        }
        if (registry.estado(replica) == HeartbeatMonitor.Estado.MORTA) {
            evento("REGRESSO", replica);
        }
        for (String chunkId : chunkIds) {
            if (catalog.contem(chunkId)) {
                try {
                    if (catalog.adicionarReplica(chunkId, replica)) {
                        System.out.println("[INVENTARIO] " + chunkId + " em " + replica + " acrescentado ao catálogo");
                    }
                } catch (IOException e) {
                    erro("catálogo ao acrescentar " + chunkId + " de " + replica, e);
                }
            } else {
                hub.publish("tpf-r-" + replica, new Wire.Delete(chunkId).encode());
                evento("REMOVIDO", chunkId + ";" + replica);
            }
        }
    }

    // ------------------------------------------------------------------ auxiliares

    // manifesto-versao.txt: temporário + fsync + ATOMIC_MOVE
    private void gravarVersao(long v) throws IOException {
        Path tmp = ficheiroVersao.resolveSibling(ficheiroVersao.getFileName() + ".tmp");
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE,
                StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer buf = ByteBuffer.wrap((v + "\n").getBytes(StandardCharsets.UTF_8));
            while (buf.hasRemaining()) ch.write(buf);
            ch.force(true);
        }
        Files.move(tmp, ficheiroVersao, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }

    private void evento(String tipo, String detalhe) {
        System.out.println("[" + tipo + "] " + detalhe);
        try {
            registoLog.registarEvento(Instant.now().toString(), tipo, detalhe);
        } catch (IOException e) {
            System.err.println("Erro ao registar evento " + tipo + ": " + e.getMessage());
        }
    }

    private void erro(String onde, Exception e) {
        evento("ERRO", "reconciliador (" + onde + "): " + e.getMessage());
    }
}