package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Catálogo dos chunks selados: onde está cada chunk e se já é durável.
 *
 * catalogo.txt tem uma linha por chunk:
 *   chunkId;lsnDe;lsnAte;tamanho;replicas;estado
 *   - replicas: ids das réplicas que enviaram um ACK válido, separados por vírgulas (vazio se nenhuma)
 *   - estado:   SELADO ou DURAVEL
 *
 * O ficheiro é reescrito de forma atómica (temporário + fsync + ATOMIC_MOVE) a cada alteração
 * e é carregado quando o líder arranca.
 *
 * Todos os métodos são synchronized: o catálogo é alterado pela thread que sela (adicionar),
 * pela thread do hub que recebe os ACK (confirmar) e lido pelo /estado (thread do JDA).
 */
public class Catalog {

    public enum Estado { SELADO, DURAVEL }

    /** Uma linha do catálogo. */
    public static final class EntradaCatalogo {
        final String chunkId;
        final long lsnDe;
        final long lsnAte;
        final long tamanho;                                   // bytes do .bin
        final Set<String> replicas = new LinkedHashSet<>();   // réplicas com ACK válido
        Estado estado = Estado.SELADO;

        EntradaCatalogo(String chunkId, long lsnDe, long lsnAte, long tamanho) {
            this.chunkId = chunkId;
            this.lsnDe = lsnDe;
            this.lsnAte = lsnAte;
            this.tamanho = tamanho;
        }

        String linha() {
            return chunkId + ";" + lsnDe + ";" + lsnAte + ";" + tamanho + ";"
                    + String.join(",", replicas) + ";" + estado;
        }

        static EntradaCatalogo deLinha(String linha) {
            String[] p = linha.split(";", -1);                 // -1: mantém o campo replicas vazio
            if (p.length != 6) throw new IllegalArgumentException("linha mal formada: " + linha);
            EntradaCatalogo e = new EntradaCatalogo(p[0], Long.parseLong(p[1]), Long.parseLong(p[2]),
                    Long.parseLong(p[3]));
            if (!p[4].isEmpty()) e.replicas.addAll(List.of(p[4].split(",")));
            e.estado = Estado.valueOf(p[5]);
            return e;
        }
    }

    private final Path ficheiro;
    private final Map<String, EntradaCatalogo> entradas = new LinkedHashMap<>();   // pela ordem de selagem

    public Catalog(Path ficheiro) throws IOException {
        this.ficheiro = ficheiro;
        if (Files.exists(ficheiro)) {
            for (String linha : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
                if (linha.isBlank()) continue;
                EntradaCatalogo e = EntradaCatalogo.deLinha(linha.trim());
                entradas.put(e.chunkId, e);
            }
        }
    }

    /** Um chunk acabado de selar entra no catálogo como SELADO, ainda sem réplicas. */
    public synchronized void adicionar(String chunkId, long lsnDe, long lsnAte, long tamanho) throws IOException {
        entradas.put(chunkId, new EntradaCatalogo(chunkId, lsnDe, lsnAte, tamanho));
        gravarAtomico();
    }

    /**
     * Regista uma cópia confirmada por um ACK válido.
     * Devolve true se, com esta cópia, o chunk passou agora a DURAVEL.
     */
    public synchronized boolean confirmar(String chunkId, String replicaId) throws IOException {
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null) return false;
        if (!e.replicas.add(replicaId)) return false;          // ACK repetido: a cópia já contava

        boolean passouADuravel = false;
        if (e.estado == Estado.SELADO && e.replicas.size() >= Wire.minAcksParaDuravel(Wire.R)) {
            e.estado = Estado.DURAVEL;
            passouADuravel = true;
        }
        gravarAtomico();
        return passouADuravel;
    }

    /** Número de cópias confirmadas (ACK válidos) de um chunk. */
    public synchronized int copias(String chunkId) {
        EntradaCatalogo e = entradas.get(chunkId);
        return e == null ? 0 : e.replicas.size();
    }

    /** Número de chunks guardados numa réplica (para o /estado). */
    public synchronized int contarChunks(String replicaId) {
        int n = 0;
        for (EntradaCatalogo e : entradas.values()) {
            if (e.replicas.contains(replicaId)) n++;
        }
        return n;
    }

    /** Número de chunks num estado (SELADO ou DURAVEL), para o /estado. */
    public synchronized int contarEstado(Estado estado) {
        int n = 0;
        for (EntradaCatalogo e : entradas.values()) {
            if (e.estado == estado) n++;
        }
        return n;
    }

    /** Número de chunks com menos de R cópias, para o /estado. */
    public synchronized int contarSubreplicados() {
        int n = 0;
        for (EntradaCatalogo e : entradas.values()) {
            if (e.replicas.size() < Wire.R) n++;
        }
        return n;
    }

    /** Reescreve catalogo.txt: temporário + fsync + ATOMIC_MOVE. */
    private void gravarAtomico() throws IOException {
        List<String> linhas = new ArrayList<>();
        for (EntradaCatalogo e : entradas.values()) linhas.add(e.linha());
        byte[] bytes = (String.join("\n", linhas) + "\n").getBytes(StandardCharsets.UTF_8);

        Path tmp = ficheiro.resolveSibling(ficheiro.getFileName() + ".tmp");
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE,
                StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer buf = ByteBuffer.wrap(bytes);
            while (buf.hasRemaining()) ch.write(buf);
            ch.force(true);
        }
        try {
            Files.move(tmp, ficheiro, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (java.nio.file.AtomicMoveNotSupportedException e) {
            Files.move(tmp, ficheiro, StandardCopyOption.REPLACE_EXISTING);
        }
    }
}