package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Instant;
import java.util.Base64;
import java.util.List;

public class RegistoLog {
    private final Path logPath;
    private final Path eventosPath;
    private long ultimoLsn;

    public RegistoLog(Path logPath, Path eventosPath) throws IOException {
        this.logPath = logPath;
        this.eventosPath = eventosPath;
        this.ultimoLsn = recuperarUltimoLsn();
    }

    private long recuperarUltimoLsn() throws IOException {
        if (!Files.exists(logPath)) return 0L;
        List<String> linhas = Files.readAllLines(logPath, StandardCharsets.UTF_8);
        for (int i = linhas.size() - 1; i >= 0; i--) {
            String linha = linhas.get(i).trim();
            if (!linha.isEmpty()) {
                String[] partes = linha.split(";", 2);
                return Long.parseLong(partes[0]);
            }
        }
        return 0L;
    }

    public synchronized Registo registar(String autor, String canal, String texto) throws IOException {
        long lsn = ++ultimoLsn;
        String instante = Instant.now().toString();
        String textoB64 = Base64.getEncoder().encodeToString(texto.getBytes(StandardCharsets.UTF_8));

        String linha = lsn + ";" + instante + ";" + autor + ";" + canal + ";" + textoB64 + "\n";
        escreverComFsync(linha);
        registarEvento(instante, "REGISTO", "lsn=" + lsn + " autor=" + autor + " canal=" + canal);

        return new Registo(lsn, instante, autor, canal, texto);
    }

    private void escreverComFsync(String linha) throws IOException {
        byte[] bytes = linha.getBytes(StandardCharsets.UTF_8);
        try (FileChannel ch = FileChannel.open(
                logPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.APPEND)) {
            ByteBuffer buf = ByteBuffer.wrap(bytes);
            while (buf.hasRemaining()) {
                ch.write(buf);
            }
            ch.force(true); // fsync: garante escrita no disco antes de continuar
        }
    }

    public synchronized void registarEvento(String instante, String evento, String detalhe) throws IOException {
        String linha = instante + ";" + evento + ";" + detalhe + "\n";
        Files.writeString(
                eventosPath,
                linha,
                StandardCharsets.UTF_8,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.APPEND
        );
    }

    /**
     * Recuperação total (Pessoa D): reescreve registos.log com os registos recuperados das réplicas,
     * de forma atómica (temporário + fsync + ATOMIC_MOVE), e faz o próximo LSN ser ultimoLsn + 1.
     * Os registos têm de vir ordenados por LSN.
     */
    public synchronized void substituir(List<Registo> registos, long ultimoLsn) throws IOException {
        StringBuilder sb = new StringBuilder();
        for (Registo r : registos) {
            String textoB64 = Base64.getEncoder().encodeToString(r.texto().getBytes(StandardCharsets.UTF_8));
            sb.append(r.lsn()).append(';').append(r.instante()).append(';').append(r.autor()).append(';')
                    .append(r.canal()).append(';').append(textoB64).append('\n');
        }
        Path tmp = logPath.resolveSibling(logPath.getFileName() + ".tmp");
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE,
                StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer buf = ByteBuffer.wrap(sb.toString().getBytes(StandardCharsets.UTF_8));
            while (buf.hasRemaining()) ch.write(buf);
            ch.force(true);
        }
        try {
            Files.move(tmp, logPath, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(tmp, logPath, StandardCopyOption.REPLACE_EXISTING);
        }
        this.ultimoLsn = ultimoLsn;
    }

    public synchronized long getUltimoLsn() {
        return ultimoLsn;
    }
}