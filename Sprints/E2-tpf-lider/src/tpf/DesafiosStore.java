package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.*;

/**
 * Desafios de posse pré-calculados na selagem e persistidos em desafios.txt.
 * Formato de cada linha: chunkId;inicio;comprimento;nonce;esperado
 *   - nonce:    Base64 (16 bytes aleatórios)
 *   - esperado: SHA-256(nonce || bytes[inicio..inicio+comprimento]) em hex minúsculo
 */
public class DesafiosStore {

    public record Desafio(String chunkId, int inicio, int comprimento, byte[] nonce, String esperadoHex) {
        String linha() {
            return chunkId + ";" + inicio + ";" + comprimento + ";"
                    + Base64.getEncoder().encodeToString(nonce) + ";" + esperadoHex;
        }
    }

    private final Path ficheiro;
    private final SecureRandom random = new SecureRandom();
    private final Map<String, Deque<Desafio>> porChunk = new LinkedHashMap<>();

    public DesafiosStore(Path ficheiro) throws IOException {
        this.ficheiro = ficheiro;
        carregar();
    }

    /** Pré-calcula Wire.DESAFIOS_POR_CHUNK desafios sobre o texto cifrado e persiste em desafios.txt. */
    public synchronized void gerarEGuardar(String chunkId, byte[] ciphertext) throws IOException {
        if (ciphertext.length == 0) return;

        Deque<Desafio> fila = porChunk.computeIfAbsent(chunkId, k -> new ArrayDeque<>());
        int comprimento = Math.min(Wire.DESAFIO_BYTES, ciphertext.length);
        int maxInicio = ciphertext.length - comprimento;

        for (int i = 0; i < Wire.DESAFIOS_POR_CHUNK; i++) {
            int inicio = (maxInicio > 0) ? random.nextInt(maxInicio + 1) : 0;
            byte[] nonce = new byte[16];
            random.nextBytes(nonce);
            String esperado = sha256Hex(nonce, ciphertext, inicio, comprimento);
            fila.addLast(new Desafio(chunkId, inicio, comprimento, nonce, esperado));
        }

        gravarAtomico();
    }

    /** Retira e remove permanentemente um desafio ainda não usado deste chunk (ou null se esgotados). */
    public synchronized Desafio consumir(String chunkId) throws IOException {
        Deque<Desafio> fila = porChunk.get(chunkId);
        if (fila == null || fila.isEmpty()) return null;

        Desafio d = fila.removeFirst();
        if (fila.isEmpty()) porChunk.remove(chunkId);
        gravarAtomico();
        return d;
    }

    public synchronized boolean temDesafios(String chunkId) {
        Deque<Desafio> fila = porChunk.get(chunkId);
        return fila != null && !fila.isEmpty();
    }

    public static String sha256Hex(byte[] nonce, byte[] dados, int inicio, int comprimento) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            md.update(nonce);
            md.update(dados, inicio, comprimento);
            return HexFormat.of().formatHex(md.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 indisponível", e);
        }
    }

    private void carregar() throws IOException {
        if (!Files.exists(ficheiro)) return;
        for (String linha : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
            if (linha.isBlank()) continue;
            String[] p = linha.trim().split(";", -1);
            if (p.length != 5) continue;
            try {
                Desafio d = new Desafio(
                        p[0],
                        Integer.parseInt(p[1]),
                        Integer.parseInt(p[2]),
                        Base64.getDecoder().decode(p[3]),
                        p[4]
                );
                porChunk.computeIfAbsent(d.chunkId(), k -> new ArrayDeque<>()).addLast(d);
            } catch (IllegalArgumentException ignored) {
                // ignora linha corrompida
            }
        }
    }

    private void gravarAtomico() throws IOException {
        Path parent = ficheiro.toAbsolutePath().getParent();
        if (parent != null) Files.createDirectories(parent);

        StringBuilder sb = new StringBuilder();
        for (Deque<Desafio> fila : porChunk.values()) {
            for (Desafio d : fila) sb.append(d.linha()).append('\n');
        }
        byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);

        Path tmp = ficheiro.resolveSibling(ficheiro.getFileName() + ".tmp");
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE,
                StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer buf = ByteBuffer.wrap(bytes);
            while (buf.hasRemaining()) ch.write(buf);
            ch.force(true);
        }
        try {
            Files.move(tmp, ficheiro, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(tmp, ficheiro, StandardCopyOption.REPLACE_EXISTING);
        }
    }
}