package tpf;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Set;

/**
 * Colocação ponderada por espaço livre (Weighted Rendezvous Hashing / HRW).
 *
 *   elegível   : não excluída e livre >= tamanho + MARGEM_BYTES
 *   u          : primeiros 53 bits de SHA-256(chunkId + "|" + replicaId) -> (v + 0.5) / 2^53  em ]0,1[
 *   pontuação  : livre^ALFA / -ln(u)
 *   resultado  : até 'count' réplicas, por pontuação decrescente
 *
 * Classe sem estado: a mesma entrada dá sempre a mesma saída (determinismo).
 */
public final class Placement {

    /** Uma réplica candidata e o seu espaço livre efetivo (quota - usados - reservados). */
    public record Candidato(String id, long livre) {}

    private record Pontuado(String id, double pontuacao) {}

    private static final double DOIS_53 = 9007199254740992.0;   // 2^53

    private Placement() {}

    public static List<String> choose(String chunkId, long tamanho, int count,
                                      Collection<Candidato> vivas, Set<String> exclude) {
        return choose(chunkId, tamanho, count, vivas, exclude, Wire.ALFA);
    }

    /** Versão com α explícito (usada na experiência 5 para α = 0, 1, 2). */
    public static List<String> choose(String chunkId, long tamanho, int count,
                                      Collection<Candidato> vivas, Set<String> exclude, double alfa) {
        List<Pontuado> elegiveis = new ArrayList<>();
        for (Candidato c : vivas) {
            if (exclude != null && exclude.contains(c.id())) continue;
            if (c.livre() < tamanho + Wire.MARGEM_BYTES) continue;
            elegiveis.add(new Pontuado(c.id(), pontuacao(chunkId, c.id(), c.livre(), alfa)));
        }
        // decrescente por pontuação; em empate (praticamente impossível) desempata pelo id,
        // para a ordem não depender da ordem de iteração do mapa
        elegiveis.sort(Comparator.comparingDouble(Pontuado::pontuacao).reversed()
                .thenComparing(Pontuado::id));

        List<String> escolhidas = new ArrayList<>();
        for (int i = 0; i < elegiveis.size() && i < count; i++) {
            escolhidas.add(elegiveis.get(i).id());
        }
        return escolhidas;
    }

    static double pontuacao(String chunkId, String replicaId, long livre, double alfa) {
        double u = u(chunkId, replicaId);
        return Math.pow(livre, alfa) / -Math.log(u);
    }

    /** u em ]0,1[ a partir dos primeiros 53 bits do SHA-256. */
    static double u(String chunkId, String replicaId) {
        byte[] h = sha256((chunkId + "|" + replicaId).getBytes(StandardCharsets.UTF_8));
        long primeiros64 = 0;
        for (int i = 0; i < 8; i++) {
            primeiros64 = (primeiros64 << 8) | (h[i] & 0xFF);   // big-endian
        }
        long v = primeiros64 >>> 11;                             // fica com os 53 bits mais significativos
        return (v + 0.5) / DOIS_53;                              // nunca dá 0 nem 1
    }

    private static byte[] sha256(byte[] dados) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(dados);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);                  // SHA-256 existe sempre no JDK
        }
    }
}
