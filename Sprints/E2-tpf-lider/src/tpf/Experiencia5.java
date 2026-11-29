package tpf;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Experiência 5: distribuição da 1.ª escolha do Placement.
 * 4 réplicas com 8, 2, 4 e 6 MB livres; ~10 000 chunkIds; sem reservas (livre constante).
 *
 *   java -cp Sprints/E2-tpf-lider/bin tpf.Experiencia5 [n]
 */
public class Experiencia5 {

    public static void main(String[] args) {
        int n = args.length > 0 ? Integer.parseInt(args[0]) : 10_000;
        long mb = 1024L * 1024L;
        List<Placement.Candidato> vivas = List.of(
                new Placement.Candidato("r8", 8 * mb),
                new Placement.Candidato("r2", 2 * mb),
                new Placement.Candidato("r4", 4 * mb),
                new Placement.Candidato("r6", 6 * mb));
        long tamanho = 69648;   // tamanho de um .bin cheio (69632 + 16)

        System.out.printf("n = %d chunkIds, quotas 8/2/4/6 MB, tamanho = %d B, margem = %d B%n%n",
                n, tamanho, Wire.MARGEM_BYTES);
        System.out.printf("%-6s %8s %8s %8s %8s%n", "alfa", "r8", "r2", "r4", "r6");

        for (double alfa : new double[]{0, 1, 2}) {
            Map<String, Integer> primeiras = new LinkedHashMap<>();
            for (Placement.Candidato c : vivas) primeiras.put(c.id(), 0);

            for (int i = 0; i < n; i++) {
                String chunkId = "chunk-" + i;   // qualquer string serve: só entra no SHA-256
                List<String> esc = Placement.choose(chunkId, tamanho, 1, vivas, Set.of(), alfa);
                primeiras.merge(esc.get(0), 1, Integer::sum);
            }

            System.out.printf("%-6.0f", alfa);
            for (int c : primeiras.values()) System.out.printf(" %7.1f%%", 100.0 * c / n);
            System.out.println();
        }

        // esperado (α = 1): proporcional ao livre -> 8/20 = 40 %, 2/20 = 10 %, 4/20 = 20 %, 6/20 = 30 %
        System.out.println("\nEsperado com alfa=1: r8 40%, r2 10%, r4 20%, r6 30%");
        System.out.println("alfa=0 -> ~25% cada; alfa=2 -> proporcional a livre^2: r8 ~53%, r2 ~3%, r4 ~13%, r6 ~30%");

        // determinismo: a mesma chamada dá sempre o mesmo resultado
        List<String> a = Placement.choose("abc", tamanho, 3, vivas, Set.of(), 1.0);
        List<String> b = Placement.choose("abc", tamanho, 3, vivas, Set.of(), 1.0);
        System.out.println("\nDeterminismo: " + a + " == " + b + " -> " + a.equals(b));
    }
}
