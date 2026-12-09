package tpf;

import java.util.Base64;
import java.util.List;

/**
 * Parâmetros e mensagens da réplica. Os valores são os mesmos do Wire do líder e alteram-se com -Dtpf.*
 * (o projeto tpf-replica é separado do tpf-lider, por isso tem o seu próprio Wire; as classes das
 * mensagens são cópias exatas das do Wire do líder).
 */
public final class Wire {
    public static final long PERIODO_HB_MS  = Long.getLong("tpf.periodoHbMs", 2000L);
    public static final long BACKOFF_MIN_MS = Long.getLong("tpf.backoffMinMs", 1000L);
    public static final long BACKOFF_MAX_MS = Long.getLong("tpf.backoffMaxMs", 30000L);

    // tópicos
    public static final String TOPICO_LIDER = "tpf-lider";
    public static final String TOPICO_CTL   = "tpf-ctl";
    public static String topicoReplica(String id) { return "tpf-r-" + id; }

    // --- Falha injetada (só para os ensaios; desligada por omissão) ---
    // Falha 3: a réplica envia o ACK antes de gravar e termina logo a seguir   (-Dtpf.falha3=true)
    public static final boolean FALHA3_ACK_ANTES = Boolean.getBoolean("tpf.falha3");

    private Wire() {}

    // =====================================================================
    // Sprint 4: mensagens novas. Texto, campos separados por ';', bytes em Base64.
    // Cada mensagem tem encode() e decode(String). decode lança IllegalArgumentException
    // se o tipo, o número de campos, um número ou um Base64 estiverem errados.
    // <pedido> é gerado pelo líder; no INVENTARIO espontâneo (depois de cada ligação) vai "-".
    // =====================================================================

    public static final String PEDIDO_ESPONTANEO = "-";

    /** FETCH;<pedido>;<chunkId>   (líder → tpf-r-<id>) */
    public record Fetch(String pedido, String chunkId) {
        public String encode() { return "FETCH;" + pedido + ";" + chunkId; }
        public static Fetch decode(String m) {
            String[] p = campos(m, "FETCH", 3);
            return new Fetch(p[1], p[2]);
        }
    }

    /** DATA;<replica>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>   (réplica → tpf-lider) */
    public record Data(String replica, String pedido, String chunkId, int versaoChave,
                       byte[] salt, byte[] nonce, byte[] dados) {
        public String encode() {
            return "DATA;" + replica + ";" + pedido + ";" + chunkId + ";" + versaoChave + ";"
                    + b64(salt) + ";" + b64(nonce) + ";" + b64(dados);
        }
        public static Data decode(String m) {
            String[] p = campos(m, "DATA", 8);
            return new Data(p[1], p[2], p[3], inteiro(p[4]), deB64(p[5]), deB64(p[6]), deB64(p[7]));
        }
    }

    /** DELETE;<chunkId>   (líder → tpf-r-<id>) */
    public record Delete(String chunkId) {
        public String encode() { return "DELETE;" + chunkId; }
        public static Delete decode(String m) {
            String[] p = campos(m, "DELETE", 2);
            return new Delete(p[1]);
        }
    }

    /** MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>
     *  (líder → tpf-r-<id> | réplica → tpf-lider, como resposta a MANIFESTO?) */
    public record Manifesto(long versao, String chunkId, int versaoChave,
                            byte[] salt, byte[] nonce, byte[] dados) {
        public String encode() {
            return "MANIFESTO;" + versao + ";" + chunkId + ";" + versaoChave + ";"
                    + b64(salt) + ";" + b64(nonce) + ";" + b64(dados);
        }
        public static Manifesto decode(String m) {
            String[] p = campos(m, "MANIFESTO", 7);
            return new Manifesto(longo(p[1]), p[2], inteiro(p[3]), deB64(p[4]), deB64(p[5]), deB64(p[6]));
        }
    }

    /** MANIFESTO?;<pedido>   (líder → tpf-ctl) */
    public record PedidoManifesto(String pedido) {
        public String encode() { return "MANIFESTO?;" + pedido; }
        public static PedidoManifesto decode(String m) {
            String[] p = campos(m, "MANIFESTO?", 2);
            return new PedidoManifesto(p[1]);
        }
    }

    /** INVENTARIO?;<pedido>   (líder → tpf-r-<id> | tpf-ctl) */
    public record PedidoInventario(String pedido) {
        public String encode() { return "INVENTARIO?;" + pedido; }
        public static PedidoInventario decode(String m) {
            String[] p = campos(m, "INVENTARIO?", 2);
            return new PedidoInventario(p[1]);
        }
    }

    /** INVENTARIO;<replica>;<pedido>;<n>;<chunkId>,<chunkId>,...   (réplica → tpf-lider) */
    public record Inventario(String replica, String pedido, List<String> chunkIds) {
        public String encode() {
            return "INVENTARIO;" + replica + ";" + pedido + ";" + chunkIds.size() + ";" + String.join(",", chunkIds);
        }
        public static Inventario decode(String m) {
            String[] p = campos(m, "INVENTARIO", 5);
            int n = inteiro(p[3]);
            List<String> ids = p[4].isEmpty() ? List.of() : List.of(p[4].split(","));
            if (ids.size() != n) {
                throw new IllegalArgumentException("INVENTARIO anuncia " + n + " chunks mas traz " + ids.size());
            }
            return new Inventario(p[1], p[2], ids);
        }
    }

    /** POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce>   (líder → tpf-r-<id>) */
    public record PedidoPosse(String pedido, String chunkId, long inicio, int comprimento, byte[] nonce) {
        public String encode() {
            return "POSSE?;" + pedido + ";" + chunkId + ";" + inicio + ";" + comprimento + ";" + b64(nonce);
        }
        public static PedidoPosse decode(String m) {
            String[] p = campos(m, "POSSE?", 6);
            return new PedidoPosse(p[1], p[2], longo(p[3]), inteiro(p[4]), deB64(p[5]));
        }
    }

    /** POSSE;<replica>;<pedido>;<sha256(nonce || bytes)>   (réplica → tpf-lider) */
    public record Posse(String replica, String pedido, String sha256) {
        public String encode() { return "POSSE;" + replica + ";" + pedido + ";" + sha256; }
        public static Posse decode(String m) {
            String[] p = campos(m, "POSSE", 4);
            return new Posse(p[1], p[2], p[3]);
        }
    }

    /** HB;<replica>;<usados>;<quota>;<versaoManifesto>   (réplica → tpf-lider)
     *  Aceita também o HB da E2-03, sem a versão (fica 0). */
    public record Hb(String replica, long usados, long quota, long versaoManifesto) {
        public String encode() { return "HB;" + replica + ";" + usados + ";" + quota + ";" + versaoManifesto; }
        public static Hb decode(String m) {
            String[] p = m.trim().split(";", -1);
            if (!p[0].equals("HB") || (p.length != 4 && p.length != 5)) {
                throw new IllegalArgumentException("HB mal formado: " + m);
            }
            return new Hb(p[1], longo(p[2]), longo(p[3]), p.length == 5 ? longo(p[4]) : 0);
        }
    }

    // tipo da mensagem: o texto antes do primeiro ';'
    public static String tipo(String m) {
        int i = m.indexOf(';');
        return i < 0 ? m.trim() : m.substring(0, i);
    }

    // ---- auxiliares ----
    private static String[] campos(String m, String tipo, int n) {
        if (m == null) throw new IllegalArgumentException("mensagem vazia");
        String[] p = m.trim().split(";", -1);
        if (!p[0].equals(tipo) || p.length != n) {
            throw new IllegalArgumentException(tipo + " mal formado (esperados " + n + " campos): " + resumo(m));
        }
        return p;
    }
    private static String b64(byte[] b) { return Base64.getEncoder().encodeToString(b); }
    private static byte[] deB64(String s) { return Base64.getDecoder().decode(s); }   // IllegalArgumentException se inválido
    private static int inteiro(String s) { return Integer.parseInt(s); }               // NumberFormatException é IllegalArgumentException
    private static long longo(String s) { return Long.parseLong(s); }
    private static String resumo(String m) { return m.length() <= 80 ? m : m.substring(0, 80) + "..."; }
}
