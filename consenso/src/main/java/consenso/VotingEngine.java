package consenso;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Motor de consenso simple por votación (Parte 2).
 *
 * <p>Flujo de una ronda:
 * <ol>
 *   <li>{@link #onRonda}: si el nodo que recibe la petición no es el coordinador, la reenvía al
 *     coordinador actual y devuelve su respuesta. El coordinador asigna un número de ronda
 *     (contador 1, 2, 3...) y envía la propuesta a todos los nodos, incluido sí mismo:
 *     POST /consenso/propuesta.</li>
 *   <li>{@link #onPropuesta}: cada nodo calcula su voto honesto y lo envía a TODOS los nodos
 *     (incluido sí mismo y el coordinador) mediante {@link #votoPara(int, String)}.</li>
 *   <li>{@link #onVoto}: cada nodo guarda los votos que recibe por ronda (su "vista").</li>
 *   <li>El coordinador espera hasta 2 s a tener los votos de los 4 nodos y decide con su propia
 *     vista: quórum = (N/2) + 1 = 3. Luego pide a cada nodo su vista con
 *     GET /consenso/vista/{ronda} y la guarda junto al resultado.</li>
 * </ol>
 *
 * <p>Todo el estado compartido (contador de rondas, vistas, historial) está protegido por
 * {@link #lock} porque es accedido desde hilos del servidor HTTP y del pool de envíos paralelos.
 */
public class VotingEngine {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    public static final String SERVICE = "consenso";

    private static final Set<String> CATEGORIAS_VALIDAS = Set.of(
            "politica", "economia", "tecnologia", "deportes", "salud", "cultura",
            "internacional", "otros");
    private static final double SCORE_MINIMO = 0.5;
    private static final int N = 4; // número de nodos del clúster
    private static final int QUORUM = (N / 2) + 1; // 3
    private static final long ESPERAR_VOTOS_MS = 2000;
    private static final int MAX_RONDAS_HISTORIAL = 20;

    private final int nodeId;
    private final Map<Integer, String> peers;        // id -> url base del nodo
    private final BullyEngine bully;                 // para consultar quién es el coordinador
    private final HttpClient http;                   // peticiones entre nodos (timeout 1 s)
    private final HttpClient httpForward;            // reenvío de ronda al coordinador (timeout 5 s)
    private final ExecutorService parallel = Executors.newFixedThreadPool(8);

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition votosCompletos = lock.newCondition();

    private volatile boolean bizantino; // se puede cambiar en caliente vía POST /consenso/modo

    private final AtomicInteger roundCounter = new AtomicInteger(0); // número de ronda sólo lo incrementa el coordinador
    // vistas: ronda -> (from -> voto). Cada nodo guarda los votos que recibe.
    private final Map<Integer, Map<Integer, String>> vistas = new TreeMap<>();
    // rondas que este nodo decidió como coordinador (últimas 20)
    private final List<Map<String, Object>> historialRondas = new ArrayList<>();

    public VotingEngine(int nodeId, Map<Integer, String> peers, BullyEngine bully, boolean bizantino) {
        this.nodeId = nodeId;
        this.peers = Collections.unmodifiableMap(new TreeMap<>(peers));
        this.bully = bully;
        this.bizantino = bizantino;
        this.http = HttpClient.newBuilder()
                .connectTimeout(java.time.Duration.ofSeconds(1))
                .build();
        this.httpForward = HttpClient.newBuilder()
                .connectTimeout(java.time.Duration.ofSeconds(5))
                .build();
    }

    /* ------------------------------------------------------------------ */
    /* Endpoints HTTP                                                     */
    /* ------------------------------------------------------------------ */

    /** POST /consenso/ronda  body {"articulo": {...}} -> resultado de la ronda */
    @SuppressWarnings("unchecked")
    public Map<String, Object> onRonda(Map<String, Object> body) throws Exception {
        Integer coord = bully.getCoordinatorId();
        boolean soyCoordinador = coord != null && coord == nodeId;
        if (!soyCoordinador) {
            if (coord == null) {
                return Map.of("error", "coordinator_unknown");
            }
            String url = peers.get(coord);
            if (url == null) {
                return Map.of("error", "coordinator_no_peer", "coordinador", coord);
            }
            // No soy el coordinador: reenvío al coordinador y devuelvo su respuesta.
            String resp = httpPost(httpForward, url + "/consenso/ronda", body);
            try {
                return MAPPER.readValue(resp, Map.class);
            } catch (Exception e) {
                return Map.of("error", "forward_failed", "detalle", e.getMessage());
            }
        }
        return runRonda(body);
    }

    /** POST /consenso/propuesta -> 200 */
    @SuppressWarnings("unchecked")
    public Map<String, Object> onPropuesta(Map<String, Object> body) {
        int ronda = asInt(body.get("ronda"));
        Map<String, Object> articulo = asMap(body.get("articulo"));
        Integer coordinador = asInt(body.get("coordinador"));
        log("consenso.propuesta_recibida", "ronda", ronda, "coordinador", coordinador,
                "article_id", articleId(articulo));

        String votoHonesto = calcularVoto(articulo);
        // Cada nodo envía su voto a TODOS los nodos (incluido sí mismo y el coordinador).
        for (Integer destino : peers.keySet()) {
            String voto = votoPara(destino, votoHonesto);
            int d = destino;
            parallel.execute(() -> sendVote(d, ronda, voto));
        }
        return Map.of("received", true);
    }

    /** POST /consenso/voto -> 200 */
    @SuppressWarnings("unchecked")
    public Map<String, Object> onVoto(Map<String, Object> body) {
        int ronda = asInt(body.get("ronda"));
        int from = asInt(body.get("from"));
        String voto = String.valueOf(body.getOrDefault("voto", ""));
        lock.lock();
        try {
            vistas.computeIfAbsent(ronda, k -> new TreeMap<>()).put(from, voto);
            votosCompletos.signalAll(); // despierta al coordinador que espera votos
        } finally {
            lock.unlock();
        }
        log("consenso.voto_recibido", "ronda", ronda, "from", from, "voto", voto);
        return Map.of("received", true);
    }

    /** GET /consenso/vista/{ronda} -> {"node_id": N, "ronda": n, "votos": {...}} */
    @SuppressWarnings("unchecked")
    public Map<String, Object> onVista(int ronda) {
        Map<Integer, String> copia;
        lock.lock();
        try {
            long deadlineNs = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(1000);
            while (true) {
                Map<Integer, String> v = vistas.get(ronda);
                if (v != null && v.size() >= N) {
                    copia = new TreeMap<>(v);
                    break;
                }
                long remaining = deadlineNs - System.nanoTime();
                if (remaining <= 0) {
                    copia = v == null ? Collections.emptyMap() : new TreeMap<>(v);
                    break;
                }
                try {
                    votosCompletos.await(remaining, TimeUnit.NANOSECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    copia = v == null ? Collections.emptyMap() : new TreeMap<>(v);
                    break;
                }
            }
        } finally {
            lock.unlock();
        }
        Map<String, String> votosStrings = new TreeMap<>();
        copia.forEach((k, v) -> votosStrings.put(String.valueOf(k), v));
        return Map.of("node_id", nodeId, "ronda", ronda, "votos", votosStrings,
                "decision_local", decisionLocal(copia));
    }

    /** GET /consenso/rondas -> lista de las últimas 20 rondas decididas por este nodo como coordinador. */
    public List<Map<String, Object>> onRondas() {
        lock.lock();
        try {
            return new ArrayList<>(historialRondas);
        } finally {
            lock.unlock();
        }
    }

    /** GET /consenso/modo -> {"node_id": N, "bizantino": ...} */
    public Map<String, Object> onModoGet() {
        return Map.of("node_id", nodeId, "bizantino", isBizantino());
    }

    /** POST /consenso/modo body {"bizantino": true|false} -> {"node_id": N, "bizantino": ...} */
    @SuppressWarnings("unchecked")
    public Map<String, Object> onModoPost(Map<String, Object> body) {
        boolean b = Boolean.parseBoolean(String.valueOf(body.getOrDefault("bizantino", false)));
        setBizantino(b);
        log("consenso.modo_cambiado", "node_id", nodeId, "bizantino", b);
        return Map.of("node_id", nodeId, "bizantino", b);
    }

    /** Devuelve si este nodo está en modo bizantino (cambiable en caliente). */
    public boolean isBizantino() {
        return bizantino;
    }

    /** Activa o desactiva el modo bizantino en caliente. */
    public void setBizantino(boolean bizantino) {
        this.bizantino = bizantino;
    }

    /* ------------------------------------------------------------------ */
    /* Lógica de ronda (ejecutada sólo por el coordinador)                */
    /* ------------------------------------------------------------------ */

    @SuppressWarnings("unchecked")
    private Map<String, Object> runRonda(Map<String, Object> body) throws Exception {
        Map<String, Object> articulo = asMap(body.get("articulo"));
        int ronda = roundCounter.incrementAndGet();
        long t0 = System.nanoTime();
        log("consenso.ronda_iniciada", "ronda", ronda, "article_id", articleId(articulo));

        Map<String, Object> proposal = new LinkedHashMap<>();
        proposal.put("ronda", ronda);
        proposal.put("articulo", articulo);
        proposal.put("coordinador", nodeId);

        // Envía la propuesta a todos los nodos, incluido sí mismo.
        for (Integer id : peers.keySet()) {
            Map<String, Object> p = new LinkedHashMap<>(proposal);
            int t = id;
            parallel.execute(() -> sendProposal(t, p));
        }

        // Esperar hasta 2 s a tener los votos de los N nodos en la vista propia.
        Map<String, String> votosRecibidos;
        lock.lock();
        try {
            long deadlineNs = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(ESPERAR_VOTOS_MS);
            Map<Integer, String> vistaPropia = null;
            while (true) {
                Map<Integer, String> v = vistas.get(ronda);
                if (v != null && v.size() >= N) {
                    vistaPropia = new TreeMap<>(v);
                    break;
                }
                long remaining = deadlineNs - System.nanoTime();
                if (remaining <= 0) {
                    vistaPropia = v == null ? Collections.emptyMap() : new TreeMap<>(v);
                    break;
                }
                votosCompletos.await(remaining, TimeUnit.NANOSECONDS);
            }
            votosRecibidos = new TreeMap<>();
            vistaPropia.forEach((k, v) -> votosRecibidos.put(String.valueOf(k), v));
        } finally {
            lock.unlock();
        }

        // Decisión con la vista propia del coordinador.
        Map<String, Integer> conteo = conteoVotos(votosRecibidos);
        String decision;
        int si = conteo.getOrDefault("SI", 0);
        int no = conteo.getOrDefault("NO", 0);
        if (si >= QUORUM) {
            decision = "APROBADA";
        } else if (no >= QUORUM) {
            decision = "RECHAZADA";
        } else {
            decision = "SIN_CONSENSO";
        }

        // Pide a cada nodo su vista y la guarda junto al resultado. También consulta el
        // modo bizantino de cada nodo (solo para el informe de la ronda).
        Map<Integer, Map<String, Object>> vistasNodos = new TreeMap<>();
        Map<Integer, Boolean> modosNodos = new TreeMap<>();
        boolean consistente = true;
        Map<String, String> referencia = null;

        for (Integer id : peers.keySet()) {
            modosNodos.put(id, id == nodeId ? isBizantino() : fetchModo(id));
        }

        for (Integer id : peers.keySet()) {
            Map<String, Object> vista;
            if (id == nodeId) {
                Map<String, Object> v = new LinkedHashMap<>();
                v.put("node_id", nodeId);
                v.put("ronda", ronda);
                v.put("votos", votosRecibidos);
                v.put("decision_local", decisionLocal(votosRecibidos));
                vista = v;
            } else {
                vista = fetchVista(id, ronda);
            }
            vistasNodos.put(id, vista);
            Map<String, String> votos = (Map<String, String>) vista.get("votos");
            if (referencia == null) {
                referencia = votos;
            } else if (!Objects.equals(referencia, votos)) {
                consistente = false;
            }
        }

        long duracionMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);

        // Decisiones locales de cada nodo.
        Map<String, String> decisionesLocales = new TreeMap<>();
        for (Integer id : peers.keySet()) {
            Object dl = vistasNodos.get(id).get("decision_local");
            decisionesLocales.put(String.valueOf(id), dl == null ? "SIN_CONSENSO" : String.valueOf(dl));
        }

        // Nodos reportados como bizantinos (solo para el informe).
        List<Integer> bizantinos = new ArrayList<>();
        for (Integer id : peers.keySet()) {
            if (modosNodos.get(id)) {
                bizantinos.add(id);
            }
        }
        Collections.sort(bizantinos);

        // Consenso de honestos: todos los nodos NO bizantinos con la misma decision_local
        // y que no sea SIN_CONSENSO.
        boolean consensoHonestos = false;
        String refHonesto = null;
        boolean okHonesto = true;
        for (Integer id : peers.keySet()) {
            if (modosNodos.get(id)) {
                continue; // saltar bizantinos
            }
            String dl = decisionesLocales.get(String.valueOf(id));
            if ("SIN_CONSENSO".equals(dl)) {
                okHonesto = false;
                break;
            }
            if (refHonesto == null) {
                refHonesto = dl;
            } else if (!refHonesto.equals(dl)) {
                okHonesto = false;
                break;
            }
        }
        if (okHonesto && refHonesto != null) {
            consensoHonestos = true;
        }

        // Emisores contradictorios: para cada emisor X, mira qué voto de X reporta cada
        // vista (voto que X le envió a ese destino). Si hay más de un valor distinto, X
        // es contradictorio. Esto se calcula solo con las vistas, sin usar la lista de
        // bizantinos.
        List<Integer> contradictorios = new ArrayList<>();
        Map<Integer, Map<String, List<Integer>>> votosPorEmisor = new TreeMap<>();
        for (Integer x : peers.keySet()) {
            Map<String, List<Integer>> porValor = new TreeMap<>();
            for (Integer d : peers.keySet()) {
                Map<String, String> votos = (Map<String, String>) vistasNodos.get(d).get("votos");
                String vx = votos.get(String.valueOf(x));
                if (vx == null) {
                    continue;
                }
                porValor.computeIfAbsent(vx, k -> new ArrayList<>()).add(d);
            }
            if (porValor.size() > 1) {
                contradictorios.add(x);
                votosPorEmisor.put(x, porValor);
            }
        }
        Collections.sort(contradictorios);

        // Frases de inconsistencia, una por emisor contradictorio.
        List<String> inconsistencias = new ArrayList<>();
        for (Integer x : contradictorios) {
            Map<String, List<Integer>> porValor = votosPorEmisor.get(x);
            StringBuilder sb = new StringBuilder("El nodo ").append(x)
                    .append(" envió votos contradictorios: ");
            boolean first = true;
            for (Map.Entry<String, List<Integer>> e : porValor.entrySet()) {
                if (!first) {
                    sb.append(" y ");
                }
                first = false;
                sb.append(e.getKey()).append(" a ").append(listaIds(e.getValue()));
            }
            inconsistencias.add(sb.toString());
        }

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("ronda", ronda);
        result.put("coordinador", nodeId);
        result.put("articulo", articulo);
        result.put("votos_recibidos", votosRecibidos);
        result.put("conteo", conteo);
        result.put("quorum", QUORUM);
        result.put("decision", decision);
        result.put("vistas", vistasNodos);
        result.put("consistente", consistente);
        result.put("bizantinos", bizantinos);
        result.put("decisiones_locales", decisionesLocales);
        result.put("consenso_honestos", consensoHonestos);
        result.put("emisores_contradictorios", contradictorios);
        result.put("inconsistencias", inconsistencias);
        result.put("duracion_ms", duracionMs);

        log("consenso.decision", "ronda", ronda, "conteo", conteo, "decision", decision,
                "decisiones_locales", decisionesLocales, "consenso_honestos", consensoHonestos,
                "emisores_contradictorios", contradictorios, "consistente", consistente);

        // Guarda en el historial de este nodo como coordinador (últimas 20).
        lock.lock();
        try {
            historialRondas.add(0, result); // más reciente primero
            if (historialRondas.size() > MAX_RONDAS_HISTORIAL) {
                historialRondas.remove(historialRondas.size() - 1);
            }
        } finally {
            lock.unlock();
        }

        return result;
    }

    /* ------------------------------------------------------------------ */
    /* Votación de un nodo honesto                                        */
    /* ------------------------------------------------------------------ */

    /**
     * Regla de voto de un nodo honesto: vota "SI" si title no está vacío, category está en la
     * lista válida y score >= 0.5; en caso contrario vota "NO".
     */
    private String calcularVoto(Map<String, Object> articulo) {
        if (articulo == null) {
            return "NO";
        }
        Object title = articulo.get("title");
        boolean titleOk = title != null && !String.valueOf(title).trim().isEmpty();
        Object cat = articulo.get("category");
        boolean catOk = cat != null && CATEGORIAS_VALIDAS.contains(String.valueOf(cat));
        double score;
        try {
            score = Double.parseDouble(String.valueOf(articulo.getOrDefault("score", "0")));
        } catch (Exception e) {
            score = -1.0;
        }
        return (titleOk && catOk && score >= SCORE_MINIMO) ? "SI" : "NO";
    }

    /**
     * Devuelve el voto que se enviará realmente al nodo {@code destino}.
     * Parte 2: sólo devuelve el voto honesto. Parte 3: si este nodo es bizantino,
     * ignora el voto honesto y envía "SI" a los destinos con id par y "NO" a los destinos
     * con id impar, de modo que distintos nodos reciben votos contradictorios de un mismo
     * emisor bizantino. El método se deja separado y comentado a propósito.
     */
    private String votoPara(int destino, String votoHonesto) {
        if (isBizantino()) {
            return (destino % 2 == 0) ? "SI" : "NO";
        }
        return votoHonesto;
    }

    /* ------------------------------------------------------------------ */
    /* Comunicación HTTP entre nodos                                      */
    /* ------------------------------------------------------------------ */

    private void sendProposal(int target, Map<String, Object> proposal) {
        String url = peers.get(target);
        if (url == null) {
            return;
        }
        try {
            String body = MAPPER.writeValueAsString(proposal);
            HttpRequest req = HttpRequest.newBuilder()
                    .uri(URI.create(url + "/consenso/propuesta"))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body))
                    .timeout(java.time.Duration.ofSeconds(1))
                    .build();
            http.send(req, HttpResponse.BodyHandlers.ofString());
        } catch (Exception ignored) {
            // mejor esfuerzo: si el nodo está caído, no bloquea la ronda
        }
    }

    private void sendVote(int destino, int ronda, String voto) {
        String url = peers.get(destino);
        if (url == null) {
            return;
        }
        try {
            String body = MAPPER.writeValueAsString(Map.of("ronda", ronda, "from", nodeId, "voto", voto));
            HttpRequest req = HttpRequest.newBuilder()
                    .uri(URI.create(url + "/consenso/voto"))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body))
                    .timeout(java.time.Duration.ofSeconds(1))
                    .build();
            http.send(req, HttpResponse.BodyHandlers.ofString());
            log("consenso.voto_enviado", "ronda", ronda, "destino", destino, "voto", voto, "bizantino", isBizantino());
        } catch (Exception ignored) {
        }
    }

    private Map<String, Object> fetchVista(int id, int ronda) {
        String url = peers.get(id);
        if (url == null) {
            return vistaMap(id, ronda, Collections.emptyMap());
        }
        try {
            HttpRequest req = HttpRequest.newBuilder()
                    .uri(URI.create(url + "/consenso/vista/" + ronda))
                    .GET()
                    .timeout(java.time.Duration.ofSeconds(1))
                    .build();
            HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
            return MAPPER.readValue(resp.body(), Map.class);
        } catch (Exception e) {
            return vistaMap(id, ronda, Collections.emptyMap());
        }
    }

    private String httpPost(HttpClient client, String url, Map<String, Object> body) throws Exception {
        String json = MAPPER.writeValueAsString(body);
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json))
                .timeout(java.time.Duration.ofSeconds(5))
                .build();
        return client.send(req, HttpResponse.BodyHandlers.ofString()).body();
    }

    /* ------------------------------------------------------------------ */
    /* Utilidades                                                         */
    /* ------------------------------------------------------------------ */

    private Map<String, Object> vistaMap(int id, int ronda, Map<String, String> votos) {
        return Map.of("node_id", id, "ronda", ronda, "votos", votos);
    }

    /** Consulta GET /consenso/modo de un nodo remoto; para sí mismo usa el estado local. */
    private boolean fetchModo(int id) {
        if (id == nodeId) {
            return isBizantino();
        }
        String url = peers.get(id);
        if (url == null) {
            return false;
        }
        try {
            HttpRequest req = HttpRequest.newBuilder()
                    .uri(URI.create(url + "/consenso/modo"))
                    .GET()
                    .timeout(java.time.Duration.ofSeconds(1))
                    .build();
            HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
            Map<String, Object> m = MAPPER.readValue(resp.body(), Map.class);
            return Boolean.parseBoolean(String.valueOf(m.getOrDefault("bizantino", false)));
        } catch (Exception e) {
            return false;
        }
    }

    /** Decision local de un nodo a partir de los votos que tiene guardados (mapa String->String). */
    private String decisionLocal(Map<?, String> votos) {
        int si = 0, no = 0;
        for (String v : votos.values()) {
            if ("SI".equals(v)) {
                si++;
            } else if ("NO".equals(v)) {
                no++;
            }
        }
        if (si >= QUORUM) {
            return "APROBADA";
        }
        if (no >= QUORUM) {
            return "RECHAZADA";
        }
        return "SIN_CONSENSO";
    }

    /** Formatea una lista de ids como [1, 2, 3]. */
    private String listaIds(List<Integer> ids) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < ids.size(); i++) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append(ids.get(i));
        }
        sb.append("]");
        return sb.toString();
    }

    private Map<String, Integer> conteoVotos(Map<String, String> votos) {
        Map<String, Integer> c = new LinkedHashMap<>();
        c.put("SI", 0);
        c.put("NO", 0);
        for (String v : votos.values()) {
            if ("SI".equals(v)) {
                c.put("SI", c.get("SI") + 1);
            } else if ("NO".equals(v)) {
                c.put("NO", c.get("NO") + 1);
            }
        }
        return c;
    }

    private static int asInt(Object o) {
        if (o == null) {
            return -1;
        }
        try {
            return Integer.parseInt(String.valueOf(o).trim());
        } catch (Exception e) {
            return -1;
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object o) {
        return o instanceof Map ? (Map<String, Object>) o : Collections.emptyMap();
    }

    private static Object articleId(Map<String, Object> articulo) {
        return articulo == null ? null : articulo.get("article_id");
    }

    private void log(String stage, Object... kv) {
        try {
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("ts", Instant.now().toString());
            entry.put("service", SERVICE);
            entry.put("node_id", nodeId);
            entry.put("stage", stage);
            for (int i = 0; i + 1 < kv.length; i += 2) {
                entry.put(String.valueOf(kv[i]), kv[i + 1]);
            }
            System.out.println(MAPPER.writeValueAsString(entry));
        } catch (Exception ignored) {
        }
    }
}
