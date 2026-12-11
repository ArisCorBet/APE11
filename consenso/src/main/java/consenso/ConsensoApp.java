package consenso;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.Executors;

/**
 * Punto de entrada del nodo de consenso.
 * Endpoints:
 *   POST /bully/election     body {"from": id}                 -> 200 {"ok": true}
 *   POST /bully/coordinator  body {"coordinator": id}          -> 200
 *   GET  /bully/ping                                  -> 200
 *   GET  /health                                      -> 200 {"status":"ok","node_id":N}
 *   GET  /estado                                      -> JSON con estado completo del nodo
 *   POST /consenso/ronda      body {"articulo": {...}} -> resultado de la ronda
 *   POST /consenso/propuesta  body {"ronda","articulo","coordinador"} -> 200
 *   POST /consenso/voto       body {"ronda","from","voto"}          -> 200
 *   GET  /consenso/vista/{ronda}                    -> {"node_id","ronda","votos":{...}}
 *   GET  /consenso/rondas                           -> lista de las últimas 20 rondas decididas como coordinador
 */
public class ConsensoApp {

    private static final int PORT = 8090;
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @FunctionalInterface
    private interface Action {
        Map<String, Object> run(Map<String, Object> body) throws Exception;
    }

    public static void main(String[] args) throws Exception {
        String nodeIdEnv = System.getenv("NODE_ID");
        String peersEnv = System.getenv("PEERS");
        if (nodeIdEnv == null || peersEnv == null) {
            System.err.println("Faltan variables de entorno obligatorias: NODE_ID y PEERS");
            System.exit(1);
            return;
        }

        int nodeId = Integer.parseInt(nodeIdEnv.trim());
        Map<Integer, String> peers = parsePeers(peersEnv);
        boolean byzantine = Boolean.parseBoolean(
                System.getenv("BYZANTINE") == null ? "false" : System.getenv("BYZANTINE").trim());

        BullyEngine engine = new BullyEngine(nodeId, peers);
        VotingEngine voting = new VotingEngine(nodeId, peers, engine, byzantine);

        HttpServer server = HttpServer.create(new InetSocketAddress(PORT), 0);
        server.setExecutor(Executors.newFixedThreadPool(8));

        /* --- Consenso por votación (Parte 2) --- */
        server.createContext("/consenso/ronda", exchange -> post(exchange, body -> voting.onRonda(body)));
        server.createContext("/consenso/propuesta", exchange -> post(exchange, body -> voting.onPropuesta(body)));
        server.createContext("/consenso/voto", exchange -> post(exchange, body -> voting.onVoto(body)));
        server.createContext("/consenso/vista", exchange -> {
            if ("GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                String path = exchange.getRequestURI().getPath();
                String[] segments = path.split("/");
                int ronda = -1;
                try {
                    ronda = Integer.parseInt(segments[segments.length - 1]);
                } catch (Exception ignored) {
                }
                send(exchange, 200, voting.onVista(ronda));
            } else {
                send(exchange, 405, Map.of("error", "method_not_allowed"));
            }
        });
        server.createContext("/consenso/rondas", exchange -> {
            if ("GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                send(exchange, 200, voting.onRondas());
            } else {
                send(exchange, 405, Map.of("error", "method_not_allowed"));
            }
        });
        server.createContext("/consenso/modo", exchange -> {
            if ("POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                send(exchange, 200, voting.onModoPost(readBody(exchange)));
            } else if ("GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                send(exchange, 200, voting.onModoGet());
            } else {
                send(exchange, 405, Map.of("error", "method_not_allowed"));
            }
        });

        server.createContext("/bully/election", exchange -> post(exchange, body -> {
            int from = Integer.parseInt(String.valueOf(body.getOrDefault("from", "-1")));
            engine.onElection(from);
            return Map.of("ok", true);
        }));

        server.createContext("/bully/coordinator", exchange -> post(exchange, body -> {
            int coordinator = Integer.parseInt(String.valueOf(body.getOrDefault("coordinator", "-1")));
            engine.onCoordinator(coordinator);
            return Map.of("received", true);
        }));

        server.createContext("/bully/ping", exchange -> {
            if ("GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                send(exchange, 200, Map.of("ok", true));
            } else {
                send(exchange, 405, Map.of("error", "method_not_allowed"));
            }
        });

        server.createContext("/health", exchange -> {
            if ("GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                send(exchange, 200, Map.of("status", "ok", "node_id", nodeId));
            } else {
                send(exchange, 405, Map.of("error", "method_not_allowed"));
            }
        });

        server.createContext("/estado", exchange -> {
            if ("GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                Map<String, Object> st = engine.status();
                st.put("bizantino", voting.isBizantino());
                send(exchange, 200, st);
            } else {
                send(exchange, 405, Map.of("error", "method_not_allowed"));
            }
        });

        server.start();
        engine.start();
        System.out.println("consenso escuchando en puerto " + PORT + " (nodo " + nodeId + ")");
    }

    private static void post(HttpExchange exchange, Action action) throws IOException {
        if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
            send(exchange, 405, Map.of("error", "method_not_allowed"));
            return;
        }
        Map<String, Object> body = readBody(exchange);
        Map<String, Object> result;
        try {
            result = action.run(body);
        } catch (Exception e) {
            result = Map.of("error", e.getClass().getSimpleName(), "detalle", e.getMessage());
        }
        send(exchange, 200, result);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> readBody(HttpExchange exchange) throws IOException {
        byte[] bytes = exchange.getRequestBody().readAllBytes();
        try {
            Map<String, Object> map = MAPPER.readValue(bytes, Map.class);
            return map == null ? Collections.emptyMap() : map;
        } catch (Exception e) {
            return Collections.emptyMap();
        }
    }

    private static void send(HttpExchange exchange, int code, Object obj) throws IOException {
        String json = MAPPER.writeValueAsString(obj);
        byte[] payload = json.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(code, payload.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(payload);
        }
    }

    private static Map<Integer, String> parsePeers(String peersEnv) {
        Map<Integer, String> peers = new TreeMap<>();
        for (String part : peersEnv.split(",")) {
            part = part.trim();
            if (part.isEmpty()) {
                continue;
            }
            String[] kv = part.split("=", 2);
            if (kv.length != 2) {
                continue;
            }
            peers.put(Integer.parseInt(kv[0].trim()), kv[1].trim());
        }
        return peers;
    }
}
