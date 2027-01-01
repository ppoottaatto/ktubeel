package ktubeel.tools;

import java.net.InetSocketAddress;
import java.nio.file.Path;

import ktubeel.net.Addresses;
import ktubeel.net.LoopbackBridge;
import ktubeel.net.P2pClient;
import ktubeel.stream.PayloadCache;

/**
 * Reference CLI for the Java transport. It mirrors {@code ktubeel-client}: expose a
 * loopback TCP port that is tunnelled to the home server.
 *
 * <pre>
 *   # direct, no rendezvous (LAN, tests, known endpoint)
 *   BridgeMain --server 127.0.0.1:25565 --psk secret
 *
 *   # exactly what the mod does for a udp: address
 *   BridgeMain --address "udp:[2408::1]:25565#secret"
 *
 *   # the full path the mod uses: STUN + rendezvous + punch
 *   BridgeMain --spec "mqtt://broker.emqx.io:1883" --psk secret
 *
 *   # auto-detect Ktubeel on the gateway, with a payload cache
 *   BridgeMain --ktubeel --cache /tmp/ktubeel-cache --server 127.0.0.1:25565 --psk secret
 *
 *   # plain TCP target (a ktubeeld -port-tcp listener, or any TCP server)
 *   BridgeMain --ktubeel --cache /tmp/ktubeel-cache --tcp 127.0.0.1:26001
 * </pre>
 */
public final class BridgeMain {

    public static void main(String[] args) throws Exception {
        String server = "127.0.0.1:25565";
        String spec = null;
        String address = null;
        String tcp = null;
        String psk = P2pClient.DEFAULT_PSK;
        long timeout = 10000;
        boolean ktubeel = false;
        String cacheDir = null;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--server" -> server = args[++i];
                case "--spec" -> spec = args[++i];
                case "--address" -> address = args[++i];
                case "--tcp" -> tcp = args[++i];
                case "--psk" -> psk = args[++i];
                case "--timeout" -> timeout = Long.parseLong(args[++i]);
                case "--ktubeel" -> ktubeel = true;
                case "--cache" -> cacheDir = args[++i];
                default -> {
                    System.err.println("unknown argument " + args[i]);
                    System.exit(2);
                }
            }
        }

        PayloadCache cache = null;
        java.util.function.Consumer<String> log = null;
        if (ktubeel) {
            Path dir = Path.of(cacheDir == null ? "ktubeel-cache" : cacheDir);
            cache = new PayloadCache(dir, 64L * 1024 * 1024);
            System.err.println("KTUBEEL cache=" + dir + " entries=" + cache.count());
            log = message -> System.err.println(message);
        }
        java.util.function.Consumer<Throwable> errorReporter =
                error -> System.err.println("channel error: " + error);

        LoopbackBridge bridge;
        if (tcp != null) {
            int colon = tcp.lastIndexOf(':');
            if (colon <= 0 || colon + 1 >= tcp.length()) {
                System.err.println("invalid target: " + tcp);
                System.exit(2);
                return;
            }
            String host = tcp.substring(0, colon);
            int port = Integer.parseInt(tcp.substring(colon + 1));
            bridge = LoopbackBridge.tcp(host, port, timeout, errorReporter, cache, log);
        } else {
            P2pClient client;
            if (address != null) {
                InetSocketAddress target = Addresses.udpTarget(address);
                if (target == null) {
                    System.err.println("invalid address: " + address);
                    System.exit(2);
                    return;
                }
                client = P2pClient.direct(Addresses.udpSecret(address), target);
                System.out.println("PEER " + Addresses.format(target));
            } else if (spec != null) {
                client = P2pClient.establish(psk, spec.split(","), timeout);
                System.out.println("PEER " + client.publicEndpoint() + " -> " + client.peer());
            } else {
                int colon = server.lastIndexOf(':');
                InetSocketAddress peer = new InetSocketAddress(
                        server.substring(0, colon), Integer.parseInt(server.substring(colon + 1)));
                client = P2pClient.direct(psk, peer);
            }
            bridge = new LoopbackBridge(client, timeout, errorReporter, cache, log);
        }
        System.out.println("BRIDGE " + bridge.port());
        System.out.flush();

        Thread.currentThread().join();
    }

    private BridgeMain() {
    }
}
