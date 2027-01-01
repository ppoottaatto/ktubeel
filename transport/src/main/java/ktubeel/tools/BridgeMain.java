package ktubeel.tools;

import java.net.InetSocketAddress;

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
 *   # speak the Ktubeel protocol to a ktubeeld gateway, with a payload cache
 *   BridgeMain --ktubeel --cache /tmp/ktubeel-cache --server 127.0.0.1:25565 --psk secret
 * </pre>
 */
public final class BridgeMain {

    public static void main(String[] args) throws Exception {
        String server = "127.0.0.1:25565";
        String spec = null;
        String address = null;
        String psk = P2pClient.DEFAULT_PSK;
        long timeout = 10000;
        boolean ktubeel = false;
        String cacheDir = null;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--server" -> server = args[++i];
                case "--spec" -> spec = args[++i];
                case "--address" -> address = args[++i];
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

        LoopbackBridge bridge;
        if (ktubeel) {
            java.nio.file.Path dir = java.nio.file.Path.of(cacheDir == null ? "ktubeel-cache" : cacheDir);
            PayloadCache cache = new PayloadCache(dir, 64L * 1024 * 1024);
            System.err.println("KTUBEEL cache=" + dir + " entries=" + cache.count());
            bridge = new LoopbackBridge(client, timeout,
                    error -> System.err.println("channel error: " + error),
                    cache, message -> System.err.println(message));
        } else {
            bridge = new LoopbackBridge(client, timeout);
        }
        System.out.println("BRIDGE " + bridge.port());
        System.out.flush();

        Thread.currentThread().join();
    }

    private BridgeMain() {
    }
}
